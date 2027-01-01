package worker

import (
	"context"
	"encoding/json"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"emailroom/internal/attachment-reader/sqsconsumer"
	"emailroom/internal/shared/constants"
	"emailroom/internal/shared/models"

	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

type Pool struct {
	consumer      *sqsconsumer.Consumer
	handler       *Handler
	maxConcurrent int
	admit         *Admitter
	mailboxes     *Mailboxes

	// sem holds one slot per message this pod has received and not finished.
	// Slots are reserved BEFORE polling, so the pod never holds more messages
	// than it can start: nothing sits in memory with a visibility timer
	// running while it waits for a slot.
	sem   chan struct{}
	calls chan struct{} // the same for Store, so that waiting for the queue does not hold up calls

	active    atomic.Int64
	processed atomic.Int64
	errors    atomic.Int64

	// Service time W, per size class. Full service time: admission wait is
	// excluded (it grows with the backlog), handling and the SQS delete are
	// included, and failures are recorded too.
	wSmall ema
	wLarge ema
}

// NewPool builds the pool. maxConcurrent caps messages held/in progress per
// pod (a goroutine/slot count); admit decides, by bytes, which of them may
// actually run. Sizing both by "N × 100MB" is wrong — one 100MB attachment
// costs far more than 100MB when buffered, which is why the large path streams.
func NewPool(consumer *sqsconsumer.Consumer, handler *Handler, maxConcurrent int, admit *Admitter) *Pool {
	if maxConcurrent <= 0 {
		maxConcurrent = constants.DefaultMaxConcurrentAttach
	}
	if admit == nil {
		admit = NewAdmitter(
			constants.DefaultAttachmentBudgetMB<<20,
			constants.DefaultLargeThresholdMB<<20,
			constants.DefaultLargeLanes,
		)
	}
	return &Pool{
		consumer:      consumer,
		handler:       handler,
		maxConcurrent: maxConcurrent,
		admit:         admit,
		mailboxes:     NewMailboxes(),
		sem:           make(chan struct{}, maxConcurrent),
		calls:         make(chan struct{}, maxConcurrent),
	}
}

// Run receives messages only when slots are free and processes each on its own
// goroutine, until ctx is cancelled.
func (p *Pool) Run(ctx context.Context) {
	var wg sync.WaitGroup
	defer func() {
		wg.Wait()
		log.Println("[pool] all workers stopped")
	}()

	log.Printf("[pool] started (max %d messages per pod, %d per receive)", p.maxConcurrent, p.consumer.MaxMessages())

	for ctx.Err() == nil {
		n := p.reserveSlots(ctx)
		if n == 0 {
			return // ctx cancelled while waiting for a slot
		}

		msgs, err := p.consumer.PollN(ctx, n)
		for i := len(msgs); i < n; i++ {
			<-p.sem // return slots that received no message
		}
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("[pool] poll error: %v", err)
			select {
			case <-time.After(constants.PollRetryBackoff):
			case <-ctx.Done():
			}
			continue
		}
		if len(msgs) == 0 {
			continue
		}

		log.Printf("[pool] received %d messages (active before: %d)", len(msgs), p.active.Load())
		for _, msg := range msgs {
			wg.Add(1)
			p.active.Add(1)
			go func() {
				defer func() {
					<-p.sem
					p.active.Add(-1)
					wg.Done()
				}()
				p.handle(ctx, msg)
			}()
		}
	}
}

// reserveSlots blocks until at least one slot is free, then takes as many more
// as are free without blocking, up to one receive's worth. It returns the
// number reserved, or 0 if ctx ended first.
func (p *Pool) reserveSlots(ctx context.Context) int {
	select {
	case p.sem <- struct{}{}:
	case <-ctx.Done():
		return 0
	}
	n := 1
	for n < p.consumer.MaxMessages() {
		select {
		case p.sem <- struct{}{}:
			n++
		default:
			return n
		}
	}
	return n
}

func (p *Pool) handle(ctx context.Context, msg types.Message) {
	weight, known := messageWeight(*msg.Body)
	var email models.SQSEmailMessage
	_ = json.Unmarshal([]byte(*msg.Body), &email) // Handle reports a message that cannot be read
	release, err := p.connection(ctx, &email)
	if err != nil {
		log.Printf("[pool] no connection for mongo_id=%s: %v", email.MongoID, err)
		return
	}
	defer release()
	_ = p.work(ctx, weight, known, func() error {
		err := p.handler.Handle(ctx, msg)
		if err == nil {
			if derr := p.consumer.Delete(ctx, *msg.ReceiptHandle); derr != nil {
				log.Printf("[pool] delete error: %v", derr)
			}
		}
		return err
	})
}

// connection waits until one more connection to the email's mailbox may be opened.
func (p *Pool) connection(ctx context.Context, msg *models.SQSEmailMessage) (release func(), err error) {
	limit, err := p.handler.connectionsFor(ctx, msg)
	if err != nil || limit == 0 {
		return func() {}, err
	}
	return p.mailboxes.Acquire(ctx, msg.EmailID, limit)
}

// Store does the work for one email at once and returns what was stored. It waits for a
// connection to the mailbox, a free slot and memory. The connection comes first: otherwise
// the emails of one busy mailbox would wait in all the slots, and hold up every other one.
func (p *Pool) Store(ctx context.Context, msg *models.SQSEmailMessage) (infos []models.AttachmentInfo, err error) {
	release, err := p.connection(ctx, msg)
	if err != nil {
		return nil, err
	}
	defer release()
	select {
	case p.calls <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	p.active.Add(1)
	defer func() {
		<-p.calls
		p.active.Add(-1)
	}()
	err = p.work(ctx, msg.AttachmentBytes, msg.PartsKnown, func() error {
		infos, err = p.handler.Store(ctx, msg)
		return err
	})
	return infos, err
}

// SendsOn reports whether stored attachments go on to document-intelligence.
func (p *Pool) SendsOn() bool { return p.handler.SendsOn() }

// work runs do once there is memory for that many bytes, and keeps the statistics.
func (p *Pool) work(ctx context.Context, weight int64, known bool, do func() error) error {
	if !known {
		// No size on the message (older publisher, or Graph): it will fetch
		// the whole message, so reserve it as a large one.
		weight = p.admit.thresh + 1
	}
	large := p.admit.IsLarge(weight)

	release, err := p.admit.Acquire(ctx, weight)
	if err != nil {
		return err // shutting down, or the caller has gone
	}
	defer release()

	start := time.Now()
	herr := do()
	// Failures count toward W: a timeout is exactly the sample it must not miss.
	if large {
		p.wLarge.record(time.Since(start))
	} else {
		p.wSmall.record(time.Since(start))
	}

	if herr != nil {
		log.Printf("[pool] handle error: %v", herr)
		p.errors.Add(1)
		return herr
	}
	p.processed.Add(1)
	return nil
}

// AvgProcessingMs returns W for small messages. Large messages are tracked
// separately (see AvgProcessingMsLarge) because the classes differ ~100:1.
func (p *Pool) AvgProcessingMs() float64 { return p.wSmall.value() }

// AvgProcessingMsLarge returns W for messages that took a large lane.
func (p *Pool) AvgProcessingMsLarge() float64 { return p.wLarge.value() }

// Occupancy exposes the admitter's budget and lane usage.
func (p *Pool) Occupancy() Occupancy { return p.admit.Occupancy() }

// Stats returns processing counters.
func (p *Pool) Stats() (processed, errors int64) {
	return p.processed.Load(), p.errors.Load()
}

// ActiveWorkers returns the number of messages currently held by this pod.
func (p *Pool) ActiveWorkers() int64 {
	return p.active.Load()
}

// MaxConcurrent returns the cap on messages held per pod.
func (p *Pool) MaxConcurrent() int {
	return p.maxConcurrent
}
