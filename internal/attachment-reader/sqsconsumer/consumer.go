package sqsconsumer

import (
	"context"
	"fmt"
	"log"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

type Consumer struct {
	client     *sqs.Client
	queueURL   string
	maxMsgs    int32
	waitTime   int32
	visTimeout int32
}

func New(client *sqs.Client, queueURL string, maxMsgs, waitTime, visTimeout int) *Consumer {
	log.Printf("[consumer] polling queue: %s (max_msgs=%d, wait=%ds, visibility=%ds)",
		queueURL, maxMsgs, waitTime, visTimeout)
	return &Consumer{
		client:     client,
		queueURL:   queueURL,
		maxMsgs:    int32(maxMsgs),
		waitTime:   int32(waitTime),
		visTimeout: int32(visTimeout),
	}
}

// Poll long-polls SQS and returns up to maxMsgs messages, including the
// ApproximateReceiveCount attribute used for poison-pill detection.
func (c *Consumer) Poll(ctx context.Context) ([]types.Message, error) {
	return c.PollN(ctx, int(c.maxMsgs))
}

// MaxMessages is the most messages one receive call may return (1–10).
func (c *Consumer) MaxMessages() int { return int(clampBatch(c.maxMsgs)) }

func clampBatch(n int32) int32 {
	if n < 1 {
		return 1
	}
	if n > 10 { // SQS hard limit
		return 10
	}
	return n
}

// PollN long-polls for at most n messages. The pool asks for exactly as many
// as it has free slots, so no message is received that cannot start at once
// (its visibility timer would otherwise run while it waits in memory).
func (c *Consumer) PollN(ctx context.Context, n int) ([]types.Message, error) {
	out, err := c.client.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
		QueueUrl:            aws.String(c.queueURL),
		MaxNumberOfMessages: clampBatch(int32(n)),
		WaitTimeSeconds:     c.waitTime,
		VisibilityTimeout:   c.visTimeout,
		MessageSystemAttributeNames: []types.MessageSystemAttributeName{
			types.MessageSystemAttributeNameApproximateReceiveCount,
		},
	})
	if err != nil {
		return nil, err
	}
	return out.Messages, nil
}

// Delete removes a processed message from the queue.
func (c *Consumer) Delete(ctx context.Context, receiptHandle string) error {
	_, err := c.client.DeleteMessage(ctx, &sqs.DeleteMessageInput{
		QueueUrl:      aws.String(c.queueURL),
		ReceiptHandle: aws.String(receiptHandle),
	})
	return err
}

// QueueDepth returns the approximate message count as a numeric string.
// Always returns "0" on error, when SQS reports no value, or without a queue.
func (c *Consumer) QueueDepth(ctx context.Context) (string, error) {
	if c == nil {
		return "0", nil
	}
	out, err := c.client.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{
		QueueUrl:       aws.String(c.queueURL),
		AttributeNames: []types.QueueAttributeName{types.QueueAttributeNameApproximateNumberOfMessages},
	})
	if err != nil {
		return "0", fmt.Errorf("get queue attributes: %w", err)
	}
	if out == nil || out.Attributes == nil {
		return "0", nil
	}
	v := out.Attributes[string(types.QueueAttributeNameApproximateNumberOfMessages)]
	if v == "" {
		return "0", nil
	}
	return v, nil
}
