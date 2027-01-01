package imap

const (
	// defaultConnLimit is used for a mailbox whose connection_limit is not set (Gmail allows 15).
	defaultConnLimit = 15
	// MinConnLimit is one connection for each use: waiting for mail, reading, storing.
	MinConnLimit = 3
	// maxReading is as many emails of one mailbox as are read at once, however high its limit.
	maxReading = 10
)

// ShareConnections divides the connections a provider allows for one mailbox between the
// two services, so that together they stay within the limit without asking each other.
// One more is for the watcher, and about one in seven stays free: a provider may count a
// closed connection for a moment longer. Storing gets more than reading, as it takes longer.
//
// It assumes one running copy of each service. A limit below MinConnLimit cannot be kept.
func ShareConnections(limit int) (reading, storing int) {
	if limit <= 0 {
		limit = defaultConnLimit
	}
	limit = max(limit, MinConnLimit)
	working := limit - 1 - limit/7
	storing = max(working*7/12, 1)
	reading = min(working-storing, maxReading)
	return reading, storing
}
