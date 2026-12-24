package logging

import (
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const logsDir = "logs"

// dailyWriter wraps a log file that rotates daily and deletes the previous day's file.
type dailyWriter struct {
	mu       sync.Mutex
	service  string
	file     *os.File
	currDate string
}

// Write implements io.Writer. On each write, it checks if the date has changed
// and rotates the file if needed.
func (w *dailyWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	today := time.Now().Format("2006-01-02")
	if today != w.currDate {
		w.rotate(today)
	}
	return w.file.Write(p)
}

func (w *dailyWriter) rotate(today string) {
	prevDate := w.currDate
	w.currDate = today

	if w.file != nil {
		w.file.Close()
	}

	newPath := filepath.Join(logsDir, fmt.Sprintf("%s-%s.log", w.service, today))
	f, err := os.OpenFile(newPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		log.Printf("[logging] failed to open %s: %v", newPath, err)
		return
	}
	w.file = f

	// Delete previous day's log file.
	if prevDate != "" {
		oldPath := filepath.Join(logsDir, fmt.Sprintf("%s-%s.log", w.service, prevDate))
		if err := os.Remove(oldPath); err != nil && !os.IsNotExist(err) {
			log.Printf("[logging] failed to delete old log %s: %v", oldPath, err)
		}
	}
}

// Close closes the current log file.
func (w *dailyWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file != nil {
		return w.file.Close()
	}
	return nil
}

// Setup configures the global logger to write to both stdout and a daily-rotated log file.
// File format: logs/{service}-2006-01-02.log (e.g., logs/email-reader-2026-04-15.log).
// The previous day's log is automatically deleted on rotation.
// The serviceName is derived from fileName by stripping the .log extension.
func Setup(fileName string) io.Closer {
	if err := os.MkdirAll(logsDir, 0755); err != nil {
		log.Printf("[logging] failed to create logs dir: %v", err)
		return nil
	}

	service := strings.TrimSuffix(fileName, ".log")
	today := time.Now().Format("2006-01-02")

	w := &dailyWriter{service: service}
	w.rotate(today)

	multi := io.MultiWriter(os.Stdout, w)
	log.SetOutput(multi)
	log.Printf("[logging] daily log: logs/%s-%s.log", service, today)
	return w
}
