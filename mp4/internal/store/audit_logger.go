package store

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// AuditLogger writes ISO-8601 timestamped audit events to a local file.
type AuditLogger struct {
	mu       sync.Mutex
	file     *os.File
	filePath string
}

func NewAuditLogger(filePath string) (*AuditLogger, error) {
	if err := os.MkdirAll(filepath.Dir(filePath), 0755); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filePath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return nil, err
	}
	return &AuditLogger{file: f, filePath: filePath}, nil
}

func (a *AuditLogger) Log(event string, details string) {
	if a == nil {
		return
	}
	ts := time.Now().Format(time.RFC3339Nano)
	line := fmt.Sprintf("%s [%s] %s\n", ts, event, details)
	a.mu.Lock()
	if a.file != nil {
		_, _ = a.file.WriteString(line)
	}
	a.mu.Unlock()
}

func (a *AuditLogger) Close() error {
	if a == nil {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.file != nil {
		err := a.file.Close()
		a.file = nil
		return err
	}
	return nil
}
