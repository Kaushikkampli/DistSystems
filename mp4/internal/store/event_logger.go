package store

import (
	"encoding/json"
	"os"
	"path/filepath"
	"rainstorm/internal/types"
	"sync"
)

type EventLogger struct {
	file     *os.File
	filePath string
	mu       *sync.Mutex
}

func NewEventLogger(filePath string) (*EventLogger, error) {

	err := os.MkdirAll(filepath.Dir(filePath), 0755)
	if err != nil {
		return nil, err
	}

	file, err := os.OpenFile(filePath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return nil, err
	}

	return &EventLogger{
		file:     file,
		filePath: filePath,
		mu:       &sync.Mutex{},
	}, nil
}

func (el *EventLogger) LogEvent(entry types.LogEntry) error {
	el.mu.Lock()
	defer el.mu.Unlock()

	jsonData, err := json.Marshal(entry)
	if err != nil {
		return err
	}

	// Append the JSON data to the log file
	_, err = el.file.Write(append(jsonData, '\n'))
	if err != nil {
		return err
	}

	return nil
}

func (el *EventLogger) Close() error {
	el.mu.Lock()
	defer el.mu.Unlock()

	if el.file != nil {
		err := el.file.Close()
		if err != nil {
			return err
		}
		el.file = nil
	}
	return nil
}
