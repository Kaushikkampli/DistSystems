package store

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"rainstorm/internal/types"
	"strings"
	"sync"
	"time"
)

type EventLogger struct {
	file     *os.File
	filePath string
	dkvs     *DKVSLogSyncer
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

func (el *EventLogger) EnableDKVS(kv KVStore, keyPrefix string, batchSize int, flushInterval time.Duration) {
	el.mu.Lock()
	defer el.mu.Unlock()
	if kv == nil {
		return
	}
	el.dkvs = NewDKVSLogSyncer(kv, keyPrefix, batchSize, flushInterval)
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
	if el.dkvs != nil {
		if err := el.dkvs.AppendLine(context.Background(), jsonData); err != nil {
			return err
		}
	}

	return nil
}

func (el *EventLogger) ReadEvents() ([]types.LogEntry, error) {
	el.mu.Lock()
	dkvs := el.dkvs
	filePath := el.filePath
	el.mu.Unlock()

	var dkvsEntries []types.LogEntry
	if dkvs != nil {
		chunks, err := dkvs.LoadChunks(context.Background())
		if err != nil {
			return nil, err
		}
		for _, chunk := range chunks {
			chunkEntries, err := parseLogEntries(bytes.NewReader(chunk))
			if err != nil {
				return nil, err
			}
			dkvsEntries = append(dkvsEntries, chunkEntries...)
		}
	}

	localEntries, err := readLocalLogEntries(filePath)
	if err != nil {
		return nil, err
	}
	if len(localEntries) > len(dkvsEntries) {
		return localEntries, nil
	}
	return dkvsEntries, nil
}

func readLocalLogEntries(filePath string) ([]types.LogEntry, error) {
	file, err := os.Open(filePath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	defer file.Close()
	return parseLogEntries(file)
}

func parseLogEntries(r io.Reader) ([]types.LogEntry, error) {
	reader := bufio.NewReader(r)
	var entries []types.LogEntry
	for {
		line, readErr := reader.ReadString('\n')
		trimmed := strings.TrimSpace(line)
		if trimmed != "" {
			var entry types.LogEntry
			if err := json.Unmarshal([]byte(trimmed), &entry); err != nil {
				if errors.Is(readErr, io.EOF) {
					// Ignore an incomplete trailing line if the process crashed mid-write.
					break
				}
				return nil, err
			}
			entries = append(entries, entry)
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			return nil, readErr
		}
	}
	return entries, nil
}

func (el *EventLogger) Close() error {
	el.mu.Lock()
	dkvs := el.dkvs
	el.dkvs = nil
	file := el.file
	el.file = nil
	el.mu.Unlock()

	var firstErr error
	if dkvs != nil {
		if err := dkvs.Close(); err != nil {
			firstErr = err
		}
	}
	if file != nil {
		if err := file.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
