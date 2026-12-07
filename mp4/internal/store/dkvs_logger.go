package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

const (
	DefaultLogBatchSize     = 50
	DefaultLogFlushInterval = 100 * time.Millisecond
)

type DKVSLogSyncer struct {
	kv            KVStore
	prefix        string
	batchSize     int
	flushInterval time.Duration

	mu           sync.Mutex
	pending      [][]byte
	pendingBytes int
	nextChunk    int
	closed       bool
	stopCh       chan struct{}
	doneCh       chan struct{}
}

func NewDKVSLogSyncer(kv KVStore, prefix string, batchSize int, flushInterval time.Duration) *DKVSLogSyncer {
	if batchSize <= 0 {
		batchSize = DefaultLogBatchSize
	}
	if flushInterval <= 0 {
		flushInterval = DefaultLogFlushInterval
	}

	s := &DKVSLogSyncer{
		kv:            kv,
		prefix:        prefix,
		batchSize:     batchSize,
		flushInterval: flushInterval,
		stopCh:        make(chan struct{}),
		doneCh:        make(chan struct{}),
	}
	go s.runFlushLoop()
	return s
}

func (s *DKVSLogSyncer) runFlushLoop() {
	defer close(s.doneCh)
	ticker := time.NewTicker(s.flushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			_ = s.Flush(context.Background())
		case <-s.stopCh:
			return
		}
	}
}

func (s *DKVSLogSyncer) chunkKey(seq int) string {
	return fmt.Sprintf("%s_chunk_%d", s.prefix, seq)
}

// LoadDKVSChunks reads sequential <prefix>_chunk_<N> entries from DKVS until ErrNotFound.
func LoadDKVSChunks(ctx context.Context, kv KVStore, prefix string) ([][]byte, error) {
	var chunks [][]byte
	for seq := 0; ; seq++ {
		data, err := kv.Get(ctx, fmt.Sprintf("%s_chunk_%d", prefix, seq))
		if err != nil {
			if errors.Is(err, ErrNotFound) {
				break
			}
			return nil, err
		}
		chunks = append(chunks, data)
	}
	return chunks, nil
}

// LoadChunks reads all sequential chunks from DKVS and advances nextChunk past them.
func (s *DKVSLogSyncer) LoadChunks(ctx context.Context) ([][]byte, error) {
	chunks, err := LoadDKVSChunks(ctx, s.kv, s.prefix)
	if err != nil {
		return nil, err
	}
	seq := len(chunks)

	s.mu.Lock()
	if seq > s.nextChunk {
		s.nextChunk = seq
	}
	s.mu.Unlock()
	return chunks, nil
}

// AppendLine buffers a log line (without trailing newline) and flushes by batch size or 1 MiB limit.
func (s *DKVSLogSyncer) AppendLine(ctx context.Context, line []byte) error {
	lineSize := len(line) + 1
	if lineSize > MAXValueSize {
		return ErrValueTooLarge
	}

	s.mu.Lock()
	if s.pendingBytes+lineSize > MAXValueSize && len(s.pending) > 0 {
		if err := s.flushLocked(ctx); err != nil {
			s.mu.Unlock()
			return err
		}
	}
	copied := make([]byte, len(line))
	copy(copied, line)
	s.pending = append(s.pending, copied)
	s.pendingBytes += lineSize
	shouldFlush := len(s.pending) >= s.batchSize
	var err error
	if shouldFlush {
		err = s.flushLocked(ctx)
	}
	s.mu.Unlock()
	return err
}

func (s *DKVSLogSyncer) Flush(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.flushLocked(ctx)
}

func (s *DKVSLogSyncer) flushLocked(ctx context.Context) error {
	if len(s.pending) == 0 {
		return nil
	}

	var buf bytes.Buffer
	buf.Grow(s.pendingBytes)
	for _, line := range s.pending {
		buf.Write(line)
		buf.WriteByte('\n')
	}

	if err := s.kv.Put(ctx, s.chunkKey(s.nextChunk), buf.Bytes()); err != nil {
		return err
	}
	s.nextChunk++
	s.pending = nil
	s.pendingBytes = 0
	return nil
}

func (s *DKVSLogSyncer) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.mu.Unlock()

	close(s.stopCh)
	<-s.doneCh

	return s.Flush(context.Background())
}
