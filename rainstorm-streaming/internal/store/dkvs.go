package store

import (
	"context"
	"fmt"
	"net"
	"net/rpc"
	"os"
	"strings"
)

const DefaultDKVSAddr = "localhost:8080"

type putKeyValueRequest struct {
	Key   string
	Value []byte
}

type getKeyRequest struct {
	Key string
}

type DKVSStore struct {
	addr string
}

// NewDKVSStore creates a KVStore client backed by a local or remote MP3 DKVS RPC endpoint.
func NewDKVSStore(addr string) *DKVSStore {
	if addr == "" {
		addr = os.Getenv("DKVS_ADDR")
	}
	if addr == "" {
		addr = DefaultDKVSAddr
	}
	return &DKVSStore{addr: addr}
}

func (s *DKVSStore) Get(ctx context.Context, key string) ([]byte, error) {
	if key == "" {
		return nil, fmt.Errorf("key must not be empty")
	}

	var value []byte
	err := s.callRPC(ctx, "Storage.GetKeyValue", getKeyRequest{Key: key}, &value)
	if err != nil {
		if strings.Contains(err.Error(), ErrNotFound.Error()) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	return value, nil
}

func (s *DKVSStore) Put(ctx context.Context, key string, value []byte) error {
	if key == "" {
		return fmt.Errorf("key must not be empty")
	}
	if len(value) > MAXValueSize {
		return ErrValueTooLarge
	}

	var stored bool
	if err := s.callRPC(ctx, "Storage.PutKeyValue", putKeyValueRequest{
		Key:   key,
		Value: value,
	}, &stored); err != nil {
		return err
	}
	if !stored {
		return fmt.Errorf("dkvs put for key %q returned false", key)
	}
	return nil
}

func (s *DKVSStore) callRPC(ctx context.Context, method string, args any, reply any) error {
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", s.addr)
	if err != nil {
		return err
	}
	client := rpc.NewClient(conn)
	defer client.Close()

	call := client.Go(method, args, reply, nil)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case done := <-call.Done:
		return done.Error
	}
}
