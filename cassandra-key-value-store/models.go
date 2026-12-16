package main

import "time"

type DHTNode struct {
	node    Node
	LogFile string
	SHA     []byte
}

type Version struct {
	Timestamp time.Time
	ProcessId string
}

type StoreEntry struct {
	Key     string
	Value   []byte
	Version Version
}

type StorageRPC struct{}

type GetKeyRequest struct {
	Key string
}

type MultiPutRequest struct {
	Index int
	Key   string
}
