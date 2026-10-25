package main

import "time"

var DHTNodes []DHTNode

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
