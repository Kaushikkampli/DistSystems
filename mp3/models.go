package main

import "time"

var DHTNodes []DHTNode

type DHTNode struct {
	HostName string
	LogFile  string
	SHA      []byte
}

type Node struct {
	HostName string
	LogFile  string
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
