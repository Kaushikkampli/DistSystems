package main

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
