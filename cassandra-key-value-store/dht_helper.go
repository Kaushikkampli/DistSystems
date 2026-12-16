package main

import (
	"bytes"
	"sort"
	"sync"
)

var DHTNodes []DHTNode
var KeyStore = make(map[string]StoreEntry)
var Replicas int
var ReadQuorum int
var WriteQuorum int

var DHTmutex sync.Mutex

func syncGetDHTNodes() []DHTNode {
	DHTmutex.Lock()
	defer DHTmutex.Unlock()

	nodes := make([]DHTNode, len(DHTNodes))
	copy(nodes, DHTNodes)
	sortDHTNodes(nodes)
	return nodes
}

func sortDHTNodes(nodes []DHTNode) {
	// Sort the DHTNodes based on their SHA values
	sort.Slice(nodes, func(i, j int) bool {
		return bytes.Compare(nodes[i].SHA, nodes[j].SHA) < 0
	})
}
