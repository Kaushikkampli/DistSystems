package main

import (
	"sync"
	"time"
)

var MembershipMap = make(map[string]Member)
var DHTNodes []DHTNode
var KeyStore = make(map[string]StoreEntry)
var Replicas int
var WriteQuorum int

var selfNode *Node
var selfNodeMu sync.Mutex

var localNodeState nodeState = NodeLeft

var (
	dropRate   float64 = 0.0
	dropRateMu sync.Mutex
)

func getDropRate() float64 {
	dropRateMu.Lock()
	defer dropRateMu.Unlock()
	return dropRate
}

func setDropRate(rate float64) {
	dropRateMu.Lock()
	defer dropRateMu.Unlock()
	dropRate = rate
}

var (
	suspicionEnabled   bool = false // false = Gossip, true = Gossip+S
	suspicionEnabledMu sync.Mutex
)

func isSuspicionEnabled() bool {
	suspicionEnabledMu.Lock()
	defer suspicionEnabledMu.Unlock()
	return suspicionEnabled
}

func setSuspicion(enabled bool) {
	suspicionEnabledMu.Lock()
	defer suspicionEnabledMu.Unlock()
	suspicionEnabled = enabled
}

var (
	selfIncarnation   int = 0
	selfIncarnationMu sync.Mutex
)

func getSelfIncarnation() int {
	selfIncarnationMu.Lock()
	defer selfIncarnationMu.Unlock()
	return selfIncarnation
}

func incrementSelfIncarnation() int {
	selfIncarnationMu.Lock()
	defer selfIncarnationMu.Unlock()
	selfIncarnation++
	return selfIncarnation
}

var (
	suspectHistory   []SuspectRecord
	suspectHistoryMu sync.Mutex
)

func recordSuspect(node Node) {
	suspectHistoryMu.Lock()
	defer suspectHistoryMu.Unlock()
	suspectHistory = append(suspectHistory, SuspectRecord{
		Node: node,
		Time: time.Now(),
	})
}

func getSuspectHistory() []SuspectRecord {
	suspectHistoryMu.Lock()
	defer suspectHistoryMu.Unlock()
	records := make([]SuspectRecord, len(suspectHistory))
	copy(records, suspectHistory)
	return records
}

var heartbeatStop = make(chan struct{})
var gossipStop = make(chan struct{})
var failureDetectionStop = make(chan struct{})
