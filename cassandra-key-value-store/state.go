package main

import (
	"log"
	"sync"
	"time"
)

var MembershipMap = make(map[string]Member)

var selfNode *Node
var selfNodeMu sync.Mutex

var localNodeState nodeState = NodeLeft

type ConsistencyMode string

const (
	Strong       ConsistencyMode = "strong"
	EventualNoRR ConsistencyMode = "eventual-noRR"
	EventualRR   ConsistencyMode = "eventual-RR"
)

var (
	consistencyMode   ConsistencyMode = EventualNoRR
	consistencyModeMu sync.RWMutex
)

func getConsistencyMode() ConsistencyMode {
	consistencyModeMu.RLock()
	defer consistencyModeMu.RUnlock()
	return consistencyMode
}

func setConsistencyMode(mode ConsistencyMode) {
	consistencyModeMu.Lock()
	previousMode := consistencyMode
	consistencyMode = mode
	consistencyModeMu.Unlock()

	if isStrongMode(previousMode) != isStrongMode(mode) {
		if err := clearKeyStore(); err != nil {
			log.Printf("[CONSISTENCY] Error clearing key store: %v", err)
		}
	}
}

func isStrongMode(mode ConsistencyMode) bool {
	return mode == Strong
}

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
