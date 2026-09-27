package main

import (
	"encoding/json"
	"sync"
	"time"
)

type Node struct {
	IP      string `json:"ip"`
	Port    string `json:"port"`
	Version int64  `json:"version"`
}

type IntroducerMessageRequest struct {
	MessageType string `json:"messagetype"`
	Node
}

var MembershipMap = make(map[string]Member)

const (
	IntroducerPort string = "8080"
	UDPPort        string = "5000"
)

var selfNode *Node

type nodeState string

const (
	NodeJoined  nodeState = "joined"
	NodeLeaving nodeState = "leaving"
	NodeLeft    nodeState = "left"
)

var localNodeState nodeState = NodeLeft

type status string

const (
	Alive   status = "alive"
	Suspect status = "suspect"
	Failed  status = "failed"
	Left    status = "left"
)

type Member struct {
	Node
	HeartBeat          int
	Status             status
	Incarnation        int `json:"incarnation"`
	lastKnownHeartbeat time.Time
	TTL                time.Time
}

type UDPMessageRequest struct {
	MessageType string          `json:"messagetype"`
	Payload     json.RawMessage `json:"payload"`
}

var heartbeatStop = make(chan struct{})
var gossipStop = make(chan struct{})
var failureDetectionStop = make(chan struct{})

var selfNodeMu sync.Mutex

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

type SuspectRecord struct {
	Node Node
	Time time.Time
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

