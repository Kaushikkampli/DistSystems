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
	Alive  status = "alive"
	Failed status = "failed"
	Left   status = "left"
)

type Member struct {
	Node
	HeartBeat          int
	Status             status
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
