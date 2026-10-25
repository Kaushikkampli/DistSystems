package main

import (
	"encoding/json"
	"time"
)

type Node struct {
	IP        string `json:"ip"`
	Port      string `json:"port"`
	StorePort string `json:"storeport"`
	Version   int64  `json:"version"`
}

type IntroducerMessageRequest struct {
	MessageType string `json:"messagetype"`
	Node
}

const (
	IntroducerPort string = "8000"
	HTTPStorePort  string = "8080"
	UDPPort        string = "5000"
)

type nodeState string

const (
	NodeJoined  nodeState = "joined"
	NodeLeaving nodeState = "leaving"
	NodeLeft    nodeState = "left"
)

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

type SuspectRecord struct {
	Node Node
	Time time.Time
}
