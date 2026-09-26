package main

import "encoding/json"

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
	GossipUDPPort  string = "5000"
)

var selfNode *Node

type status string

const (
	Alive status = "alive"
	Left  status = "left"
)

type Member struct {
	Node
	HeartBeat int
	Status    status
}

type UDPMessageRequest struct {
	MessageType string          `json:"messagetype"`
	Payload     json.RawMessage `json:"payload"`
}
