package main

type Node struct {
	IP      string `json:"ip"`
	Port    string `json:"port"`
	Version int64  `json:"version"`
}

type Member struct {
	Node
	HeartBeat int
}

type MessageRequest struct {
	MessageType string `json:"messagetype"`
	Node
}

var MembershipMap = make(map[string]Member)

const (
	IntroducerPort string = "8080"
	GossipUDPPort  string = "5000"
)

var selfNode Node
