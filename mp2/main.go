package main

import (
	"flag"
	"fmt"
	"time"
)

func main() {

	cliTCPPort := flag.String("cli-tcp-port", IntroducerPort, "client TCP port")
	UDPPort := flag.String("gossip-udp-port", UDPPort, "gossip UDP port")
	introducerIP := flag.String("introducer-ip", "localhost", "introducer IP address")

	flag.Parse()

	fmt.Printf("gossip UDP port: %s\n", *UDPPort)
	fmt.Printf("introducer IP: %s\n", *introducerIP)
	fmt.Printf("client TCP port: %s\n", *cliTCPPort)

	go initGossipServer(UDPPort)

	currentIP := "127.0.0.1"
	if *introducerIP == "localhost" {
		selfNode = &Node{
			IP:      currentIP,
			Port:    *UDPPort,
			Version: time.Now().Unix(),
		}
		localNodeState = NodeJoined
		syncAddMemberToMembershipMap(Member{Node: *selfNode, HeartBeat: heartBeat, Status: Alive})
		go initIntroducerServer(cliTCPPort)
	}

	go startGossipTicker(gossipStop)
	go heartbeatTicker(heartbeatStop)
	go failureDetectionTicker(failureDetectionStop)
	go cleanUpLeftMembers()
	startCLIServer(introducerIP, &currentIP, UDPPort)
}
