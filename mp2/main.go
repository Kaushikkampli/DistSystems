package main

import (
	"flag"
	"fmt"
	"os"
	"time"
)

func main() {

	hostname, err := os.Hostname()
	if err != nil {
		fmt.Printf("Error getting hostname: %v\n", err)
		os.Exit(1)
	}

	cliTCPPort := flag.String("cli-tcp-port", IntroducerPort, "client TCP port")
	UDPPort := flag.String("gossip-udp-port", UDPPort, "gossip UDP port")
	introducerIP := flag.String("introducer-ip", hostname, "introducer IP address")

	flag.Parse()

	fmt.Printf("gossip UDP port: %s\n", *UDPPort)
	fmt.Printf("introducer IP: %s\n", *introducerIP)
	fmt.Printf("client TCP port: %s\n", *cliTCPPort)

	go initGossipServer(UDPPort)

	if *introducerIP == hostname {
		selfNode = &Node{
			IP:      hostname,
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
	startCLIServer(introducerIP, &hostname, UDPPort)
}
