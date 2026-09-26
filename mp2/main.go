package main

import (
	"flag"
	"fmt"
	"time"
)

func main() {

	cliTCPPort := flag.String("cli-tcp-port", IntroducerPort, "client TCP port")
	gossipUDPPort := flag.String("gossip-udp-port", GossipUDPPort, "gossip UDP port")
	introducerIP := flag.String("introducer-ip", "localhost", "introducer IP address")

	flag.Parse()

	fmt.Printf("gossip UDP port: %s\n", *gossipUDPPort)
	fmt.Printf("introducer IP: %s\n", *introducerIP)
	fmt.Printf("client TCP port: %s\n", *cliTCPPort)

	go initGossipServer(gossipUDPPort)

	currentIP := "127.0.0.1"
	if *introducerIP == "localhost" {
		selfNode = &Node{
			IP:      currentIP,
			Port:    *gossipUDPPort,
			Version: time.Now().Unix(),
		}
		syncAddMemberToMembershipMap(Member{Node: *selfNode, HeartBeat: heartBeat, Status: Alive})
		go initIntroducerServer(cliTCPPort)
	}

	go startGossipTicker()
	go heartBeatTicker()
	startCLIServer(introducerIP, &currentIP, gossipUDPPort)
}
