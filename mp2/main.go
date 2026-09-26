package main

import (
	"flag"
	"fmt"
	"net"
	"os"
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

	go initServer(cliTCPPort)
	currentIP := "127.0.0.1"
	fmt.Println("introducer IP:", *introducerIP)
	if *introducerIP == "localhost" {
		selfNode = Node{
			IP:      currentIP,
			Port:    *gossipUDPPort,
			Version: time.Now().Unix(),
		}
	}
	MembershipMap[fmt.Sprintf("%s:%s:%v", selfNode.IP, selfNode.Port, selfNode.Version)] = Member{
		Node:      selfNode,
		HeartBeat: 0,
	}
	startCLIServer(introducerIP, &currentIP, gossipUDPPort)
}

func initServer(cliTCPPort *string) {
	listener, err := net.Listen("tcp", ":"+*cliTCPPort)
	if err != nil {
		fmt.Printf("Error starting listener on port %s - %v", *cliTCPPort, err)
		os.Exit(1)
	}
	fmt.Printf("Listening on port %s\n", *cliTCPPort)

	defer listener.Close()

	for {
		conn, err := listener.Accept()
		if err != nil {
			fmt.Printf("Error accepting connection - %v", err)
			continue
		}

		go handleConnection(conn)
	}
}
