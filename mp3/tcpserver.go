package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net"
	"os"
)

func initIntroducerServer(cliTCPPort *string) {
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

		go handleTCPConnection(conn)
	}
}

func handleTCPConnection(conn net.Conn) error {
	defer conn.Close()

	var req IntroducerMessageRequest
	for {
		err := json.NewDecoder(conn).Decode(&req)
		if err != nil {
			if err.Error() == "EOF" {
				fmt.Println("Connection closed by client")
				return nil
			}
			fmt.Printf("Error unmarshalling JSON - %v", err)
			return err
		}

		fmt.Printf("Received data: %+v\n", req)

		err = processMessage(conn, req)
		if err != nil {
			fmt.Printf("Error processing message - %v", err)
			return err
		}
	}
}

func processMessage(conn net.Conn, req IntroducerMessageRequest) error {
	switch req.MessageType {
	case "JOIN":
		if localNodeState == NodeLeaving || localNodeState == NodeLeft {
			return nil
		}
		// Handle join message
		log.Printf("[JOIN] Node <%s, %s, %d> joined the network\n", req.IP, req.Port, req.Version)
		member := Member{
			Node: Node{
				IP:        req.IP,
				Port:      req.Port,
				StorePort: req.StorePort,
				Version:   req.Version,
			},
			HeartBeat: 0,
			Status:    Alive,
		}
		if syncAddOrUpdateMemberInMembershipMap(member) {
			rebuildDHTRing()
		}

		// Update existing member's heartbeat and version
		json.NewEncoder(conn).Encode(Member{
			Node:        *selfNode,
			HeartBeat:   heartBeat,
			Status:      Alive,
			Incarnation: getSelfIncarnation(),
		})
		fmt.Printf("Current membership list: %+v\n", MembershipMap)
	case "LEAVE":
		// Handle leave message
		log.Printf("[LEAVE] Node <%s, %s, %d> left the network\n", req.IP, req.Port, req.Version)
		key := getMembershipKey(Member{
			Node: Node{
				IP:      req.IP,
				Port:    req.Port,
				Version: req.Version,
			},
		})
		syncDeleteMemberFromMembershipMap(key)
		fmt.Printf("Current membership list: %+v\n", MembershipMap)
	}

	return nil
}
