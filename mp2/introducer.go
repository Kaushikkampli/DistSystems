package main

import (
	"encoding/json"
	"fmt"
	"net"
)

func handleConnection(conn net.Conn) error {
	defer conn.Close()

	decoder := json.NewDecoder(conn)

	var req MessageRequest
	for {
		err := decoder.Decode(&req)
		if err != nil {
			if err.Error() == "EOF" {
				fmt.Println("Connection closed by client")
				return nil
			}
			fmt.Printf("Error unmarshalling JSON - %v", err)
			return err
		}

		fmt.Printf("Received data: %+v\n", req)

		err = processMessage(req)
		if err != nil {
			fmt.Printf("Error processing message - %v", err)
			return err
		}
	}
}

func processMessage(req MessageRequest) error {
	switch req.MessageType {
	case "JOIN":
		// Handle join message
		fmt.Printf("Node %s:%s joined the network\n", req.IP, req.Port)
		key := fmt.Sprintf("%s:%s:%v", req.IP, req.Port, req.Version)

		member, exists := MembershipMap[key]
		if exists {
			// Update existing member's heartbeat and version
			member.HeartBeat++
			member.Version = req.Version
			MembershipMap[key] = member
		} else {
			// Add new member to the membership map
			MembershipMap[key] = Member{
				Node: Node{
					IP:      req.IP,
					Port:    req.Port,
					Version: req.Version,
				},
				HeartBeat: 0,
			}
		}
		fmt.Printf("Current membership list: %+v\n", MembershipMap)
	case "LEAVE":
		// Handle leave message
		fmt.Printf("Node %s:%s left the network\n", req.IP, req.Port)
		key := fmt.Sprintf("%s:%s:%v", req.IP, req.Port, req.Version)
		delete(MembershipMap, key)
		fmt.Printf("Current membership list: %+v\n", MembershipMap)
	}

	return nil
}
