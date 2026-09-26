package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"time"
)

func startCLIServer(introducerIP *string, currentIP *string, gossipUDPPort *string) {
	// Implementation for starting the CLI server
	scanner := bufio.NewScanner(os.Stdin)
	fmt.Print("\n> ")

	for scanner.Scan() {
		input := scanner.Text()

		// Handle other CLI commands here
		switch input {
		case "list_mem":
			for _, member := range MembershipMap {
				fmt.Printf("Member: %+v\n", member)
			}
		case "list_self":
			fmt.Printf("Current self: %+v\n", selfNode)
		case "join":
			introducerAddr := net.JoinHostPort(*introducerIP, IntroducerPort)
			err := sendJoinReqToIntroducer(introducerAddr, currentIP, gossipUDPPort)
			if err != nil {
				fmt.Printf("Error sending join request to introducer - %v", err)
			}
		case "exit":
			fmt.Println("Exiting CLI server...")
			return
		default:
			fmt.Printf("Unknown command: %s\n", input)
		}

		fmt.Print("\n> ")

		if err := scanner.Err(); err != nil {
			fmt.Printf("Error reading from CLI - %v", err)
		}
	}
}

func sendJoinReqToIntroducer(introducerAddr string, currentIP *string, gossipUDPPort *string) error {
	conn, err := net.Dial("tcp", introducerAddr)
	if err != nil {
		fmt.Printf("Error connecting to introducer - %v", err)
		return err
	}
	defer conn.Close()

	selfNode = Node{
		IP:      *currentIP,
		Port:    *gossipUDPPort,
		Version: time.Now().Unix(),
	}

	encoder := json.NewEncoder(conn)
	joinMessage := MessageRequest{
		MessageType: "JOIN",
		Node:        selfNode,
	}

	err = encoder.Encode(joinMessage)
	if err != nil {
		fmt.Printf("Error sending join message - %v", err)
		return err
	}

	MembershipMap[fmt.Sprintf("%s:%s:%v", selfNode.IP, selfNode.Port, selfNode.Version)] = Member{
		Node:      selfNode,
		HeartBeat: 0,
	}
	fmt.Println("Sent JOIN message to introducer")
	return nil
}
