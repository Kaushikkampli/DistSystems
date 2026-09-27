package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"time"
)

func startCLIServer(introducerIP *string, currentIP *string, UDPPort *string) {
	// Implementation for starting the CLI server
	scanner := bufio.NewScanner(os.Stdin)
	fmt.Print("\n> ")

	for scanner.Scan() {
		input := scanner.Text()

		// Handle other CLI commands here
		switch input {
		case "list_mem":
			for _, member := range syncRetriveMembers() {
				if member.Status == Alive {
					fmt.Printf("<%s, %s, %d>\n", member.IP, member.Port, member.Version)
				}
			}
		case "list_mem_debug":
			for _, member := range syncRetriveMembers() {
				fmt.Printf("<%s, %s, %d> Heartbeat: %d, Status: %s\n", member.IP, member.Port, member.Version, member.HeartBeat, member.Status)
			}
		case "list_self":
			if selfNode != nil {
				fmt.Printf("<%s, %s, %d>\n", selfNode.IP, selfNode.Port, selfNode.Version)
			}
		case "join":
			introducerAddr := net.JoinHostPort(*introducerIP, IntroducerPort)
			err := sendJoinReqToIntroducer(introducerAddr, currentIP, UDPPort)
			if err != nil {
				fmt.Printf("Error sending join request to introducer - %v", err)
			}
		case "gossip":
			for _, member := range syncRetriveMembers() {
				if selfNode == nil {
					continue
				}
				if member.IP != selfNode.IP || member.Port != selfNode.Port {
					go sendGossipMessage(member)
				}
			}
		case "leave":
			if selfNode != nil {
				localNodeState = NodeLeaving
				fmt.Printf("Received leave message from %s:%s\n", selfNode.IP, selfNode.Port)
				syncLeaveMemberFromMembershipMap(Member{Node: *selfNode, HeartBeat: heartBeat, Status: Left, TTL: time.Now().Add(3 * time.Second)})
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

func sendJoinReqToIntroducer(introducerAddr string, currentIP *string, UDPPort *string) error {
	conn, err := net.Dial("tcp", introducerAddr)
	if err != nil {
		fmt.Printf("Error connecting to introducer - %v", err)
		return err
	}
	defer conn.Close()

	selfNode = &Node{
		IP:      *currentIP,
		Port:    *UDPPort,
		Version: time.Now().Unix(),
	}
	localNodeState = NodeJoined

	joinMessage := IntroducerMessageRequest{
		MessageType: "JOIN",
		Node:        *selfNode,
	}

	err = json.NewEncoder(conn).Encode(joinMessage)
	if err != nil {
		fmt.Printf("Error sending join message - %v", err)
		return err
	}

	var resp Member
	err = json.NewDecoder(conn).Decode(&resp)
	if err != nil {
		fmt.Printf("Error receiving response from introducer - %v", err)
		return err
	}

	heartBeat = 0
	syncAddOrUpdateMemberInMembershipMap(Member{Node: *selfNode, HeartBeat: heartBeat})
	syncAddOrUpdateMemberInMembershipMap(resp)

	fmt.Println("Sent JOIN message to introducer")
	return nil
}
