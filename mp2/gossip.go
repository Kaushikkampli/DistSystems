package main

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
)

func initGossipServer(gossipUDPPort *string) {
	addr, err := net.ResolveUDPAddr("udp", ":"+*gossipUDPPort)
	if err != nil {
		fmt.Printf("Error resolving UDP address - %v", err)
		os.Exit(1)
	}

	conn, err := net.ListenUDP("udp", addr)
	if err != nil {
		fmt.Printf("Error starting UDP listener on port %s - %v", *gossipUDPPort, err)
		os.Exit(1)
	}

	go handleGossipMessages(conn)
}

func handleGossipMessages(conn *net.UDPConn) {
	defer conn.Close()

	buffer := make([]byte, 65535)

	for {
		n, _, err := conn.ReadFromUDP(buffer)
		if err != nil {
			fmt.Println("UDP read error:", err)
			return
		}

		var membershipList []Member
		if err := json.Unmarshal(buffer[:n], &membershipList); err != nil {
			fmt.Println("JSON decode error:", err)
			continue
		}

		//fmt.Printf("Received gossip message: %+v\n", membershipList)

		for _, member := range membershipList {
			if selfNode != nil && (member.IP == selfNode.IP && member.Port == selfNode.Port) {
				continue
			}
			syncAddOrUpdateMemberInMembershipMap(member)
		}
	}
}

func sendGossipMessages() {
	for _, member := range MembershipMap {
		if selfNode == nil {
			continue
		}
		if member.IP != selfNode.IP || member.Port != selfNode.Port {
			err := sendGossipMessage(member, MembershipMap)
			if err != nil {
				fmt.Printf("Error sending gossip message to %s:%s - %v", member.IP, member.Port, err)
			}
		}
	}
}

func sendGossipMessage(member Member, membershipMap map[string]Member) error {
	// Implementation for sending a gossip message to a specific member

	membershipList := make([]Member, 0, len(membershipMap))
	for _, m := range membershipMap {
		membershipList = append(membershipList, m)
	}

	data, err := json.Marshal(membershipList)
	if err != nil {
		return err
	}

	// Send the gossip message to the member
	conn, err := net.Dial("udp", net.JoinHostPort(member.IP, member.Port))
	if err != nil {
		return err
	}
	defer conn.Close()

	_, err = conn.Write(data)
	return err
}
