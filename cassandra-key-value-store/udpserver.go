package main

import (
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net"
	"os"
)

const GossipFanout = 2

func initGossipServer(UDPPort *string) {
	addr, err := net.ResolveUDPAddr("udp", ":"+*UDPPort)
	if err != nil {
		fmt.Printf("Error resolving UDP address - %v", err)
		os.Exit(1)
	}

	conn, err := net.ListenUDP("udp", addr)
	if err != nil {
		fmt.Printf("Error starting UDP listener on port %s - %v", *UDPPort, err)
		os.Exit(1)
	}

	go handleUDPMessages(conn)
}

func handleUDPMessages(conn *net.UDPConn) {
	defer conn.Close()

	buffer := make([]byte, 65535)

	for {
		n, _, err := conn.ReadFromUDP(buffer)
		if err != nil {
			fmt.Println("UDP read error:", err)
			return
		}

		if rand.Float64() < getDropRate() {
			log.Println("[DROP] Dropped incoming UDP message at receiver")
			continue
		}

		var udpMessage UDPMessageRequest
		if err := json.Unmarshal(buffer[:n], &udpMessage); err != nil {
			fmt.Println("JSON decode error:", err)
			continue
		}

		processUDPMessage(udpMessage)
	}
}

func processUDPMessage(udpMessage UDPMessageRequest) {
	if localNodeState == NodeLeaving || localNodeState == NodeLeft {
		return
	}

	switch udpMessage.MessageType {
	case "GOSSIP":
		var membershipList []Member
		if err := json.Unmarshal(udpMessage.Payload, &membershipList); err != nil {
			fmt.Println("JSON decode error:", err)
			return
		}

		//fmt.Printf("Received gossip message: %+v\n", membershipList)

		for _, member := range membershipList {
			if selfNode != nil && getMembershipKey(member) == getMembershipKey(Member{Node: *selfNode}) {
				if member.Status == Suspect {
					incrementSelfIncarnation()
					log.Printf("[REFUTATION] Refuting suspicion! Incarnation increased to %d\n", getSelfIncarnation())
				}
				continue
			}

			if syncAddOrUpdateMemberInMembershipMap(member) {
				rebuildDHTRing()
			}
		}
	case "SWITCH":
		var mode string
		if err := json.Unmarshal(udpMessage.Payload, &mode); err == nil {
			setSuspicion(mode == "suspect")
			log.Printf("[PROTOCOL] Switched to %s via broadcast\n", mode)
		}
	case "SET_DROP_RATE":
		var rate float64
		if err := json.Unmarshal(udpMessage.Payload, &rate); err == nil {
			setDropRate(rate)
			log.Printf("[DROP_RATE] Set to %v via broadcast\n", rate)
		}
	case "CONSISTENCY_MODE":
		var mode ConsistencyMode
		if err := json.Unmarshal(udpMessage.Payload, &mode); err == nil {
			setConsistencyMode(mode)
			log.Printf("[CONSISTENCY] Set mode to %s via broadcast\n", mode)
		}
	default:
		fmt.Printf("Unknown UDP message type: %s\n", udpMessage.MessageType)
	}
}

func broadcastUDPMessage(messageType string, payload any) {
	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		return
	}

	msg := UDPMessageRequest{
		MessageType: messageType,
		Payload:     payloadBytes,
	}
	data, err := json.Marshal(msg)
	if err != nil {
		return
	}

	for _, member := range syncRetriveMembers() {
		if selfNode != nil && getMembershipKey(member) == getMembershipKey(Member{Node: *selfNode}) {
			continue
		}
		if member.Status != Alive {
			continue
		}

		conn, err := net.Dial("udp", net.JoinHostPort(member.IP, member.Port))
		if err == nil {
			conn.Write(data)
			conn.Close()
		}
	}
}

func sendGossipMessages() {
	members := syncRetriveMembers()

	sent := 0
	for _, i := range rand.Perm(len(members)) {
		if sent >= GossipFanout {
			break
		}
		member := members[i]
		if selfNode != nil && getMembershipKey(member) == getMembershipKey(Member{Node: *selfNode}) {
			continue
		}
		if member.Status != Alive {
			continue
		}
		err := sendGossipMessage(member)
		if err != nil {
			fmt.Printf("Error sending gossip to %s:%s - %v\n", member.IP, member.Port, err)
		}
		sent++
	}
}

func sendGossipMessage(member Member) error {
	// Implementation for sending a gossip message to a specific member

	membershipList := syncRetriveMembers()

	payload, err := json.Marshal(membershipList)
	if err != nil {
		return err
	}

	udpMessage := UDPMessageRequest{
		MessageType: "GOSSIP",
		Payload:     payload,
	}

	data, err := json.Marshal(udpMessage)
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
	//log.Printf("[BANDWIDTH] Sent %d bytes | Nodes: %d\n", len(data), len(membershipList))
	return err
}
