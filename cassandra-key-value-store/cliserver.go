package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/rpc"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
)

func startCLIServer(introducerIP *string, currentIP *string, HTTPStorePort *string, UDPPort *string) {
	// Implementation for starting the CLI server
	scanner := bufio.NewScanner(os.Stdin)
	fmt.Print("\n> ")

	for scanner.Scan() {
		input := scanner.Text()
		parts := strings.Fields(input)
		if len(parts) == 0 {
			fmt.Print("\n> ")
			continue
		}

		// Handle other CLI commands here
		switch parts[0] {
		case "list_mem":
			for _, member := range syncRetriveMembers() {
				if member.Status == Alive {
					fmt.Printf("<%s, %s, %d>\n", member.IP, member.Port, member.Version)
				}
			}
		case "list_mem_dht":
			for _, dhtnode := range syncGetDHTNodes() {
				fmt.Printf("%s:%s - %x\n", dhtnode.node.IP, dhtnode.node.Port, dhtnode.SHA)
			}

		case "list_mem_debug":
			for _, member := range syncRetriveMembers() {
				fmt.Printf("<%s, %s, %d> Heartbeat: %d, Status: %s, Incarnation: %d\n", member.IP, member.Port, member.Version, member.HeartBeat, member.Status, member.Incarnation)
			}
		case "display_suspects":
			records := getSuspectHistory()
			if len(records) == 0 {
				fmt.Println("No suspects recorded since launch.")
			} else {
				for _, r := range records {
					fmt.Printf("<%s, %s, %d> at %s\n", r.Node.IP, r.Node.Port, r.Node.Version, r.Time.Format("2006-01-02 15:04:05.000"))
				}
			}
		case "list_self":
			if selfNode != nil {
				fmt.Printf("<%s, %s, %d>\n", selfNode.IP, selfNode.Port, selfNode.Version)
			}
		case "set_drop_rate":
			if len(parts) > 1 {
				rate, err := strconv.ParseFloat(parts[1], 64)
				if err == nil && rate >= 0.0 && rate <= 1.0 {
					setDropRate(rate)
					fmt.Printf("Drop rate set to %v\n", rate)
					if len(parts) > 2 && parts[2] == "all" {
						go broadcastUDPMessage("SET_DROP_RATE", rate)
					}
				} else {
					fmt.Println("Please provide a number between 0.0 and 1.0 (e.g. 0.1 for 10%)")
				}
			} else {
				fmt.Println("Usage: set_drop_rate <0.0 - 1.0> [all]")
			}
		case "display_protocol":
			if isSuspicionEnabled() {
				fmt.Println("Protocol: Gossip+S (Suspicion enabled)")
			} else {
				fmt.Println("Protocol: Gossip (Suspicion disabled)")
			}
		case "switch":
			if len(parts) > 1 {
				mode := parts[1]
				switch mode {
				case "suspect":
					setSuspicion(true)
					log.Println("[PROTOCOL] Switched to Gossip+S (Suspicion enabled)")
					go broadcastUDPMessage("SWITCH", "suspect")
				case "nosuspect":
					setSuspicion(false)
					log.Println("[PROTOCOL] Switched to Gossip (Suspicion disabled)")
					go broadcastUDPMessage("SWITCH", "nosuspect")
				default:
					fmt.Println("Usage: switch <suspect | nosuspect>")
				}
			} else {
				fmt.Println("Usage: switch <suspect | nosuspect>")
			}
		case "join":
			if localNodeState == NodeJoined && selfNode != nil && *introducerIP == selfNode.IP {
				fmt.Println("Already joined as introducer.")
				break
			}
			introducerAddr := net.JoinHostPort(*introducerIP, IntroducerPort)
			err := sendJoinReqToIntroducer(introducerAddr, currentIP, HTTPStorePort, UDPPort)
			if err != nil {
				fmt.Printf("Error sending join request to introducer - %v\n", err)
			}

			rebuildDHTRing()
		case "gossip":
			for _, member := range syncRetriveMembers() {
				if selfNode == nil {
					continue
				}
				if getMembershipKey(member) != getMembershipKey(Member{Node: *selfNode}) {
					go sendGossipMessage(member)
				}
			}
		case "leave":
			if selfNode != nil {
				localNodeState = NodeLeaving
				log.Printf("[LEAVE] Self node <%s, %s, %d> left the network\n", selfNode.IP, selfNode.Port, selfNode.Version)
				syncLeaveMemberFromMembershipMap(Member{Node: *selfNode, HeartBeat: heartBeat, Status: Left, TTL: time.Now().Add(3 * time.Second)})
			}
		case "put":
			if len(parts) != 3 {
				fmt.Println("Usage: put <key> <localfilename>")
				continue
			}

			key := parts[1]
			filename := parts[2]

			ackNodes, err := StoreKey(filename, key)
			if err != nil {
				fmt.Println("Error in StoreKey:", err)
				continue
			}

			fmt.Printf("PUT operation for key '%s' completed. Acknowledged by nodes:\n", key)
			for _, node := range ackNodes {
				fmt.Printf("- %s\n", node.node.IP)
			}

		case "get":
			if len(parts) != 3 {
				fmt.Println("Usage: get <key> <localfilename>")
				continue
			}

			key := parts[1]
			filename := parts[2]

			var value StoreEntry
			var err error
			switch getConsistencyMode() {
			case EventualNoRR, EventualRR:
				value, err = getEventual(key)
			case Strong:
				value, err = getStrong(key)
			default:
				dhtNode := getNodeForKey(key)
				value, err = sendGetKeyRequest(dhtNode.node.IP+":"+dhtNode.node.StorePort, key)
			}
			if err != nil {
				fmt.Println("Error sending GET:", err)
				continue
			}

			file, err := os.OpenFile(filename, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0666)
			if err != nil {
				fmt.Println("Error writing to file:", err)
				continue
			}
			defer file.Close()

			// jsonEntry, err := json.Marshal(value)
			// if err != nil {
			// 	fmt.Println("Error marshalling value to JSON:", err)
			// 	continue
			// }

			_, err = file.Write(value.Value)
			if err != nil {
				fmt.Println("Error writing to file:", err)
				continue
			}

		case "getfromreplica":
			if len(parts) != 4 {
				fmt.Println("Usage: getfromreplica <VMaddress> <key> <localfilename>")
				continue
			}

			address := parts[1]
			key := parts[2]
			filename := parts[3]
			value, err := sendGetKeyRequest(address, key)
			if err != nil {
				if err == errnotFound {
					fmt.Println("NOT_FOUND")
				} else {
					fmt.Println("Error sending GET:", err)
				}
				continue
			}

			file, err := os.OpenFile(filename, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0666)
			if err != nil {
				fmt.Println("Error writing to file:", err)
				continue
			}
			fmt.Printf("GET_FROM_REPLICA succeeded. Version: %s\n", value.Version.Timestamp)
			defer file.Close()

			// jsonEntry, err := json.Marshal(value)
			// if err != nil {
			// 	fmt.Println("Error marshalling value to JSON:", err)
			// 	continue
			// }

			_, err = file.Write(value.Value)
			if err != nil {
				fmt.Println("Error writing to file:", err)
				continue
			}

		case "multiput":
			key, vmAddresses, err := parseMultiputCommand(input)
			if err != nil {
				fmt.Println("Usage: multiput (key, VMi,…,VMj)")
				continue
			}

			for index, vm := range vmAddresses {
				go func(index int, vm string) {
					client, err := rpc.Dial("tcp", vm)
					if err != nil {
						fmt.Println(err)
						return
					}
					defer client.Close()

					var response bool
					err = client.Call("Storage.MultiPut", MultiPutRequest{
						Index: index + 1,
						Key:   key,
					}, &response)
					if err != nil {
						fmt.Println(err)
					}
				}(index, vm)
			}

		case "ls":
			if len(parts) != 2 {
				fmt.Println("Usage: ls <key>")
				continue
			}

			key := parts[1]
			dhtNodes := fetchDHTNodesWithKey(key)
			if len(dhtNodes) == 0 {
				fmt.Println("No DHT nodes found for the key.")
				continue
			}

			fmt.Printf("key %s SHA - '%x':\n", key, hashKey(key))

			fmt.Printf("DHT nodes for key '%s':\n", key)
			for _, node := range dhtNodes {
				fmt.Printf("%s - %x\n", node.node.IP+":"+node.node.Port, node.SHA)
			}

		case "list_mem_ids":
			for _, dhtnode := range DHTNodes {
				fmt.Printf("%s - %x\n", dhtnode.node.IP, dhtnode.SHA)
			}
		case "liststore":
			if selfNode == nil {
				fmt.Println("Local node is not initialized.")
				continue
			}

			keyStoreMutex.Lock()
			keys := make([]string, 0, len(KeyStore))
			for key := range KeyStore {
				keys = append(keys, key)
			}
			keyStoreMutex.Unlock()

			sort.Strings(keys)
			fmt.Printf("VM: %s:%s\n", selfNode.IP, selfNode.StorePort)
			fmt.Printf("Ring ID: %x\n", hashKey(selfNode.IP+":"+selfNode.Port))
			for _, key := range keys {
				fmt.Printf("%s - %x\n", key, hashKey(key))
			}
		case "consistency_mode":
			if len(parts) != 2 {
				fmt.Println("Usage: consistency_mode <strong | eventual-noRR | eventual-RR>")
				continue
			}

			var mode ConsistencyMode
			switch parts[1] {
			case string(Strong):
				mode = Strong
			case string(EventualNoRR):
				mode = EventualNoRR
			case string(EventualRR):
				mode = EventualRR
			default:
				fmt.Println("Usage: consistency_mode <strong | eventual-noRR | eventual-RR>")
				continue
			}

			setConsistencyMode(mode)
			go broadcastUDPMessage("CONSISTENCY_MODE", mode)
			fmt.Printf("Consistency mode set to %s\n", mode)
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

func parseMultiputCommand(input string) (string, []string, error) {
	args := strings.TrimSuffix(strings.TrimPrefix(input, "multiput ("), ")")
	fields := strings.Split(args, ",")
	if len(fields) < 2 {
		return "", nil, fmt.Errorf("invalid multiput command")
	}

	key := strings.TrimSpace(fields[0])
	vms := fields[1:]
	for i := range vms {
		vms[i] = strings.TrimSpace(vms[i])
	}

	return key, vms, nil
}

func sendJoinReqToIntroducer(introducerAddr string, currentIP *string, HTTPStorePort *string, UDPPort *string) error {
	conn, err := net.Dial("tcp", introducerAddr)
	if err != nil {
		fmt.Printf("Error connecting to introducer - %v", err)
		return err
	}
	defer conn.Close()

	selfNode = &Node{
		IP:        *currentIP,
		Port:      *UDPPort,
		StorePort: *HTTPStorePort,
		Version:   time.Now().Unix(),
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
	syncAddOrUpdateMemberInMembershipMap(Member{Node: *selfNode, HeartBeat: heartBeat, Status: Alive, Incarnation: getSelfIncarnation()})
	syncAddOrUpdateMemberInMembershipMap(resp)

	fmt.Println("Sent JOIN message to introducer")
	return nil
}
