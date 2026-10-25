package main

import (
	"bufio"
	"fmt"
	"os"
	"strings"
	"time"
)

var hostName string
var port string

func main() {
	var err error
	hostName, err = os.Hostname()
	if err != nil {
		panic(err)
	}

	fmt.Println("Initializing DHT...")
	initDHT()

	runCLI()
}

func runCLI() {
	scanner := bufio.NewScanner(os.Stdin)

	fmt.Println("Enter the port to run the server: ")
	scanner.Scan()
	port = scanner.Text()
	if port == "" {
		port = "8000"
	}

	go startServer(port)

	fmt.Println("Commands: put <key> <localfilename>, list_mem_ids, quit")

	for {
		fmt.Print("> ")

		if !scanner.Scan() {
			if err := scanner.Err(); err != nil {
				fmt.Println("Error reading command:", err)
			}
			return
		}

		parts := strings.Fields(scanner.Text())
		if len(parts) == 0 {
			continue
		}

		cmd := parts[0]

		switch cmd {
		case "put":
			if len(parts) != 3 {
				fmt.Println("Usage: put <key> <localfilename>")
				continue
			}

			key := parts[1]
			filename := parts[2]

			value, err := fetchBytesFromFile(filename)
			if err != nil {
				fmt.Println("Error reading value file:", err)
				continue
			}

			dhtNode := getNodeForKey(key)
			err = sendPutRequest(dhtNode, StoreEntry{
				Key:   key,
				Value: value,
				Version: Version{
					Timestamp: time.Now(),
					ProcessId: hostName,
				},
			})
			if err != nil {
				fmt.Println("Error sending PUT:", err)
				continue
			}

			fmt.Printf("PUT sent to %s\n", dhtNode.HostName)

		case "list_mem_ids":
			for _, node := range DHTNodes {
				fmt.Printf("%s - %x\n", node.HostName, node.SHA)
			}

		case "quit", "exit":
			return

		default:
			fmt.Printf("Unknown command: %s\n", parts[0])
		}
	}
}
