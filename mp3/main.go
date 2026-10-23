package main

import (
	"fmt"
)

func main() {

	print("Initializing DHT...")
	initDHT()

	data, err := fetchBytesFromFile("data/test")
	if err != nil {
		fmt.Println("Error fetching bytes from file:", err)
		return
	}
	fmt.Println("Data from file:", string(data))

	PUT("kaushik", data)

	print("\nDHT: ")
	for _, node := range DHTNodes {
		fmt.Printf("%v - %x\n ", node.HostName, node.SHA)
	}
	fmt.Println()
}
