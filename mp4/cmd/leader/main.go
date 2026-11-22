package main

import (
	"fmt"
	"log"
	"net"
	"os"

	pb "rainstorm/proto"

	"google.golang.org/grpc"
	"gopkg.in/yaml.v3"
)

type Node struct {
	HostName string
	Port     int
}

type LeaderConfig struct {
	LeaderPort int    `yaml:"leader_port"`
	Nodes      []Node `yaml:"nodes"`
}

type LeaderService struct {
	pb.UnimplementedLeaderServiceServer
}

func main() {
	fmt.Println("I am the leader!")

	file, err := os.Open("base_config.yaml")
	if err != nil {
		panic(err)
	}
	defer file.Close()

	// Read the file and parse the YAML
	var config LeaderConfig
	decoder := yaml.NewDecoder(file)
	if err := decoder.Decode(&config); err != nil {
		panic(err)
	}

	fmt.Printf("Parsed config: %+v\n", config)

	grpcServer := grpc.NewServer()

	// Register the leader service with the gRPC server
	pb.RegisterLeaderServiceServer(grpcServer, &LeaderService{})

	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", config.LeaderPort))
	if err != nil {
		panic(err)
	}

	if err := grpcServer.Serve(lis); err != nil {
		panic(err)
	}

	log.Printf("Leader server listening on port %d\n", config.LeaderPort)
}
