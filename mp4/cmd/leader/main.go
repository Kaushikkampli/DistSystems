package main

import (
	"context"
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
	SourcePort int    `yaml:"source_port"`
	Nodes      []Node `yaml:"nodes"`
}

type LeaderService struct {
	pb.UnimplementedLeaderServiceServer
	leaderConfig LeaderConfig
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
	pb.RegisterLeaderServiceServer(grpcServer, &LeaderService{leaderConfig: config})

	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", config.LeaderPort))
	if err != nil {
		panic(err)
	}

	log.Printf("Leader server listening on port %d\n", config.LeaderPort)

	if err := grpcServer.Serve(lis); err != nil {
		panic(err)
	}
}

func (s *LeaderService) SubmitRun(ctx context.Context, req *pb.RunRequest) (*pb.RunResponse, error) {
	log.Printf("Received SubmitRun request: %+v\n", req)

	conn, err := grpc.NewClient(fmt.Sprintf(":%d", s.leaderConfig.SourcePort), grpc.WithInsecure())
	if err != nil {
		return nil, err
	}
	sourceClient := pb.NewSourceServiceClient(conn)

	sourceReq := &pb.ProduceRequest{
		InputFile: req.InputFile,
	}

	_, err = sourceClient.Produce(ctx, sourceReq)
	if err != nil {
		return nil, err
	}

	log.Printf("Run submitted successfully for input file: %s\n", req.InputFile)

	return &pb.RunResponse{
		Accepted: true,
		RunId:    "run-12345",
		Message:  "Run accepted and scheduled.",
	}, nil
}
