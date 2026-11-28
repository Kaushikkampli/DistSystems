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

type Source struct {
	pb.UnimplementedSourceServiceServer
}

type SourceConfig struct {
	SourcePort   int `yaml:"source_port"`
	WorkerClient pb.WorkerServiceClient
}

func main() {
	fmt.Println("I am the source!")

	grpcServer := grpc.NewServer()
	sourceService := &Source{}

	pb.RegisterSourceServiceServer(grpcServer, sourceService)

	baseConfigFile, err := os.Open("base_config.yaml")
	if err != nil {
		panic(err)
	}
	defer baseConfigFile.Close()

	var config SourceConfig
	err = yaml.NewDecoder(baseConfigFile).Decode(&config)
	if err != nil {
		panic(err)
	}

	tcpListener, err := net.Listen("tcp", fmt.Sprintf(":%d", config.SourcePort))
	if err != nil {
		panic(err)
	}

	fmt.Println("Source server listening on port", config.SourcePort)

	if err := grpcServer.Serve(tcpListener); err != nil {
		panic(err)
	}
}

func (s *Source) Produce(ctx context.Context, req *pb.ProduceRequest) (*pb.ProduceResponse, error) {
	// Implementation for producing tuples
	log.Printf("Received Produce request: %+v\n", req)

	taskClients := make([]pb.TaskServiceClient, len(req.Stage1Tasks))
	for i, task := range req.Stage1Tasks {
		conn, err := grpc.Dial(fmt.Sprintf("%s:%d", task.Ip, task.Port), grpc.WithInsecure())
		if err != nil {
			log.Printf("failed to dial gRPC: %v", err)
			return nil, err
		}
		taskClient := pb.NewTaskServiceClient(conn)
		taskClients[i] = taskClient
	}

	produceTuples(req.InputFile, req, taskClients)

	return &pb.ProduceResponse{Accepted: true}, nil
}
