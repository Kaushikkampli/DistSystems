package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"rainstorm/internal/helper"
	pb "rainstorm/proto"
	"time"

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

	baseConfigFile, err := os.Open(helper.GetConfigPath())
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
		addr := fmt.Sprintf("%s:%d", task.Ip, task.Port)
		if err := waitForReady(addr, 6); err != nil {
			log.Printf("task %s not ready at %s: %v", task.TaskId, addr, err)
			return nil, err
		}
		conn, err := grpc.Dial(addr, grpc.WithInsecure())
		if err != nil {
			log.Printf("failed to dial gRPC: %v", err)
			return nil, err
		}
		defer conn.Close()
		taskClient := pb.NewTaskServiceClient(conn)
		taskClients[i] = taskClient
	}

	produceTuples(req.InputFile, req, taskClients)

	return &pb.ProduceResponse{Accepted: true}, nil
}

func waitForReady(addr string, maxAttempts int) error {
	backoff := 25 * time.Millisecond
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		conn, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
		if err == nil {
			conn.Close()
			return nil
		}
		lastErr = err
		time.Sleep(backoff)
		backoff *= 2
	}
	return lastErr
}
