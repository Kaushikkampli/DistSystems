package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"rainstorm/internal/helper"
	pb "rainstorm/proto"
	"sync"
	"time"

	"google.golang.org/grpc"
	"gopkg.in/yaml.v3"
)

type sourceRun struct {
	mu      sync.RWMutex
	tasks   []*pb.TaskAddress
	clients []pb.TaskServiceClient
	conns   []*grpc.ClientConn
}

type Source struct {
	pb.UnimplementedSourceServiceServer
	runsMu sync.Mutex
	runs   map[string]*sourceRun
}

type SourceConfig struct {
	SourcePort   int `yaml:"source_port"`
	WorkerClient pb.WorkerServiceClient
}

func main() {
	fmt.Println("I am the source!")

	grpcServer := grpc.NewServer()
	sourceService := &Source{
		runs: make(map[string]*sourceRun),
	}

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

	taskClients, conns, err := dialStage1Clients(req.Stage1Tasks)
	if err != nil {
		return nil, err
	}

	runState := &sourceRun{
		tasks:   req.Stage1Tasks,
		clients: taskClients,
		conns:   conns,
	}

	s.runsMu.Lock()
	if s.runs == nil {
		s.runs = make(map[string]*sourceRun)
	}
	s.runs[req.RunId] = runState
	s.runsMu.Unlock()

	go func() {
		defer func() {
			s.runsMu.Lock()
			delete(s.runs, req.RunId)
			s.runsMu.Unlock()

			runState.mu.Lock()
			for _, conn := range runState.conns {
				if conn != nil {
					_ = conn.Close()
				}
			}
			runState.mu.Unlock()
		}()

		produceTuples(context.Background(), req.InputFile, req.RunId, int(req.InputRate), runState)
	}()

	return &pb.ProduceResponse{Accepted: true}, nil
}

func (s *Source) UpdateStage1Tasks(ctx context.Context, req *pb.UpdateStage1TasksRequest) (*pb.UpdateStage1TasksResponse, error) {
	if req == nil || req.RunId == "" {
		return nil, fmt.Errorf("missing run_id")
	}

	s.runsMu.Lock()
	runState, ok := s.runs[req.RunId]
	s.runsMu.Unlock()
	if !ok {
		return &pb.UpdateStage1TasksResponse{Accepted: false}, nil
	}

	clients, conns, err := dialStage1Clients(req.Stage1Tasks)
	if err != nil {
		return nil, err
	}

	runState.mu.Lock()
	oldConns := runState.conns
	runState.tasks = req.Stage1Tasks
	runState.clients = clients
	runState.conns = conns
	runState.mu.Unlock()

	for _, conn := range oldConns {
		if conn != nil {
			_ = conn.Close()
		}
	}
	log.Printf("Updated Stage 1 tasks for run %s (%d targets)", req.RunId, len(clients))
	return &pb.UpdateStage1TasksResponse{Accepted: true}, nil
}

func dialStage1Clients(tasks []*pb.TaskAddress) ([]pb.TaskServiceClient, []*grpc.ClientConn, error) {
	taskClients := make([]pb.TaskServiceClient, len(tasks))
	conns := make([]*grpc.ClientConn, len(tasks))
	for i, task := range tasks {
		addr := fmt.Sprintf("%s:%d", task.Ip, task.Port)
		if err := waitForReady(addr, 6); err != nil {
			log.Printf("task %s not ready at %s: %v", task.TaskId, addr, err)
			for j := 0; j < i; j++ {
				_ = conns[j].Close()
			}
			return nil, nil, err
		}
		conn, err := grpc.Dial(addr, grpc.WithInsecure())
		if err != nil {
			log.Printf("failed to dial gRPC: %v", err)
			for j := 0; j < i; j++ {
				_ = conns[j].Close()
			}
			return nil, nil, err
		}
		conns[i] = conn
		taskClients[i] = pb.NewTaskServiceClient(conn)
	}
	return taskClients, conns, nil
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
