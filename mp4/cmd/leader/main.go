package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"uuid"

	pb "rainstorm/proto"

	"google.golang.org/grpc"
	"gopkg.in/yaml.v3"
)

type Node struct {
	HostName string
	Port     int
}

type LeaderConfig struct {
	LeaderPort   int    `yaml:"leader_port"`
	SourcePort   int    `yaml:"source_port"`
	WorkerPort   int    `yaml:"worker_port"`
	Nodes        []Node `yaml:"nodes"`
	SourceClient pb.SourceServiceClient
	WorkerClient pb.WorkerServiceClient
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
	leader := &LeaderService{leaderConfig: config}

	conn, err := grpc.NewClient(fmt.Sprintf(":%d", config.SourcePort), grpc.WithInsecure())
	if err != nil {
		panic(err)
	}
	sourceClient := pb.NewSourceServiceClient(conn)

	conn, err = grpc.NewClient(fmt.Sprintf(":%d", config.WorkerPort), grpc.WithInsecure())
	if err != nil {
		panic(err)
	}

	workerClient := pb.NewWorkerServiceClient(conn)
	leader.leaderConfig.SourceClient = sourceClient
	leader.leaderConfig.WorkerClient = workerClient

	grpcServer := grpc.NewServer()

	// Register the leader service with the gRPC server
	pb.RegisterLeaderServiceServer(grpcServer, leader)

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

	runID := uuid.New().String()

	taskIDs := make([]*pb.TaskAddress, req.TasksPerStage)

	for i := 0; i < int(req.TasksPerStage); i++ {
		startTaskResp, err := s.leaderConfig.WorkerClient.StartTask(ctx, &pb.StartTaskRequest{
			RunId:      runID,
			StageId:    1,
			Executable: req.StageOps[0].Operation,
			Args:       req.StageOps[0].Args,
		})
		if err != nil {
			return nil, err
		}
		taskIDs[i] = startTaskResp.Task
	}

	sourceReq := &pb.ProduceRequest{
		RunId:       runID,
		InputFile:   req.InputFile,
		Stage1Tasks: taskIDs,
	}

	_, err := s.leaderConfig.SourceClient.Produce(ctx, sourceReq)
	if err != nil {
		return nil, err
	}

	log.Printf("Run submitted successfully for input file: %s\n", req.InputFile)

	return &pb.RunResponse{
		Accepted: true,
		RunId:    runID,
		Message:  "Run accepted and scheduled.",
	}, nil
}
