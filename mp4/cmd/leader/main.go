package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"rainstorm/internal/helper"
	"uuid"

	pb "rainstorm/proto"

	"google.golang.org/grpc"
	"gopkg.in/yaml.v3"
)

type Node struct {
	HostName string `yaml:"hostname"`
	LogFile  string `yaml:"logfile"`
}

type WorkerTarget struct {
	Host   string
	Client pb.WorkerServiceClient
}

type LeaderConfig struct {
	LeaderHost   string `yaml:"leader_host"`
	LeaderPort   int    `yaml:"leader_port"`
	SourceHost   string `yaml:"source_host"`
	SourcePort   int    `yaml:"source_port"`
	WorkerPort   int    `yaml:"worker_port"`
	Nodes        []Node `yaml:"nodes"`
	SourceClient pb.SourceServiceClient
	Workers      []WorkerTarget
}

type LeaderService struct {
	pb.UnimplementedLeaderServiceServer
	leaderConfig LeaderConfig
}

func main() {
	fmt.Println("I am the leader!")

	file, err := os.Open(helper.GetConfigPath())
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

	sourceAddr := fmt.Sprintf("%s:%d", config.SourceHost, config.SourcePort)
	conn, err := grpc.NewClient(sourceAddr, grpc.WithInsecure())
	if err != nil {
		panic(err)
	}
	leader.leaderConfig.SourceClient = pb.NewSourceServiceClient(conn)

	for _, node := range config.Nodes {
		workerAddr := fmt.Sprintf("%s:%d", node.HostName, config.WorkerPort)
		conn, err := grpc.NewClient(workerAddr, grpc.WithInsecure())
		if err != nil {
			panic(err)
		}
		leader.leaderConfig.Workers = append(leader.leaderConfig.Workers, WorkerTarget{
			Host:   node.HostName,
			Client: pb.NewWorkerServiceClient(conn),
		})
	}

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

	if len(s.leaderConfig.Workers) == 0 {
		return nil, fmt.Errorf("no workers configured")
	}

	taskIDs := make([]*pb.TaskAddress, req.TasksPerStage)

	for i := 0; i < int(req.TasksPerStage); i++ {
		worker := s.leaderConfig.Workers[i%len(s.leaderConfig.Workers)]
		startTaskResp, err := worker.Client.StartTask(ctx, &pb.StartTaskRequest{
			RunId:      runID,
			StageId:    1,
			Executable: req.StageOps[0].Operation,
			Args:       req.StageOps[0].Args,
		})
		if err != nil {
			return nil, fmt.Errorf("failed to start task on worker %s: %w", worker.Host, err)
		}
		log.Printf("Scheduled task %s on worker %s (%s:%d)\n",
			startTaskResp.TaskId, worker.Host, startTaskResp.Task.Ip, startTaskResp.Task.Port)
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
