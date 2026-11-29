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
	leaderConfig *LeaderConfig
}

func main() {
	fmt.Println("I am the leader!")

	file, err := os.Open(helper.GetConfigPath())
	if err != nil {
		panic(err)
	}
	defer file.Close()

	// Read the file and parse the YAML
	var config *LeaderConfig
	decoder := yaml.NewDecoder(file)
	if err := decoder.Decode(&config); err != nil {
		panic(err)
	}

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

	fmt.Printf("Parsed config: %+v\n", config)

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

	nStages := len(req.StageOps)
	if nStages == 0 {
		return nil, fmt.Errorf("no stage operations specified")
	}
	if req.TasksPerStage <= 0 {
		return nil, fmt.Errorf("tasks_per_stage must be positive")
	}

	stageTasks := make([][]*pb.TaskAddress, nStages+1)

	for stage := nStages; stage > 0; stage-- {
		stageTasks[stage] = make([]*pb.TaskAddress, req.TasksPerStage)

		var nextStageTasks []*pb.TaskAddress
		var outputFile string
		if stage < nStages {
			nextStageTasks = stageTasks[stage+1]
		} else {
			outputFile = req.OutputFile
		}

		for i := 0; i < int(req.TasksPerStage); i++ {
			worker := s.leaderConfig.Workers[i%len(s.leaderConfig.Workers)]
			startTaskResp, err := worker.Client.StartTask(ctx, &pb.StartTaskRequest{
				RunId:          runID,
				StageId:        int32(stage),
				Executable:     req.StageOps[stage-1].Operation,
				Args:           req.StageOps[stage-1].Args,
				NextStageTasks: nextStageTasks,
				OutputFile:     outputFile,
			})
			if err != nil {
				return nil, fmt.Errorf("failed to start stage %d task on worker %s: %w", stage, worker.Host, err)
			}
			log.Printf("Scheduled stage %d task %s on worker %s (%s:%d)\n",
				stage, startTaskResp.TaskId, worker.Host, startTaskResp.Task.Ip, startTaskResp.Task.Port)
			stageTasks[stage][i] = startTaskResp.Task
		}
	}

	sourceReq := &pb.ProduceRequest{
		RunId:       runID,
		InputFile:   req.InputFile,
		Stage1Tasks: stageTasks[1],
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
