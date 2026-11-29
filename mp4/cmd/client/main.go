package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"rainstorm/internal/helper"
	pb "rainstorm/proto"
	"strconv"

	"google.golang.org/grpc"
	"gopkg.in/yaml.v3"
)

type ClientConfig struct {
	LeaderHost string `yaml:"leader_host"`
	LeaderPort int    `yaml:"leader_port"`
}

type inputCommand struct {
	Stages         int
	TasksPerStage  int
	StageOps       []string
	StageArgs      []string
	InputFile      string
	DKVSOutputFile string
}

func main() {
	fmt.Println("I am the client!")
	args := os.Args[1:]

	if len(args) < 2 {
		fmt.Println("Usage: client <config_file>")
		os.Exit(1)
	}

	stages, err := strconv.Atoi(args[0])
	if err != nil {
		fmt.Println("Error parsing stages:", err)
		os.Exit(1)
	}
	tasks_per_stage, err := strconv.Atoi(args[1])
	if err != nil {
		fmt.Println("Error parsing tasks per stage:", err)
		os.Exit(1)
	}

	ind := 2
	stage_ops := make([]string, stages)
	stage_args := make([]string, stages)

	for i := 0; i < stages; i++ {
		stage_ops[i] = args[ind]
		stage_args[i] = args[ind+1]
		ind += 2
	}

	input_file := args[ind]
	ind += 1

	dkvs_dest_file := args[ind]
	ind += 1

	input := inputCommand{
		Stages:         stages,
		TasksPerStage:  tasks_per_stage,
		StageOps:       stage_ops,
		StageArgs:      stage_args,
		InputFile:      input_file,
		DKVSOutputFile: dkvs_dest_file,
	}

	operations := make([]*pb.StageOperation, len(stage_ops))
	for i := 0; i < stages; i++ {
		operations[i] = &pb.StageOperation{
			Operation: stage_ops[i],
			Args:      []string{stage_args[i]},
		}
	}

	log.Printf("Parsed input command: %+v\n", input)

	configPath := helper.GetConfigPath()
	file, err := os.Open(configPath)
	if err != nil {
		log.Fatalf("Failed to open %s: %v", configPath, err)
	}
	defer file.Close()

	var config ClientConfig
	if err := yaml.NewDecoder(file).Decode(&config); err != nil {
		log.Fatalf("Failed to parse %s: %v", configPath, err)
	}
	if config.LeaderHost == "" {
		config.LeaderHost = "localhost"
	}

	leaderAddr := fmt.Sprintf("%s:%d", config.LeaderHost, config.LeaderPort)
	conn, err := grpc.NewClient(leaderAddr, grpc.WithInsecure())
	if err != nil {
		log.Fatalf("Failed to create gRPC connection: %v", err)
	}

	defer conn.Close()

	leaderClient := pb.NewLeaderServiceClient(conn)

	runRequest := &pb.RunRequest{
		NumStages:     int32(input.Stages),
		TasksPerStage: int32(input.TasksPerStage),
		InputFile:     input.InputFile,
		OutputFile:    input.DKVSOutputFile,
		StageOps:      operations,
	}

	resp, err := leaderClient.SubmitRun(context.Background(), runRequest)
	if err != nil {
		log.Fatalf("Failed to submit run: %v", err)
	}

	log.Printf("Response: %+v\n", resp)
}
