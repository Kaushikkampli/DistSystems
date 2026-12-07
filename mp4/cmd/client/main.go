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
	ExactlyOnce    bool
	Autoscale      bool
	InputRate      int
	LowWatermark   int
	HighWatermark  int
}

func printUsageAndExit() {
	fmt.Fprintln(os.Stderr, "Usage: rainstorm <Nstages> <Mtasks_per_stage> <op1_exe> <op1_args> ... <input_src_file> <DKVS_dest_file> [<exactly_once> <autoscale_enabled> [<INPUT_RATE> [<LW> <HW>]]]")
	os.Exit(1)
}

func main() {
	fmt.Println("I am the client!")
	args := os.Args[1:]

	if len(args) < 4 {
		printUsageAndExit()
	}

	stages, err := strconv.Atoi(args[0])
	if err != nil || stages <= 0 {
		fmt.Println("Error parsing stages:", err)
		os.Exit(1)
	}
	tasks_per_stage, err := strconv.Atoi(args[1])
	if err != nil || tasks_per_stage <= 0 {
		fmt.Println("Error parsing tasks per stage:", err)
		os.Exit(1)
	}

	minArgs := 2 + 2*stages + 2
	if len(args) < minArgs {
		printUsageAndExit()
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

	exactlyOnce := true
	autoscale := false
	inputRate := 0
	lowWatermark := 0
	highWatermark := 0

	remaining := args[ind:]
	if len(remaining) > 0 {
		if len(remaining) < 2 {
			printUsageAndExit()
		}
		exactlyOnce, err = strconv.ParseBool(remaining[0])
		if err != nil {
			fmt.Fprintf(os.Stderr, "Invalid exactly_once %q: %v\n", remaining[0], err)
			os.Exit(1)
		}
		autoscale, err = strconv.ParseBool(remaining[1])
		if err != nil {
			fmt.Fprintf(os.Stderr, "Invalid autoscale_enabled %q: %v\n", remaining[1], err)
			os.Exit(1)
		}
		if len(remaining) >= 3 {
			inputRate, err = strconv.Atoi(remaining[2])
			if err != nil || inputRate < 0 {
				fmt.Fprintf(os.Stderr, "Invalid INPUT_RATE %q\n", remaining[2])
				os.Exit(1)
			}
		}
		if len(remaining) == 4 || len(remaining) > 5 {
			printUsageAndExit()
		}
		if len(remaining) == 5 {
			lowWatermark, err = strconv.Atoi(remaining[3])
			if err != nil || lowWatermark < 0 {
				fmt.Fprintf(os.Stderr, "Invalid LW %q\n", remaining[3])
				os.Exit(1)
			}
			highWatermark, err = strconv.Atoi(remaining[4])
			if err != nil || highWatermark < 0 {
				fmt.Fprintf(os.Stderr, "Invalid HW %q\n", remaining[4])
				os.Exit(1)
			}
		} else if autoscale {
			fmt.Fprintln(os.Stderr, "INPUT_RATE, LW, and HW are required when autoscale_enabled is true")
			os.Exit(1)
		}
	}

	input := inputCommand{
		Stages:         stages,
		TasksPerStage:  tasks_per_stage,
		StageOps:       stage_ops,
		StageArgs:      stage_args,
		InputFile:      input_file,
		DKVSOutputFile: dkvs_dest_file,
		ExactlyOnce:    exactlyOnce,
		Autoscale:      autoscale,
		InputRate:      inputRate,
		LowWatermark:   lowWatermark,
		HighWatermark:  highWatermark,
	}

	operations := make([]*pb.StageOperation, len(stage_ops))
	for i := 0; i < stages; i++ {
		var opArgs []string
		if stage_args[i] != "" {
			opArgs = []string{stage_args[i]}
		}
		operations[i] = &pb.StageOperation{
			Operation: stage_ops[i],
			Args:      opArgs,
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
		ExactlyOnce:   input.ExactlyOnce,
		Autoscaling:   input.Autoscale,
		StageOps:      operations,
		InputRate:     int32(input.InputRate),
		LowWatermark:  int32(input.LowWatermark),
		HighWatermark: int32(input.HighWatermark),
	}

	resp, err := leaderClient.SubmitRun(context.Background(), runRequest)
	if err != nil {
		log.Fatalf("Failed to submit run: %v", err)
	}

	log.Printf("Response: %+v\n", resp)
}
