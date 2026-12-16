package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"rainstorm/internal/helper"
	pb "rainstorm/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"gopkg.in/yaml.v3"
)

type leaderCfg struct {
	LeaderHost string `yaml:"leader_host"`
	LeaderPort int    `yaml:"leader_port"`
}

func main() {
	data, err := os.ReadFile(helper.GetConfigPath())
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error reading config: %v\n", err)
		os.Exit(1)
	}
	var cfg leaderCfg
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		fmt.Fprintf(os.Stderr, "Error parsing config: %v\n", err)
		os.Exit(1)
	}
	if cfg.LeaderHost == "" {
		cfg.LeaderHost = "localhost"
	}

	addr := fmt.Sprintf("%s:%d", cfg.LeaderHost, cfg.LeaderPort)
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error connecting to leader %s: %v\n", addr, err)
		os.Exit(1)
	}
	defer conn.Close()

	client := pb.NewLeaderServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := client.ListTasks(ctx, &pb.ListTasksRequest{})
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error listing tasks: %v\n", err)
		os.Exit(1)
	}

	if len(resp.Tasks) == 0 {
		fmt.Println("No active streaming tasks.")
		return
	}

	for _, t := range resp.Tasks {
		fmt.Printf("VM=%s PID=%d op_exe=%s log_file=%s (run=%s stage=%d task=%s)\n",
			t.Vm, t.Pid, t.OpExe, t.LogFile, t.RunId, t.StageId, t.TaskId)
	}
	fmt.Printf("Listed %d active task(s).\n", len(resp.Tasks))
}
