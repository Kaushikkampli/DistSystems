package main

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"rainstorm/internal/helper"
	pb "rainstorm/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"gopkg.in/yaml.v3"
)

type workerConfig struct {
	WorkerPort int `yaml:"worker_port"`
	Nodes      []struct {
		HostName string `yaml:"hostname"`
	} `yaml:"nodes"`
}

func resolveHost(vmID string, cfg workerConfig) string {
	for _, n := range cfg.Nodes {
		if n.HostName == vmID {
			return n.HostName
		}
	}
	for _, n := range cfg.Nodes {
		if strings.Contains(n.HostName, vmID) {
			return n.HostName
		}
	}
	return vmID
}

func main() {
	if len(os.Args) != 3 {
		fmt.Fprintln(os.Stderr, "Usage: kill_task <VM-id> <PID>")
		os.Exit(1)
	}

	vmID := os.Args[1]
	pid, err := strconv.Atoi(os.Args[2])
	if err != nil || pid <= 0 {
		fmt.Fprintf(os.Stderr, "Invalid PID %q\n", os.Args[2])
		os.Exit(1)
	}

	data, err := os.ReadFile(helper.GetConfigPath())
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error reading config: %v\n", err)
		os.Exit(1)
	}
	var cfg workerConfig
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		fmt.Fprintf(os.Stderr, "Error parsing config: %v\n", err)
		os.Exit(1)
	}

	host := resolveHost(vmID, cfg)
	addr := fmt.Sprintf("%s:%d", host, cfg.WorkerPort)
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error connecting to worker %s: %v\n", addr, err)
		os.Exit(1)
	}
	defer conn.Close()

	client := pb.NewWorkerServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := client.KillTask(ctx, &pb.KillTaskRequest{Pid: int32(pid)})
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error killing task PID %d on %s: %v\n", pid, host, err)
		os.Exit(1)
	}

	fmt.Printf("Killed task %s (PID %d) on %s with SIGKILL.\n", resp.TaskId, pid, host)
}
