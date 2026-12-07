package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"rainstorm/internal/helper"
	"rainstorm/internal/store"
	pb "rainstorm/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	if len(os.Args) != 4 {
		fmt.Fprintln(os.Stderr, "Usage: dump_log <VM-id> <PID> <filename>")
		os.Exit(1)
	}

	vmID := os.Args[1]
	pid, err := strconv.Atoi(os.Args[2])
	if err != nil || pid <= 0 {
		fmt.Fprintf(os.Stderr, "Invalid PID %q\n", os.Args[2])
		os.Exit(1)
	}
	outPath := os.Args[3]

	host, _, err := helper.ResolveWorkerHost(vmID)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error resolving VM %q: %v\n", vmID, err)
		os.Exit(1)
	}
	leaderAddr, err := helper.GetLeaderAddr()
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error resolving leader address: %v\n", err)
		os.Exit(1)
	}

	conn, err := grpc.NewClient(leaderAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error connecting to leader %s: %v\n", leaderAddr, err)
		os.Exit(1)
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	resp, err := pb.NewLeaderServiceClient(conn).ListTasks(ctx, &pb.ListTasksRequest{IncludeHistory: true})
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error querying leader tasks: %v\n", err)
		os.Exit(1)
	}

	var matched *pb.TaskDetail
	for _, t := range resp.Tasks {
		if t.Vm == host && t.Pid == int32(pid) {
			matched = t
			break
		}
	}
	if matched == nil {
		fmt.Fprintf(os.Stderr, "No task found for VM=%s PID=%d\n", host, pid)
		os.Exit(1)
	}

	dkvsAddr, err := helper.GetDKVSAddr()
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error resolving DKVS address: %v\n", err)
		os.Exit(1)
	}
	if dkvsAddr == "" {
		dkvsAddr = store.DefaultDKVSAddr
	}

	prefix := fmt.Sprintf("task_log_%s_%d", matched.TaskId, matched.StageId)
	chunks, err := store.LoadDKVSChunks(ctx, store.NewDKVSStore(dkvsAddr), prefix)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error loading DKVS log %q: %v\n", prefix, err)
		os.Exit(1)
	}

	if dir := filepath.Dir(outPath); dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0755); err != nil {
			fmt.Fprintf(os.Stderr, "Error creating output directory: %v\n", err)
			os.Exit(1)
		}
	}
	outFile, err := os.OpenFile(outPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error opening %s: %v\n", outPath, err)
		os.Exit(1)
	}
	defer outFile.Close()

	var totalBytes int
	for _, chunk := range chunks {
		n, err := outFile.Write(chunk)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error writing %s: %v\n", outPath, err)
			os.Exit(1)
		}
		totalBytes += n
	}

	fmt.Printf("Dumped DKVS log for task %s (VM=%s PID=%d, %d chunks, %d bytes) to %s.\n",
		matched.TaskId, matched.Vm, pid, len(chunks), totalBytes, outPath)
}
