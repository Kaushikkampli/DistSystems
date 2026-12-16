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
)

func main() {
	var runID string
	if len(os.Args) > 2 {
		fmt.Fprintln(os.Stderr, "Usage: terminate_run [run_id]")
		os.Exit(1)
	}
	if len(os.Args) == 2 {
		runID = os.Args[1]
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

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resp, err := pb.NewLeaderServiceClient(conn).TerminateRun(ctx, &pb.TerminateRunRequest{
		RunId: runID,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error terminating run: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("Terminated %d streaming task(s).\n", resp.StoppedTasks)
}
