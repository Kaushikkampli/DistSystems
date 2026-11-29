package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"sync"
	"syscall"

	pb "rainstorm/proto"

	"google.golang.org/grpc"
)

type Task struct {
	RunID          string
	StageID        int32
	TaskID         string
	Cmd            *exec.Cmd
	Stdin          io.Writer
	Stdout         io.Reader
	NextStageTasks []*pb.TaskAddress
	WriteMu        sync.Mutex
}

type TaskService struct {
	task *Task
	pb.UnimplementedTaskServiceServer
}

func runTaskServer() error {
	if len(os.Args) < 8 {
		return fmt.Errorf("invalid task arguments")
	}

	runID := os.Args[2]
	stageID, err := strconv.Atoi(os.Args[3])
	if err != nil {
		return err
	}

	taskID := os.Args[4]
	port, err := strconv.Atoi(os.Args[5])
	if err != nil {
		return err
	}

	nextTasksJSON := os.Args[6]
	var nextStageTasks []*pb.TaskAddress
	if nextTasksJSON != "" && nextTasksJSON != "null" {
		if err := json.Unmarshal([]byte(nextTasksJSON), &nextStageTasks); err != nil {
			return fmt.Errorf("parsing next stage tasks: %w", err)
		}
	}

	executable := os.Args[7]
	args := os.Args[8:]

	log.Printf("Starting task %s, run=%s, stage=%d, port=%d, next_tasks=%d",
		taskID, runID, stageID, port, len(nextStageTasks))

	// Start the operator process.
	cmd, inpipe, outpipe, err := startOperator(executable, args)
	if err != nil {
		return fmt.Errorf("starting operator: %w", err)
	}

	// Construct the task.
	task := &Task{
		RunID:          runID,
		StageID:        int32(stageID),
		TaskID:         taskID,
		Cmd:            cmd,
		Stdin:          inpipe,
		Stdout:         outpipe,
		NextStageTasks: nextStageTasks,
	}

	// Start the task's RPC server on the supplied port.
	if err := StartServerForTask(task, port); err != nil {
		return fmt.Errorf("starting task RPC server: %w", err)
	}
	log.Printf("3. gRPC server started on port %d", port)

	sigChan := make(chan os.Signal, 1)

	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(sigChan)
	<-sigChan
	log.Printf("Received termination signal, stopping task %s", taskID)

	inpipe.(io.Closer).Close()
	cmd.Process.Signal(syscall.SIGTERM)
	cmd.Wait()
	return nil
}

func StartServerForTask(task *Task, port int) error {
	grpcServer := grpc.NewServer()
	pb.RegisterTaskServiceServer(grpcServer, &TaskService{task: task})

	tcpListener, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	if err != nil {
		return err
	}

	go func() {
		if err := grpcServer.Serve(tcpListener); err != nil {
			log.Printf("failed to serve gRPC: %v", err)
			panic(err)
		}
	}()
	return nil
}

func (s *TaskService) ConsumeTuple(ctx context.Context, req *pb.ConsumeTupleRequest) (*pb.ConsumeTupleResponse, error) {
	log.Printf("Received ConsumeTuple request: %+v\n", req)
	s.task.WriteMu.Lock()
	defer s.task.WriteMu.Unlock()

	_, err := s.task.Stdin.Write([]byte(req.Tuple.Value + "\n"))
	if err != nil {
		log.Printf("failed to write to task stdin: %v", err)
		return nil, err
	}

	return &pb.ConsumeTupleResponse{
		Accepted: true,
	}, nil
}
