package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"os/exec"
	"sync"

	pb "rainstorm/proto"

	"google.golang.org/grpc"
)

type Task struct {
	TaskID  string
	Cmd     *exec.Cmd
	Stdin   io.Writer
	Stdout  io.Reader
	WriteMu sync.Mutex
}

type TaskService struct {
	task *Task
	pb.UnimplementedTaskServiceServer
}

func StartServerForTask(task *Task) (int, error) {
	grpcServer := grpc.NewServer()
	pb.RegisterTaskServiceServer(grpcServer, &TaskService{task: task})

	tcpListener, err := net.Listen("tcp", ":0")
	if err != nil {
		return 0, err
	}

	tcpAddr, ok := tcpListener.Addr().(*net.TCPAddr)
	if !ok {
		log.Printf("failed to get TCP address")
		return 0, fmt.Errorf("failed to get TCP address")
	}

	port := tcpAddr.Port
	log.Printf("Task server listening on port %d", port)

	go func() {
		if err := grpcServer.Serve(tcpListener); err != nil {
			log.Printf("failed to serve gRPC: %v", err)
			panic(err)
		}
	}()
	return port, nil
}

func (s *TaskService) ConsumeTuple(ctx context.Context, req *pb.ConsumeTupleRequest) (*pb.ConsumeTupleResponse, error) {
	log.Printf("Received ConsumeTuple request: %+v\n", req)
	s.task.WriteMu.Lock()
	defer s.task.WriteMu.Unlock()

	_, err := s.task.Stdin.Write([]byte(req.Tuple.Value))
	if err != nil {
		log.Printf("failed to write to task stdin: %v", err)
		return nil, err
	}

	return &pb.ConsumeTupleResponse{
		Accepted: true,
	}, nil
}
