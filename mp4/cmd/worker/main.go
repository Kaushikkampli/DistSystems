package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/exec"
	"rainstorm/internal/types"
	pb "rainstorm/proto"
	"sync"
	"uuid"

	"google.golang.org/grpc"
	"gopkg.in/yaml.v3"
)

type Worker struct {
	pb.UnimplementedWorkerServiceServer
	Tasks        map[types.TaskKey]*types.Task
	WorkerConfig WorkerConfig
}

type WorkerConfig struct {
	WorkerPort int `yaml:"worker_port"`
}

func main() {
	fmt.Println("I am the worker!")

	baseConfigFile, err := os.Open("base_config.yaml")
	if err != nil {
		panic(err)
	}
	defer baseConfigFile.Close()

	var config WorkerConfig
	err = yaml.NewDecoder(baseConfigFile).Decode(&config)
	if err != nil {
		panic(err)
	}

	tcpListener, err := net.Listen("tcp", fmt.Sprintf(":%d", config.WorkerPort))
	if err != nil {
		panic(err)
	}

	worker := &Worker{
		Tasks:        make(map[types.TaskKey]*types.Task),
		WorkerConfig: config,
	}
	grpcServer := grpc.NewServer()
	pb.RegisterWorkerServiceServer(grpcServer, worker)

	log.Printf("Worker server listening on port %d", config.WorkerPort)

	if err := grpcServer.Serve(tcpListener); err != nil {
		fmt.Printf("Error serving gRPC: %v\n", err)
		return
	}
}

func (w *Worker) StartTask(ctx context.Context, req *pb.StartTaskRequest) (*pb.StartTaskResponse, error) {
	log.Printf("Received StartTaskRequest: %+v\n", req)
	cmd, inpipe, outpipe, err := startOperator(req.Executable, req.Args)
	if err != nil {
		log.Printf("Error starting operator: %v\n", err)
		return nil, err
	}

	taskKey := types.TaskKey{
		RunID:   req.RunId,
		StageID: req.StageId,
		TaskID:  uuid.New().String(),
	}

	w.Tasks[taskKey] = &types.Task{
		Cmd:     cmd,
		Inpipe:  inpipe,
		Outpipe: outpipe,
		WriteMu: sync.Mutex{},
	}

	port, err := StartServerForTask(&Task{
		TaskID: taskKey.TaskID,
		Cmd:    cmd,
		Stdin:  inpipe,
		Stdout: outpipe,
	})
	if err != nil {
		log.Printf("Error starting gRPC server for task: %v\n", err)
		return nil, err
	}

	log.Printf("Started operator: %+v\n", cmd)
	return &pb.StartTaskResponse{
		Accepted: true,
		Task: &pb.TaskAddress{
			Ip:     "localhost",
			Port:   int32(port),
			TaskId: taskKey.TaskID,
		},
		TaskId: taskKey.TaskID,
	}, nil
}

func startOperator(executable string, args []string) (*exec.Cmd, io.Writer, io.Reader, error) {
	// Implementation for starting the operator

	cmd := exec.Command(executable, args...)

	inpipe, err := cmd.StdinPipe()
	if err != nil {
		fmt.Printf("Error creating stdin pipe: %v\n", err)
		return nil, nil, nil, err
	}

	outpipe, err := cmd.StdoutPipe()
	if err != nil {
		fmt.Printf("Error creating stdout pipe: %v\n", err)
		return nil, nil, nil, err
	}

	cmd.Stderr = os.Stderr

	if err := cmd.Start(); err != nil {
		fmt.Printf("Error starting operator: %v\n", err)
		return nil, nil, nil, err
	}

	return cmd, inpipe, outpipe, nil
}
