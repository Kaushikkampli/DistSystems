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
	"rainstorm/internal/helper"
	"rainstorm/internal/types"
	pb "rainstorm/proto"
	"sync"
	"syscall"
	"time"
	"uuid"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"gopkg.in/yaml.v3"
)

type Worker struct {
	pb.UnimplementedWorkerServiceServer
	Tasks        map[types.TaskKey]*types.Task
	TasksMu      sync.Mutex
	WorkerConfig WorkerConfig
	Host         string
}

type WorkerConfig struct {
	WorkerPort int `yaml:"worker_port"`
	Nodes      []struct {
		HostName string `yaml:"hostname"`
	} `yaml:"nodes"`
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "task" {
		err := runTaskServer()
		if err != nil {
			log.Fatalf("Error running task server: %v", err)
		}
		return
	}
	runWorkerServer()
}

func runWorkerServer() {
	fmt.Println("I am the worker!")

	baseConfigFile, err := os.Open(helper.GetConfigPath())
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
		Host:         getWorkerHost(config),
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

	taskID := req.GetTaskId()
	if taskID == "" {
		taskID = uuid.New().String()
	}

	taskKey := types.TaskKey{
		RunID:   req.RunId,
		StageID: req.StageId,
		TaskID:  taskID,
	}

	w.TasksMu.Lock()
	_, exists := w.Tasks[taskKey]
	w.TasksMu.Unlock()
	if exists {
		return nil, fmt.Errorf("task %s already running for run %s stage %d", taskID, req.RunId, req.StageId)
	}

	listener, err := net.Listen("tcp", ":0")
	if err != nil {
		return nil, err
	}

	port := listener.Addr().(*net.TCPAddr).Port
	listener.Close()

	nextTasksJSON, err := json.Marshal(req.NextStageTasks)
	if err != nil {
		return nil, fmt.Errorf("marshaling next stage tasks: %w", err)
	}

	args := make([]string, 0, len(req.Args)+7)
	args = append(args, "task")
	args = append(args, req.RunId)
	args = append(args, fmt.Sprintf("%d", req.StageId))
	args = append(args, taskID)
	args = append(args, fmt.Sprintf("%d", port))
	args = append(args, string(nextTasksJSON))
	args = append(args, req.Executable)
	args = append(args, req.Args...)

	auditFile := fmt.Sprintf("audit_logs/task_%s_s%d_%d.log", taskID, req.StageId, time.Now().UnixNano())
	cmd := exec.Command(os.Args[0], args...)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	env := append(os.Environ(),
		"AUDIT_FILE="+auditFile,
		fmt.Sprintf("EXACTLY_ONCE=%t", req.GetExactlyOnce()),
	)
	if req.OutputFile != "" {
		env = append(env, "OUTPUT_FILE="+req.OutputFile)
	}
	if req.GetKeyByCsvCol() {
		env = append(env, fmt.Sprintf("PARTITION_COL=%d", req.GetPartitionCol()))
	}
	cmd.Env = env
	if err := cmd.Start(); err != nil {
		log.Printf("Error starting operator: %v\n", err)
		return nil, err
	}

	w.TasksMu.Lock()
	w.Tasks[taskKey] = &types.Task{
		Cmd:       cmd,
		Port:      port,
		AuditFile: auditFile,
	}
	w.TasksMu.Unlock()

	go func() {
		_ = cmd.Wait()
		w.TasksMu.Lock()
		delete(w.Tasks, taskKey)
		w.TasksMu.Unlock()
	}()

	log.Printf("Started operator: %+v\n", cmd)

	return &pb.StartTaskResponse{
		Accepted: true,
		Task: &pb.TaskAddress{
			Ip:     w.Host,
			Port:   int32(port),
			TaskId: taskKey.TaskID,
		},
		TaskId:    taskKey.TaskID,
		Pid:       int32(cmd.Process.Pid),
		AuditFile: auditFile,
	}, nil
}

func getWorkerHost(config WorkerConfig) string {
	if host := os.Getenv("WORKER_HOST"); host != "" {
		return host
	}
	if len(config.Nodes) == 1 && config.Nodes[0].HostName == "localhost" {
		return "localhost"
	}
	if host, err := os.Hostname(); err == nil && host != "" {
		return host
	}
	return "localhost"
}

func (w *Worker) StopTask(ctx context.Context, req *pb.StopTaskRequest) (*pb.StopTaskResponse, error) {
	log.Printf("Received StopTaskRequest: %+v\n", req)

	taskKey := types.TaskKey{
		RunID:   req.RunId,
		StageID: req.StageId,
		TaskID:  req.TaskId,
	}

	w.TasksMu.Lock()
	task, exists := w.Tasks[taskKey]
	w.TasksMu.Unlock()
	if !exists {
		log.Printf("Task not found: %+v\n", taskKey)
		return &pb.StopTaskResponse{Accepted: false}, nil
	}

	if err := task.Cmd.Process.Signal(syscall.SIGTERM); err != nil {
		log.Printf("Error stopping task: %v\n", err)
		return &pb.StopTaskResponse{Accepted: false}, err
	}

	w.TasksMu.Lock()
	delete(w.Tasks, taskKey)
	w.TasksMu.Unlock()

	log.Printf("Stopped task: %+v\n", taskKey)
	return &pb.StopTaskResponse{Accepted: true}, nil
}

func (w *Worker) KillTask(ctx context.Context, req *pb.KillTaskRequest) (*pb.KillTaskResponse, error) {
	log.Printf("Received KillTaskRequest: %+v\n", req)
	if req.Pid <= 0 {
		return nil, fmt.Errorf("pid must be positive")
	}

	w.TasksMu.Lock()
	var target *types.Task
	var targetID string
	for key, task := range w.Tasks {
		if task != nil && task.Cmd != nil && task.Cmd.Process != nil && int32(task.Cmd.Process.Pid) == req.Pid {
			target = task
			targetID = key.TaskID
			break
		}
	}
	w.TasksMu.Unlock()

	if target == nil {
		return nil, fmt.Errorf("no active task with PID %d on worker %s", req.Pid, w.Host)
	}
	if err := target.Cmd.Process.Signal(syscall.SIGKILL); err != nil {
		return nil, fmt.Errorf("sending SIGKILL to PID %d: %w", req.Pid, err)
	}

	log.Printf("Sent SIGKILL to task %s (PID %d)", targetID, req.Pid)
	return &pb.KillTaskResponse{Accepted: true, TaskId: targetID}, nil
}

func (w *Worker) GetTasks(ctx context.Context, req *pb.GetTasksRequest) (*pb.GetTasksResponse, error) {
	type taskSnapshot struct {
		key       types.TaskKey
		pid       int32
		port      int
		auditFile string
	}

	w.TasksMu.Lock()
	snaps := make([]taskSnapshot, 0, len(w.Tasks))
	for key, task := range w.Tasks {
		var pid int32
		var port int
		var auditFile string
		if task != nil {
			port = task.Port
			auditFile = task.AuditFile
			if task.Cmd != nil && task.Cmd.Process != nil {
				pid = int32(task.Cmd.Process.Pid)
			}
		}
		snaps = append(snaps, taskSnapshot{
			key:       key,
			pid:       pid,
			port:      port,
			auditFile: auditFile,
		})
	}
	w.TasksMu.Unlock()

	tasks := make([]*pb.WorkerTaskInfo, 0, len(snaps))
	for _, snap := range snaps {
		var inputCount, rejectedDups uint64
		if snap.port > 0 {
			conn, err := grpc.NewClient(
				fmt.Sprintf("localhost:%d", snap.port),
				grpc.WithTransportCredentials(insecure.NewCredentials()),
			)
			if err == nil {
				statsCtx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
				stats, err := pb.NewTaskServiceClient(conn).GetStats(statsCtx, &pb.GetStatsRequest{})
				cancel()
				_ = conn.Close()
				if err == nil && stats != nil {
					inputCount = stats.InputCount
					rejectedDups = stats.RejectedDups
				}
			}
		}
		tasks = append(tasks, &pb.WorkerTaskInfo{
			RunId:        snap.key.RunID,
			StageId:      snap.key.StageID,
			TaskId:       snap.key.TaskID,
			Pid:          snap.pid,
			AuditFile:    snap.auditFile,
			InputCount:   inputCount,
			RejectedDups: rejectedDups,
		})
	}
	return &pb.GetTasksResponse{Tasks: tasks}, nil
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
