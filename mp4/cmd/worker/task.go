package main

import (
	"bufio"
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
	"strings"
	"sync"
	"syscall"

	pb "rainstorm/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type Task struct {
	RunID            string
	StageID          int32
	TaskID           string
	Cmd              *exec.Cmd
	Stdin            io.Writer
	Stdout           io.Reader
	NextStageTasks   []*pb.TaskAddress
	NextStageClients []pb.TaskServiceClient
	OutputFile       string
	WriteMu          sync.Mutex
	nextTaskIdx      int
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
	outputFile := os.Getenv("OUTPUT_FILE")

	log.Printf("Starting task %s, run=%s, stage=%d, port=%d, next_tasks=%d, output_file=%q",
		taskID, runID, stageID, port, len(nextStageTasks), outputFile)

	// Start the operator process.
	cmd, inpipe, outpipe, err := startOperator(executable, args)
	if err != nil {
		return fmt.Errorf("starting operator: %w", err)
	}

	nextStageClients := make([]pb.TaskServiceClient, len(nextStageTasks))

	for i, addr := range nextStageTasks {
		conn, err := grpc.NewClient(
			fmt.Sprintf("%s:%d", addr.Ip, addr.Port),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
		if err != nil {
			log.Fatalf("failed to connect to next stage task: %v", err)
		}

		nextStageClients[i] = pb.NewTaskServiceClient(conn)
	}

	// Construct the task.
	task := &Task{
		RunID:            runID,
		StageID:          int32(stageID),
		TaskID:           taskID,
		Cmd:              cmd,
		Stdin:            inpipe,
		Stdout:           outpipe,
		NextStageTasks:   nextStageTasks,
		NextStageClients: nextStageClients,
		OutputFile:       outputFile,
	}

	// Start the task's RPC server on the supplied port.
	if err := StartServerForTask(task, port); err != nil {
		return fmt.Errorf("starting task RPC server: %w", err)
	}
	log.Printf("3. gRPC server started on port %d", port)

	go task.readOperatorOutput()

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

	payload, err := json.Marshal(req.Tuple)
	if err != nil {
		log.Printf("failed to marshal tuple: %v", err)
		return nil, err
	}

	s.task.WriteMu.Lock()
	defer s.task.WriteMu.Unlock()

	_, err = s.task.Stdin.Write(append(payload, '\n'))
	if err != nil {
		log.Printf("failed to write to task stdin: %v", err)
		return nil, err
	}

	return &pb.ConsumeTupleResponse{
		Accepted: true,
	}, nil
}

func (t *Task) readOperatorOutput() {
	reader := bufio.NewReader(t.Stdout)
	for {
		line, err := reader.ReadString('\n')
		trimmed := strings.TrimSpace(line)
		if trimmed != "" {
			var outTuple pb.Tuple
			if unmarshalErr := json.Unmarshal([]byte(trimmed), &outTuple); unmarshalErr != nil {
				log.Printf("Invalid operator output for task %s: %v (line=%q)", t.TaskID, unmarshalErr, trimmed)
			} else if len(t.NextStageClients) == 0 {
				log.Printf("Final stage output for task %s: %+v", t.TaskID, &outTuple)
				if writeErr := t.writeFinalOutput(&outTuple); writeErr != nil {
					log.Printf("Failed to write output for task %s: %v", t.TaskID, writeErr)
				}
			} else if fwdErr := t.forwardTuple(&outTuple); fwdErr != nil {
				log.Printf("Failed to forward tuple from task %s: %v", t.TaskID, fwdErr)
			}
		}

		if err != nil {
			if err == io.EOF {
				log.Printf("Operator output closed for task %s", t.TaskID)
				return
			}
			log.Printf("Error reading operator output for task %s: %v", t.TaskID, err)
			return
		}
	}
}

// forwardTuple routes an output tuple round-robin to the next stage's tasks via ConsumeTuple.
func (t *Task) forwardTuple(tuple *pb.Tuple) error {
	if len(t.NextStageClients) == 0 {
		return nil
	}

	idx := t.nextTaskIdx
	t.nextTaskIdx = (t.nextTaskIdx + 1) % len(t.NextStageClients)
	if idx >= len(t.NextStageTasks) {
		return fmt.Errorf("next stage task index %d out of range (%d)", idx, len(t.NextStageTasks))
	}

	_, err := t.NextStageClients[idx].ConsumeTuple(context.Background(), &pb.ConsumeTupleRequest{
		RunId:   t.RunID,
		StageId: t.StageID + 1,
		TaskId:  t.NextStageTasks[idx].TaskId,
		Tuple:   tuple,
	})
	return err
}

func (t *Task) writeFinalOutput(tuple *pb.Tuple) error {
	if t.OutputFile == "" {
		return nil
	}

	f, err := os.OpenFile(t.OutputFile, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return err
	}
	defer f.Close()

	_, err = fmt.Fprintln(f, tuple.Value)
	return err
}
