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
	"time"

	"rainstorm/internal/helper"
	"rainstorm/internal/store"
	"rainstorm/internal/types"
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
	EventLogger      *store.EventLogger
	PendingMu        sync.Mutex
	PendingInputs    map[string]types.Tuple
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

	taskLogger, err := store.NewEventLogger(fmt.Sprintf("task_logs/task_%s_%d.log", taskID, stageID))
	if err != nil {
		return err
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
		EventLogger:      taskLogger,
		PendingInputs:    make(map[string]types.Tuple),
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
	pb.RegisterTaskServiceServer(grpcServer, &TaskService{
		task: task,
	})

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
	if req == nil || req.Tuple == nil {
		return nil, fmt.Errorf("consume tuple request is missing its tuple")
	}
	if req.Tuple.MsgID == "" {
		return nil, fmt.Errorf("consume tuple request is missing its message ID")
	}
	if s.task.EventLogger == nil {
		return nil, fmt.Errorf("event logger is unavailable for task %s", s.task.TaskID)
	}

	payload, err := json.Marshal(req.Tuple)
	if err != nil {
		log.Printf("failed to marshal tuple: %v", err)
		return nil, err
	}

	input := types.Tuple{
		MsgID: req.Tuple.MsgID,
		Key:   req.Tuple.Key,
		Value: req.Tuple.Value,
	}

	s.task.PendingMu.Lock()
	if _, exists := s.task.PendingInputs[input.MsgID]; exists {
		s.task.PendingMu.Unlock()
		return &pb.ConsumeTupleResponse{Accepted: true}, nil
	}
	if err := s.task.EventLogger.LogEvent(types.LogEntry{
		MsgID:     input.MsgID,
		EventType: types.EventTypeReceived,
		Tuple:     &input,
		Timestamp: time.Now().Unix(),
	}); err != nil {
		s.task.PendingMu.Unlock()
		return nil, fmt.Errorf("logging received tuple %s: %w", input.MsgID, err)
	}
	s.task.PendingInputs[input.MsgID] = input
	s.task.PendingMu.Unlock()

	s.task.WriteMu.Lock()
	defer s.task.WriteMu.Unlock()

	_, err = s.task.Stdin.Write(append(payload, '\n'))
	if err != nil {
		s.task.PendingMu.Lock()
		delete(s.task.PendingInputs, input.MsgID)
		s.task.PendingMu.Unlock()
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
			t.handleOperatorOutput(trimmed)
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

func (t *Task) handleOperatorOutput(line string) {
	var result types.OperatorResult
	if err := json.Unmarshal([]byte(line), &result); err != nil {
		log.Printf("Invalid operator output for task %s: %v (line=%q)", t.TaskID, err, line)
		return
	}
	if result.InputMsgID == "" {
		log.Printf("Operator output for task %s has no input_msg_id (line=%q)", t.TaskID, line)
		return
	}
	if err := t.processOperatorResult(result); err != nil {
		log.Printf("Failed to process operator result for task %s: %v", t.TaskID, err)
	}
}

func (t *Task) processOperatorResult(result types.OperatorResult) error {
	t.PendingMu.Lock()
	input, ok := t.PendingInputs[result.InputMsgID]
	t.PendingMu.Unlock()
	if !ok {
		return fmt.Errorf("operator completed unknown input %s", result.InputMsgID)
	}

	outputs := make([]types.Tuple, len(result.Outputs))
	for i, output := range result.Outputs {
		outputs[i] = types.Tuple{
			MsgID: output.MsgID,
			Key:   output.Key,
			Value: output.Value,
		}
	}
	if err := t.EventLogger.LogEvent(types.LogEntry{
		MsgID:     result.InputMsgID,
		EventType: types.EventTypeProcessed,
		Input:     &input,
		Outputs:   outputs,
		Timestamp: time.Now().Unix(),
	}); err != nil {
		return fmt.Errorf("logging processed input %s: %w", result.InputMsgID, err)
	}

	t.PendingMu.Lock()
	delete(t.PendingInputs, result.InputMsgID)
	t.PendingMu.Unlock()

	for _, output := range result.Outputs {
		t.emitOutput(&pb.Tuple{
			MsgID: output.MsgID,
			Key:   output.Key,
			Value: output.Value,
		})
	}
	return nil
}

func (t *Task) emitOutput(tuple *pb.Tuple) {
	if len(t.NextStageClients) == 0 {
		log.Printf("Final stage output for task %s: %+v", t.TaskID, tuple)
		if err := t.writeFinalOutput(tuple); err != nil {
			log.Printf("Failed to write output for task %s: %v", t.TaskID, err)
		}
		return
	}
	if err := t.forwardTuple(tuple); err != nil {
		log.Printf("Failed to forward tuple from task %s: %v", t.TaskID, err)
	}
}

// forwardTuple routes an output tuple to the next stage's tasks via hash partitioning on tuple.Key.
func (t *Task) forwardTuple(tuple *pb.Tuple) error {
	if len(t.NextStageClients) == 0 {
		return nil
	}

	idx := helper.PartitionIndex(tuple.Key, len(t.NextStageClients))
	if idx >= len(t.NextStageTasks) {
		return fmt.Errorf("next stage task index %d out of range (%d)", idx, len(t.NextStageTasks))
	}

	_, err := t.NextStageClients[idx].ConsumeTuple(context.Background(), &pb.ConsumeTupleRequest{
		RunId:   t.RunID,
		StageId: t.StageID + 1,
		TaskId:  t.NextStageTasks[idx].TaskId,
		Tuple:   tuple,
	})

	t.EventLogger.LogEvent(types.LogEntry{
		MsgID:     tuple.MsgID,
		EventType: types.EventTypeSent,
		Tuple: &types.Tuple{
			MsgID: tuple.MsgID,
			Key:   tuple.Key,
			Value: tuple.Value,
		},
		Timestamp: time.Now().Unix(),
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
