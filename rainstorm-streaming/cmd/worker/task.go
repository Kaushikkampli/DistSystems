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
	"sync/atomic"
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
	NextStageConns   []*grpc.ClientConn
	NextMu           sync.RWMutex
	OutputFile         string
	KeyByCSVCol        bool
	PartitionCol       int
	DisableExactlyOnce bool
	WriteMu            sync.Mutex
	EventLogger        *store.EventLogger
	AuditLogger        *store.AuditLogger
	OutputSyncer       *store.DKVSLogSyncer
	PendingMu        sync.Mutex
	PendingInputs    map[string]types.Tuple
	ProcessedIDs     map[string]struct{}
	UnackedMu          sync.Mutex
	UnackedOutputs     map[string]*pb.Tuple
	InputCount         atomic.Uint64
	RejectedDups       atomic.Uint64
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
	disableExactlyOnce := os.Getenv("EXACTLY_ONCE") == "false"
	keyByCSVCol := false
	partitionCol := 0
	if colStr := os.Getenv("PARTITION_COL"); colStr != "" {
		if col, err := strconv.Atoi(colStr); err == nil && col >= 0 {
			keyByCSVCol = true
			partitionCol = col
		}
	}
	auditFile := os.Getenv("AUDIT_FILE")
	if auditFile == "" {
		auditFile = fmt.Sprintf("audit_logs/task_%s_s%d_%d.log", taskID, stageID, time.Now().UnixNano())
	}
	auditLogger, err := store.NewAuditLogger(auditFile)
	if err != nil {
		return fmt.Errorf("creating audit logger %s: %w", auditFile, err)
	}
	defer auditLogger.Close()

	log.Printf("Starting task %s, run=%s, stage=%d, port=%d, next_tasks=%d, output_file=%q",
		taskID, runID, stageID, port, len(nextStageTasks), outputFile)

	// Start the operator process.
	cmd, inpipe, outpipe, err := startOperator(executable, args)
	if err != nil {
		return fmt.Errorf("starting operator: %w", err)
	}

	nextStageClients, nextStageConns, err := dialTaskClients(nextStageTasks)
	if err != nil {
		log.Fatalf("failed to connect to next stage task: %v", err)
	}

	taskLogger, err := store.NewEventLogger(fmt.Sprintf("task_logs/task_%s_%d.log", taskID, stageID))
	if err != nil {
		return err
	}
	defer taskLogger.Close()
	dkvsAddr, err := helper.GetDKVSAddr()
	if err != nil {
		return fmt.Errorf("resolving DKVS address: %w", err)
	}
	var outputSyncer *store.DKVSLogSyncer
	if dkvsAddr != "" {
		dkvsStore := store.NewDKVSStore(dkvsAddr)
		batchSize, flushInterval := helper.GetDKVSBatchConfig()
		if !disableExactlyOnce {
			taskLogger.EnableDKVS(
				dkvsStore,
				fmt.Sprintf("task_log_%s_%d", taskID, stageID),
				batchSize,
				flushInterval,
			)
		}
		if outputFile != "" {
			outputSyncer = store.NewDKVSLogSyncer(
				dkvsStore,
				fmt.Sprintf("%s_task_%s", outputFile, taskID),
				batchSize,
				flushInterval,
			)
			if _, err := outputSyncer.LoadChunks(context.Background()); err != nil {
				return fmt.Errorf("loading existing output chunks: %w", err)
			}
			defer outputSyncer.Close()
		}
	}

	// Construct the task.
	task := &Task{
		RunID:              runID,
		StageID:            int32(stageID),
		TaskID:             taskID,
		Cmd:                cmd,
		Stdin:              inpipe,
		Stdout:             outpipe,
		NextStageTasks:     nextStageTasks,
		NextStageClients:   nextStageClients,
		NextStageConns:     nextStageConns,
		OutputFile:         outputFile,
		KeyByCSVCol:        keyByCSVCol,
		PartitionCol:       partitionCol,
		DisableExactlyOnce: disableExactlyOnce,
		EventLogger:        taskLogger,
		AuditLogger:        auditLogger,
		OutputSyncer:       outputSyncer,
		PendingInputs:      make(map[string]types.Tuple),
		ProcessedIDs:       make(map[string]struct{}),
		UnackedOutputs:     make(map[string]*pb.Tuple),
	}

	go task.readOperatorOutput()

	retryStop := make(chan struct{})
	defer close(retryStop)
	go task.retryUnackedLoop(retryStop)

	restarted := false
	if !disableExactlyOnce {
		var err error
		restarted, err = task.replayLog()
		if err != nil {
			return fmt.Errorf("replaying task log: %w", err)
		}
	}
	if restarted {
		auditLogger.Log("TASK_RESTART", fmt.Sprintf("run=%s stage=%d task=%s pid=%d op=%s", runID, stageID, taskID, os.Getpid(), executable))
	} else {
		auditLogger.Log("TASK_START", fmt.Sprintf("run=%s stage=%d task=%s pid=%d op=%s", runID, stageID, taskID, os.Getpid(), executable))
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

	input := types.Tuple{
		MsgID: req.Tuple.MsgID,
		Key:   req.Tuple.Key,
		Value: req.Tuple.Value,
	}

	s.task.PendingMu.Lock()
	if !s.task.DisableExactlyOnce {
		_, isPending := s.task.PendingInputs[input.MsgID]
		_, isProcessed := s.task.ProcessedIDs[input.MsgID]
		if isPending || isProcessed {
			s.task.PendingMu.Unlock()
			s.task.RejectedDups.Add(1)
			s.task.AuditLogger.Log("DUPLICATE_REJECTED", fmt.Sprintf("msg_id=%s key=%q", input.MsgID, input.Key))
			return &pb.ConsumeTupleResponse{Accepted: true}, nil
		}
	}
	if err := s.task.logStateEvent(types.LogEntry{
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
	s.task.InputCount.Add(1)

	if err := s.task.writeToStdin(input); err != nil {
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

func (t *Task) writeToStdin(input types.Tuple) error {
	payload, err := json.Marshal(types.OperatorTuple{
		MsgID: input.MsgID,
		Key:   input.Key,
		Value: input.Value,
	})
	if err != nil {
		return err
	}
	t.WriteMu.Lock()
	defer t.WriteMu.Unlock()
	_, err = t.Stdin.Write(append(payload, '\n'))
	return err
}

func (t *Task) logStateEvent(entry types.LogEntry) error {
	if t.DisableExactlyOnce || t.EventLogger == nil {
		return nil
	}
	return t.EventLogger.LogEvent(entry)
}

func (t *Task) replayLog() (bool, error) {
	entries, err := t.EventLogger.ReadEvents()
	if err != nil {
		return false, err
	}
	if len(entries) == 0 {
		return false, nil
	}

	pending := make(map[string]types.Tuple)
	processed := make(map[string]struct{})
	unacked := make(map[string]types.Tuple)
	acked := make(map[string]struct{})

	for _, entry := range entries {
		switch entry.EventType {
		case types.EventTypeReceived:
			if entry.Tuple != nil {
				if _, done := processed[entry.MsgID]; !done {
					pending[entry.MsgID] = *entry.Tuple
				}
			}
		case types.EventTypeProcessed:
			processed[entry.MsgID] = struct{}{}
			delete(pending, entry.MsgID)
			for _, out := range entry.Outputs {
				if _, done := acked[out.MsgID]; out.MsgID != "" && !done {
					unacked[out.MsgID] = out
				}
			}
		case types.EventTypeSent:
			if entry.Tuple != nil {
				if _, done := acked[entry.MsgID]; !done {
					unacked[entry.MsgID] = *entry.Tuple
				}
			}
		case types.EventTypeAcked:
			acked[entry.MsgID] = struct{}{}
			delete(unacked, entry.MsgID)
		}
	}

	t.PendingMu.Lock()
	t.ProcessedIDs = processed
	t.PendingInputs = pending
	t.PendingMu.Unlock()

	for _, out := range unacked {
		t.emitOutput(&pb.Tuple{
			MsgID: out.MsgID,
			Key:   out.Key,
			Value: out.Value,
		})
	}
	for msgID, in := range pending {
		if err := t.writeToStdin(in); err != nil {
			t.PendingMu.Lock()
			delete(t.PendingInputs, msgID)
			t.PendingMu.Unlock()
			return true, fmt.Errorf("replaying pending input %s: %w", msgID, err)
		}
	}

	log.Printf("Replayed %d log entries for task %s (processed=%d, pending=%d, unacked=%d)",
		len(entries), t.TaskID, len(processed), len(pending), len(unacked))
	return true, nil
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
	if err := t.logStateEvent(types.LogEntry{
		MsgID:     result.InputMsgID,
		EventType: types.EventTypeProcessed,
		Input:     &input,
		Outputs:   outputs,
		Timestamp: time.Now().Unix(),
	}); err != nil {
		return fmt.Errorf("logging processed input %s: %w", result.InputMsgID, err)
	}

	t.PendingMu.Lock()
	if t.ProcessedIDs == nil {
		t.ProcessedIDs = make(map[string]struct{})
	}
	t.ProcessedIDs[result.InputMsgID] = struct{}{}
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

func dialTaskClients(tasks []*pb.TaskAddress) ([]pb.TaskServiceClient, []*grpc.ClientConn, error) {
	clients := make([]pb.TaskServiceClient, len(tasks))
	conns := make([]*grpc.ClientConn, len(tasks))
	for i, addr := range tasks {
		conn, err := grpc.NewClient(
			fmt.Sprintf("%s:%d", addr.Ip, addr.Port),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
		if err != nil {
			for j := 0; j < i; j++ {
				_ = conns[j].Close()
			}
			return nil, nil, fmt.Errorf("dialing task %s (%s:%d): %w", addr.TaskId, addr.Ip, addr.Port, err)
		}
		conns[i] = conn
		clients[i] = pb.NewTaskServiceClient(conn)
	}
	return clients, conns, nil
}

func (s *TaskService) GetStats(ctx context.Context, req *pb.GetStatsRequest) (*pb.GetStatsResponse, error) {
	return &pb.GetStatsResponse{
		InputCount:   s.task.InputCount.Load(),
		RejectedDups: s.task.RejectedDups.Load(),
	}, nil
}

func (s *TaskService) UpdateNextStageTasks(ctx context.Context, req *pb.UpdateNextStageTasksRequest) (*pb.UpdateNextStageTasksResponse, error) {
	if req == nil {
		return nil, fmt.Errorf("missing request")
	}
	clients, conns, err := dialTaskClients(req.NextStageTasks)
	if err != nil {
		return nil, err
	}

	s.task.NextMu.Lock()
	oldConns := s.task.NextStageConns
	s.task.NextStageTasks = req.NextStageTasks
	s.task.NextStageClients = clients
	s.task.NextStageConns = conns
	s.task.NextMu.Unlock()

	for _, c := range oldConns {
		if c != nil {
			_ = c.Close()
		}
	}
	log.Printf("Updated next stage tasks for task %s (%d targets)", s.task.TaskID, len(clients))
	return &pb.UpdateNextStageTasksResponse{Accepted: true}, nil
}

func (t *Task) emitOutput(tuple *pb.Tuple) {
	t.AuditLogger.Log("TUPLE_OUTPUT", fmt.Sprintf("msg_id=%s key=%q value=%q", tuple.MsgID, tuple.Key, tuple.Value))
	t.NextMu.RLock()
	hasNext := len(t.NextStageClients) > 0
	t.NextMu.RUnlock()
	if !hasNext {
		log.Printf("Final stage output for task %s: %+v", t.TaskID, tuple)
		if err := t.writeFinalOutput(tuple); err != nil {
			log.Printf("Failed to write output for task %s: %v", t.TaskID, err)
			return
		}
		if err := t.logStateEvent(types.LogEntry{
			MsgID:     tuple.MsgID,
			EventType: types.EventTypeAcked,
			Timestamp: time.Now().Unix(),
		}); err != nil {
			log.Printf("Failed to log final ack for task %s: %v", t.TaskID, err)
		}
		return
	}
	if err := t.forwardTuple(tuple); err != nil {
		log.Printf("Failed to forward tuple from task %s: %v", t.TaskID, err)
	}
}

// forwardTuple routes an output tuple to the next stage's tasks via hash partitioning on tuple.Key.
func (t *Task) forwardTuple(tuple *pb.Tuple) error {
	t.UnackedMu.Lock()
	if t.UnackedOutputs == nil {
		t.UnackedOutputs = make(map[string]*pb.Tuple)
	}
	_, alreadyTracked := t.UnackedOutputs[tuple.MsgID]
	if !alreadyTracked {
		if err := t.logStateEvent(types.LogEntry{
			MsgID:     tuple.MsgID,
			EventType: types.EventTypeSent,
			Tuple: &types.Tuple{
				MsgID: tuple.MsgID,
				Key:   tuple.Key,
				Value: tuple.Value,
			},
			Timestamp: time.Now().Unix(),
		}); err != nil {
			t.UnackedMu.Unlock()
			return fmt.Errorf("logging sent tuple %s: %w", tuple.MsgID, err)
		}
		t.UnackedOutputs[tuple.MsgID] = tuple
	}
	t.UnackedMu.Unlock()

	if err := t.sendOnce(tuple); err != nil {
		return err
	}

	t.UnackedMu.Lock()
	delete(t.UnackedOutputs, tuple.MsgID)
	t.UnackedMu.Unlock()

	return t.logStateEvent(types.LogEntry{
		MsgID:     tuple.MsgID,
		EventType: types.EventTypeAcked,
		Timestamp: time.Now().Unix(),
	})
}

func (t *Task) sendOnce(tuple *pb.Tuple) error {
	t.NextMu.RLock()
	clients := t.NextStageClients
	tasks := t.NextStageTasks
	t.NextMu.RUnlock()

	if len(clients) == 0 {
		return nil
	}

	partKey := tuple.Key
	if t.KeyByCSVCol {
		partKey = helper.CSVColumn(tuple.Value, t.PartitionCol)
	}
	idx := helper.PartitionIndex(partKey, len(clients))
	if idx >= len(tasks) {
		return fmt.Errorf("next stage task index %d out of range (%d)", idx, len(tasks))
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := clients[idx].ConsumeTuple(ctx, &pb.ConsumeTupleRequest{
		RunId:   t.RunID,
		StageId: t.StageID + 1,
		TaskId:  tasks[idx].TaskId,
		Tuple:   tuple,
	})
	if err != nil {
		return err
	}
	if !resp.GetAccepted() {
		return fmt.Errorf("downstream task %s rejected tuple %s", tasks[idx].TaskId, tuple.MsgID)
	}
	return nil
}

func (t *Task) retryUnackedLoop(stop <-chan struct{}) {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			t.UnackedMu.Lock()
			pending := make([]*pb.Tuple, 0, len(t.UnackedOutputs))
			for _, tuple := range t.UnackedOutputs {
				pending = append(pending, tuple)
			}
			t.UnackedMu.Unlock()

			for _, tuple := range pending {
				if err := t.sendOnce(tuple); err != nil {
					log.Printf("Retry failed for tuple %s from task %s: %v", tuple.MsgID, t.TaskID, err)
					continue
				}
				t.UnackedMu.Lock()
				delete(t.UnackedOutputs, tuple.MsgID)
				t.UnackedMu.Unlock()
				if err := t.logStateEvent(types.LogEntry{
					MsgID:     tuple.MsgID,
					EventType: types.EventTypeAcked,
					Timestamp: time.Now().Unix(),
				}); err != nil {
					log.Printf("Failed to log retry ack for task %s: %v", t.TaskID, err)
				}
			}
		}
	}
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

	if _, err = fmt.Fprintln(f, tuple.Value); err != nil {
		return err
	}
	if t.OutputSyncer != nil {
		if err := t.OutputSyncer.AppendLine(context.Background(), []byte(tuple.Value)); err != nil {
			return err
		}
	}
	return nil
}
