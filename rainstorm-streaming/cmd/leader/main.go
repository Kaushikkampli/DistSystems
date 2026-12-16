package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"os"
	"path/filepath"
	"rainstorm/internal/helper"
	"rainstorm/internal/store"
	"strconv"
	"strings"
	"sync"
	"time"
	"uuid"

	pb "rainstorm/proto"

	"google.golang.org/grpc"
	"gopkg.in/yaml.v3"
)

type Node struct {
	HostName string `yaml:"hostname"`
	LogFile  string `yaml:"logfile"`
}

type WorkerTarget struct {
	Host   string
	Client pb.WorkerServiceClient
}

type LeaderConfig struct {
	LeaderHost   string `yaml:"leader_host"`
	LeaderPort   int    `yaml:"leader_port"`
	SourceHost   string `yaml:"source_host"`
	SourcePort   int    `yaml:"source_port"`
	WorkerPort   int    `yaml:"worker_port"`
	Nodes        []Node `yaml:"nodes"`
	SourceClient pb.SourceServiceClient
	Workers      []WorkerTarget
}

type TaskAssignment struct {
	RunID          string
	StageID        int32
	SlotIndex      int
	TaskID         string
	WorkerIndex    int
	Addr           *pb.TaskAddress
	Pid            int32
	Stopped        bool
	Executable     string
	Args           []string
	NextStageTasks []*pb.TaskAddress
	OutputFile     string
	KeyByCSVCol    bool
	PartitionCol   int32
	ExactlyOnce    bool
	AuditFile      string
	LastInputCount uint64
	LastDups       uint64
	LastSampleTime time.Time
}

type RunState struct {
	RunID         string
	StageTasks    [][]*pb.TaskAddress
	Tasks         []*TaskAssignment
	TasksByID     map[string]*TaskAssignment
	AuditLogger   *store.AuditLogger
	NumStages     int32
	StageOps      []*pb.StageOperation
	OutputFile    string
	ExactlyOnce   bool
	Autoscaling   bool
	InputRate     int32
	LowWatermark  int32
	HighWatermark int32
	WorkerCursor  int
	FinalTaskIDs  []string
	Scaling       bool
	LastScaleTime time.Time
}

type LeaderService struct {
	pb.UnimplementedLeaderServiceServer
	leaderConfig *LeaderConfig
	runsMu       sync.Mutex
	runs         map[string]*RunState
	taskHistory  []*pb.TaskDetail
}

func main() {
	fmt.Println("I am the leader!")

	file, err := os.Open(helper.GetConfigPath())
	if err != nil {
		panic(err)
	}
	defer file.Close()

	// Read the file and parse the YAML
	var config *LeaderConfig
	decoder := yaml.NewDecoder(file)
	if err := decoder.Decode(&config); err != nil {
		panic(err)
	}

	leader := &LeaderService{
		leaderConfig: config,
		runs:         make(map[string]*RunState),
	}

	sourceAddr := fmt.Sprintf("%s:%d", config.SourceHost, config.SourcePort)
	conn, err := grpc.NewClient(sourceAddr, grpc.WithInsecure())
	if err != nil {
		panic(err)
	}
	leader.leaderConfig.SourceClient = pb.NewSourceServiceClient(conn)

	for _, node := range config.Nodes {
		workerAddr := fmt.Sprintf("%s:%d", node.HostName, config.WorkerPort)
		conn, err := grpc.NewClient(workerAddr, grpc.WithInsecure())
		if err != nil {
			panic(err)
		}
		leader.leaderConfig.Workers = append(leader.leaderConfig.Workers, WorkerTarget{
			Host:   node.HostName,
			Client: pb.NewWorkerServiceClient(conn),
		})
	}

	fmt.Printf("Parsed config: %+v\n", config)

	grpcServer := grpc.NewServer()

	// Register the leader service with the gRPC server
	pb.RegisterLeaderServiceServer(grpcServer, leader)

	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", config.LeaderPort))
	if err != nil {
		panic(err)
	}

	log.Printf("Leader server listening on port %d\n", config.LeaderPort)
	go leader.monitorTasks()

	if err := grpcServer.Serve(lis); err != nil {
		panic(err)
	}
}

func (s *LeaderService) SubmitRun(ctx context.Context, req *pb.RunRequest) (*pb.RunResponse, error) {
	log.Printf("Received SubmitRun request: %+v\n", req)

	runID := uuid.New().String()

	if len(s.leaderConfig.Workers) == 0 {
		return nil, fmt.Errorf("no workers configured")
	}

	nStages := len(req.StageOps)
	if nStages == 0 {
		return nil, fmt.Errorf("no stage operations specified")
	}
	if req.TasksPerStage <= 0 {
		return nil, fmt.Errorf("tasks_per_stage must be positive")
	}

	auditFile := fmt.Sprintf("audit_logs/leader_%s_%d.log", runID, time.Now().UnixNano())
	auditLogger, err := store.NewAuditLogger(auditFile)
	if err != nil {
		return nil, fmt.Errorf("creating leader audit log: %w", err)
	}
	auditLogger.Log("RUN_START", fmt.Sprintf(
		"run_id=%s nstages=%d tasks_per_stage=%d input=%q output=%q exactly_once=%t autoscaling=%t input_rate=%d lw=%d hw=%d ops=%+v",
		runID, nStages, req.TasksPerStage, req.InputFile, req.OutputFile, req.ExactlyOnce, req.Autoscaling, req.InputRate, req.LowWatermark, req.HighWatermark, req.StageOps,
	))

	stageTasks := make([][]*pb.TaskAddress, nStages+1)
	runState := &RunState{
		RunID:         runID,
		StageTasks:    stageTasks,
		TasksByID:     make(map[string]*TaskAssignment),
		AuditLogger:   auditLogger,
		NumStages:     int32(nStages),
		StageOps:      req.StageOps,
		OutputFile:    req.OutputFile,
		ExactlyOnce:   req.ExactlyOnce,
		Autoscaling:   req.Autoscaling,
		InputRate:     req.InputRate,
		LowWatermark:  req.LowWatermark,
		HighWatermark: req.HighWatermark,
		LastScaleTime: time.Now(),
	}
	var finalTaskIDs []string
	workerCursor := 0

	for stage := nStages; stage > 0; stage-- {
		stageTasks[stage] = make([]*pb.TaskAddress, req.TasksPerStage)

		var nextStageTasks []*pb.TaskAddress
		var outputFile string
		if stage < nStages {
			nextStageTasks = stageTasks[stage+1]
		} else {
			outputFile = req.OutputFile
		}
		keyByCSVCol, partitionCol := inferDownstreamPartition(req.StageOps, stage, nStages)

		for i := 0; i < int(req.TasksPerStage); i++ {
			workerIdx := workerCursor % len(s.leaderConfig.Workers)
			workerCursor++
			worker := s.leaderConfig.Workers[workerIdx]
			taskID := uuid.New().String()
			startTaskResp, err := worker.Client.StartTask(ctx, &pb.StartTaskRequest{
				RunId:          runID,
				StageId:        int32(stage),
				TaskId:         taskID,
				Executable:     req.StageOps[stage-1].Operation,
				Args:           req.StageOps[stage-1].Args,
				NextStageTasks: nextStageTasks,
				OutputFile:     outputFile,
				KeyByCsvCol:    keyByCSVCol,
				PartitionCol:   partitionCol,
				ExactlyOnce:    req.ExactlyOnce,
			})
			if err != nil {
				return nil, fmt.Errorf("failed to start stage %d task on worker %s: %w", stage, worker.Host, err)
			}
			log.Printf("Scheduled stage %d task %s on worker %s (%s:%d)\n",
				stage, startTaskResp.TaskId, worker.Host, startTaskResp.Task.Ip, startTaskResp.Task.Port)
			stageTasks[stage][i] = startTaskResp.Task

			assignment := &TaskAssignment{
				RunID:          runID,
				StageID:        int32(stage),
				SlotIndex:      i,
				TaskID:         taskID,
				WorkerIndex:    workerIdx,
				Addr:           startTaskResp.Task,
				Pid:            startTaskResp.Pid,
				Executable:     req.StageOps[stage-1].Operation,
				Args:           req.StageOps[stage-1].Args,
				NextStageTasks: nextStageTasks,
				OutputFile:     outputFile,
				KeyByCSVCol:    keyByCSVCol,
				PartitionCol:   partitionCol,
				ExactlyOnce:    req.ExactlyOnce,
				AuditFile:      startTaskResp.AuditFile,
				LastSampleTime: time.Now(),
			}
			runState.Tasks = append(runState.Tasks, assignment)
			runState.TasksByID[taskID] = assignment
			auditLogger.Log("TASK_START", fmt.Sprintf(
				"run=%s stage=%d task=%s vm=%s pid=%d op_exe=%s audit_file=%s",
				runID, stage, taskID, worker.Host, startTaskResp.Pid, assignment.Executable, startTaskResp.AuditFile,
			))
			s.runsMu.Lock()
			s.taskHistory = append(s.taskHistory, s.taskDetailLocked(assignment))
			s.runsMu.Unlock()
			if stage == nStages {
				finalTaskIDs = append(finalTaskIDs, taskID)
			}
		}
	}

	runState.WorkerCursor = workerCursor
	runState.FinalTaskIDs = finalTaskIDs

	if err := updateFinalManifest(ctx, req.OutputFile, finalTaskIDs); err != nil {
		return nil, err
	}

	s.runsMu.Lock()
	if s.runs == nil {
		s.runs = make(map[string]*RunState)
	}
	s.runs[runID] = runState
	s.runsMu.Unlock()

	sourceReq := &pb.ProduceRequest{
		RunId:       runID,
		InputFile:   req.InputFile,
		Stage1Tasks: stageTasks[1],
		InputRate:   req.InputRate,
	}

	_, err = s.leaderConfig.SourceClient.Produce(ctx, sourceReq)
	if err != nil {
		return nil, err
	}

	log.Printf("Run submitted successfully for input file: %s\n", req.InputFile)

	return &pb.RunResponse{
		Accepted: true,
		RunId:    runID,
		Message:  "Run accepted and scheduled.",
	}, nil
}

func isAggregateOp(op string) bool {
	return strings.Contains(strings.ToLower(filepath.Base(op)), "aggregate")
}

func inferDownstreamPartition(stageOps []*pb.StageOperation, stage int, nStages int) (bool, int32) {
	if stage >= nStages || stage < 1 || stage >= len(stageOps) {
		return false, 0
	}
	nextOp := stageOps[stage]
	if nextOp == nil || !isAggregateOp(nextOp.Operation) || len(nextOp.Args) == 0 {
		return false, 0
	}
	col, err := strconv.Atoi(strings.TrimSpace(nextOp.Args[0]))
	if err != nil || col < 0 {
		return false, 0
	}
	return true, int32(col)
}

func updateFinalManifest(ctx context.Context, outputFile string, taskIDs []string) error {
	if outputFile == "" {
		return nil
	}
	dkvsAddr, err := helper.GetDKVSAddr()
	if err != nil {
		return fmt.Errorf("resolving DKVS address: %w", err)
	}
	if dkvsAddr == "" {
		return nil
	}
	manifest, err := json.Marshal(taskIDs)
	if err != nil {
		return fmt.Errorf("marshaling final stage task manifest: %w", err)
	}
	if err := store.NewDKVSStore(dkvsAddr).Put(ctx, outputFile+"_tasks", manifest); err != nil {
		return fmt.Errorf("storing final stage task manifest in DKVS: %w", err)
	}
	return nil
}

func (s *LeaderService) monitorTasks() {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	failCounts := make([]int, len(s.leaderConfig.Workers))
	for range ticker.C {
		s.checkAndRestartFailedTasks(failCounts)
	}
}

func (s *LeaderService) checkAndRestartFailedTasks(failCounts []int) {
	workers := s.leaderConfig.Workers
	activeByWorker := make([]map[string]*pb.WorkerTaskInfo, len(workers))
	workerHealthy := make([]bool, len(workers))
	now := time.Now()

	for idx, w := range workers {
		ctx, cancel := context.WithTimeout(context.Background(), 800*time.Millisecond)
		resp, err := w.Client.GetTasks(ctx, &pb.GetTasksRequest{})
		cancel()
		if err != nil {
			failCounts[idx]++
			continue
		}
		failCounts[idx] = 0
		workerHealthy[idx] = true
		active := make(map[string]*pb.WorkerTaskInfo, len(resp.Tasks))
		for _, t := range resp.Tasks {
			active[t.TaskId] = t
		}
		activeByWorker[idx] = active
	}

	type failedTask struct {
		run        *RunState
		assignment *TaskAssignment
	}
	type scaleRequest struct {
		run     *RunState
		stageID int32
		upscale bool
		avgRate float64
	}
	var toRestart []failedTask
	var toScale []scaleRequest

	s.runsMu.Lock()
	for _, run := range s.runs {
		stageSum := make(map[int32]float64)
		stageCount := make(map[int32]int)
		for _, a := range run.Tasks {
			if a.Stopped {
				continue
			}
			wIdx := a.WorkerIndex
			if wIdx < 0 || wIdx >= len(workers) {
				continue
			}
			if workerHealthy[wIdx] {
				info, ok := activeByWorker[wIdx][a.TaskID]
				if !ok {
					run.AuditLogger.Log("TASK_FAILED", fmt.Sprintf("run=%s stage=%d task=%s vm=%s pid=%d", a.RunID, a.StageID, a.TaskID, workers[wIdx].Host, a.Pid))
					toRestart = append(toRestart, failedTask{run: run, assignment: a})
					continue
				}
				dt := now.Sub(a.LastSampleTime).Seconds()
				if dt <= 0 {
					dt = 1
				}
				var deltaIn uint64
				if info.InputCount >= a.LastInputCount {
					deltaIn = info.InputCount - a.LastInputCount
				}
				var deltaDups uint64
				if info.RejectedDups >= a.LastDups {
					deltaDups = info.RejectedDups - a.LastDups
				}
				rate := float64(deltaIn) / dt
				a.LastInputCount = info.InputCount
				a.LastDups = info.RejectedDups
				a.LastSampleTime = now
				stageSum[a.StageID] += rate
				stageCount[a.StageID]++
				run.AuditLogger.Log("TASK_RATE", fmt.Sprintf("run=%s stage=%d task=%s vm=%s rate=%.2f", a.RunID, a.StageID, a.TaskID, workers[wIdx].Host, rate))
				if deltaDups > 0 {
					run.AuditLogger.Log("DUPLICATE_REJECTED", fmt.Sprintf("run=%s vm=%s task=%s count=%d", a.RunID, workers[wIdx].Host, a.TaskID, deltaDups))
				}
			} else if failCounts[wIdx] >= 3 {
				run.AuditLogger.Log("TASK_FAILED", fmt.Sprintf("run=%s stage=%d task=%s vm=%s pid=%d reason=worker_unreachable", a.RunID, a.StageID, a.TaskID, workers[wIdx].Host, a.Pid))
				toRestart = append(toRestart, failedTask{run: run, assignment: a})
			}
		}

		if run.Autoscaling && !run.Scaling && now.Sub(run.LastScaleTime) >= 2*time.Second {
			for stage := int32(1); stage <= run.NumStages; stage++ {
				cnt := stageCount[stage]
				if cnt == 0 || int(stage)-1 >= len(run.StageOps) {
					continue
				}
				if isAggregateOp(run.StageOps[stage-1].Operation) {
					continue
				}
				avgRate := stageSum[stage] / float64(cnt)
				if run.HighWatermark > 0 && avgRate > float64(run.HighWatermark) {
					run.Scaling = true
					toScale = append(toScale, scaleRequest{run: run, stageID: stage, upscale: true, avgRate: avgRate})
					break
				}
				if run.LowWatermark > 0 && avgRate < float64(run.LowWatermark) && cnt > 1 {
					run.Scaling = true
					toScale = append(toScale, scaleRequest{run: run, stageID: stage, upscale: false, avgRate: avgRate})
					break
				}
			}
		}
	}
	s.runsMu.Unlock()

	for _, item := range toRestart {
		s.restartTask(item.run, item.assignment, workerHealthy)
	}
	for _, sc := range toScale {
		go s.scaleStage(sc.run, sc.stageID, sc.upscale, sc.avgRate)
	}
}

func (s *LeaderService) scaleStage(run *RunState, stageID int32, upscale bool, avgRate float64) {
	defer func() {
		s.runsMu.Lock()
		now := time.Now()
		for _, a := range run.Tasks {
			if !a.Stopped && a.StageID == stageID {
				a.LastSampleTime = now
			}
		}
		run.LastScaleTime = now
		run.Scaling = false
		s.runsMu.Unlock()
	}()

	workers := s.leaderConfig.Workers
	if len(workers) == 0 {
		return
	}

	if upscale {
		s.runsMu.Lock()
		op := run.StageOps[stageID-1]
		var nextStageTasks []*pb.TaskAddress
		var outputFile string
		if stageID < run.NumStages {
			nextStageTasks = append([]*pb.TaskAddress(nil), run.StageTasks[stageID+1]...)
		} else {
			outputFile = run.OutputFile
		}
		keyByCSVCol, partitionCol := inferDownstreamPartition(run.StageOps, int(stageID), int(run.NumStages))
		workerIdx := run.WorkerCursor % len(workers)
		run.WorkerCursor++
		slotIdx := len(run.StageTasks[stageID])
		exactlyOnce := run.ExactlyOnce
		s.runsMu.Unlock()

		worker := workers[workerIdx]
		taskID := uuid.New().String()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		resp, err := worker.Client.StartTask(ctx, &pb.StartTaskRequest{
			RunId:          run.RunID,
			StageId:        stageID,
			TaskId:         taskID,
			Executable:     op.Operation,
			Args:           op.Args,
			NextStageTasks: nextStageTasks,
			OutputFile:     outputFile,
			KeyByCsvCol:    keyByCSVCol,
			PartitionCol:   partitionCol,
			ExactlyOnce:    exactlyOnce,
		})
		cancel()
		if err != nil {
			log.Printf("Autoscale up failed for run %s stage %d on %s: %v", run.RunID, stageID, worker.Host, err)
			return
		}

		assignment := &TaskAssignment{
			RunID:          run.RunID,
			StageID:        stageID,
			SlotIndex:      slotIdx,
			TaskID:         taskID,
			WorkerIndex:    workerIdx,
			Addr:           resp.Task,
			Pid:            resp.Pid,
			Executable:     op.Operation,
			Args:           op.Args,
			NextStageTasks: nextStageTasks,
			OutputFile:     outputFile,
			KeyByCSVCol:    keyByCSVCol,
			PartitionCol:   partitionCol,
			ExactlyOnce:    exactlyOnce,
			AuditFile:      resp.AuditFile,
			LastSampleTime: time.Now(),
		}

		s.runsMu.Lock()
		run.Tasks = append(run.Tasks, assignment)
		run.TasksByID[taskID] = assignment
		run.StageTasks[stageID] = append(run.StageTasks[stageID], resp.Task)
		updatedStage := append([]*pb.TaskAddress(nil), run.StageTasks[stageID]...)
		var prevStage []*pb.TaskAddress
		if stageID > 1 {
			prevStage = append([]*pb.TaskAddress(nil), run.StageTasks[stageID-1]...)
		}
		if stageID == run.NumStages {
			run.FinalTaskIDs = append(run.FinalTaskIDs, taskID)
		}
		finalIDs := append([]string(nil), run.FinalTaskIDs...)
		s.taskHistory = append(s.taskHistory, s.taskDetailLocked(assignment))
		s.runsMu.Unlock()

		if stageID == run.NumStages {
			if err := updateFinalManifest(context.Background(), outputFile, finalIDs); err != nil {
				log.Printf("Failed updating final manifest on upscale: %v", err)
			}
		}
		s.notifyUpstreamRouting(run.RunID, stageID, updatedStage, prevStage)

		run.AuditLogger.Log("AUTOSCALE_UP", fmt.Sprintf(
			"run=%s stage=%d avg_rate=%.2f hw=%d new_tasks=%d task=%s vm=%s pid=%d audit_file=%s",
			run.RunID, stageID, avgRate, run.HighWatermark, len(updatedStage), taskID, worker.Host, resp.Pid, resp.AuditFile,
		))
		run.AuditLogger.Log("TASK_START", fmt.Sprintf(
			"run=%s stage=%d task=%s vm=%s pid=%d op_exe=%s audit_file=%s",
			run.RunID, stageID, taskID, worker.Host, resp.Pid, assignment.Executable, resp.AuditFile,
		))
		log.Printf("Autoscale UP stage %d (avg=%.2f > HW=%d): started %s on %s (tasks=%d)",
			stageID, avgRate, run.HighWatermark, taskID, worker.Host, len(updatedStage))
		return
	}

	// Downscale by 1: update upstream routing first, drain briefly, then stop the last task in the stage.
	s.runsMu.Lock()
	if len(run.StageTasks[stageID]) <= 1 {
		s.runsMu.Unlock()
		return
	}
	targetSlot := len(run.StageTasks[stageID]) - 1
	var victim *TaskAssignment
	for _, a := range run.Tasks {
		if !a.Stopped && a.StageID == stageID && a.SlotIndex == targetSlot {
			victim = a
			break
		}
	}
	if victim == nil {
		s.runsMu.Unlock()
		return
	}
	run.StageTasks[stageID] = run.StageTasks[stageID][:targetSlot]
	updatedStage := append([]*pb.TaskAddress(nil), run.StageTasks[stageID]...)
	var prevStage []*pb.TaskAddress
	if stageID > 1 {
		prevStage = append([]*pb.TaskAddress(nil), run.StageTasks[stageID-1]...)
	}
	s.runsMu.Unlock()

	s.notifyUpstreamRouting(run.RunID, stageID, updatedStage, prevStage)
	time.Sleep(500 * time.Millisecond)

	s.runsMu.Lock()
	victim.Stopped = true
	s.runsMu.Unlock()

	w := workers[victim.WorkerIndex]
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	_, err := w.Client.StopTask(ctx, &pb.StopTaskRequest{
		RunId:   victim.RunID,
		StageId: victim.StageID,
		TaskId:  victim.TaskID,
	})
	cancel()
	if err != nil {
		log.Printf("Autoscale down StopTask failed for %s on %s: %v", victim.TaskID, w.Host, err)
	}

	run.AuditLogger.Log("AUTOSCALE_DOWN", fmt.Sprintf(
		"run=%s stage=%d avg_rate=%.2f lw=%d new_tasks=%d stopped_task=%s vm=%s pid=%d",
		run.RunID, stageID, avgRate, run.LowWatermark, len(updatedStage), victim.TaskID, w.Host, victim.Pid,
	))
	run.AuditLogger.Log("TASK_END", fmt.Sprintf(
		"run=%s stage=%d task=%s vm=%s pid=%d",
		run.RunID, stageID, victim.TaskID, w.Host, victim.Pid,
	))
	log.Printf("Autoscale DOWN stage %d (avg=%.2f < LW=%d): stopped %s on %s (tasks=%d)",
		stageID, avgRate, run.LowWatermark, victim.TaskID, w.Host, len(updatedStage))
}

func (s *LeaderService) restartTask(run *RunState, a *TaskAssignment, workerHealthy []bool) {
	workers := s.leaderConfig.Workers
	if len(workers) == 0 {
		return
	}

	s.runsMu.Lock()
	var nextStageTasks []*pb.TaskAddress
	if int(a.StageID)+1 < len(run.StageTasks) {
		nextStageTasks = append([]*pb.TaskAddress(nil), run.StageTasks[int(a.StageID)+1]...)
	}
	s.runsMu.Unlock()

	log.Printf("Detected failed task %s (run=%s, stage=%d, old_worker=%s, old_pid=%d); restarting",
		a.TaskID, a.RunID, a.StageID, workers[a.WorkerIndex].Host, a.Pid)

	for offset := 0; offset < len(workers); offset++ {
		candidateIdx := (a.WorkerIndex + offset) % len(workers)
		if offset == 0 && !workerHealthy[candidateIdx] {
			continue
		}
		candidate := workers[candidateIdx]
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		resp, err := candidate.Client.StartTask(ctx, &pb.StartTaskRequest{
			RunId:          a.RunID,
			StageId:        a.StageID,
			TaskId:         a.TaskID,
			Executable:     a.Executable,
			Args:           a.Args,
			NextStageTasks: nextStageTasks,
			OutputFile:     a.OutputFile,
			KeyByCsvCol:    a.KeyByCSVCol,
			PartitionCol:   a.PartitionCol,
			ExactlyOnce:    a.ExactlyOnce,
		})
		cancel()
		if err != nil {
			log.Printf("Restart attempt for task %s on worker %s failed: %v", a.TaskID, candidate.Host, err)
			continue
		}

		s.runsMu.Lock()
		a.WorkerIndex = candidateIdx
		a.Addr = resp.Task
		a.Pid = resp.Pid
		a.AuditFile = resp.AuditFile
		a.LastInputCount = 0
		a.LastDups = 0
		a.LastSampleTime = time.Now()
		a.NextStageTasks = nextStageTasks
		if int(a.StageID) < len(run.StageTasks) && a.SlotIndex < len(run.StageTasks[a.StageID]) {
			run.StageTasks[a.StageID][a.SlotIndex] = resp.Task
		}
		s.taskHistory = append(s.taskHistory, s.taskDetailLocked(a))
		updatedStage := append([]*pb.TaskAddress(nil), run.StageTasks[a.StageID]...)
		var prevStage []*pb.TaskAddress
		if a.StageID > 1 {
			prevStage = append([]*pb.TaskAddress(nil), run.StageTasks[a.StageID-1]...)
		}
		s.runsMu.Unlock()

		run.AuditLogger.Log("TASK_RESTART", fmt.Sprintf(
			"run=%s stage=%d task=%s vm=%s pid=%d op_exe=%s audit_file=%s",
			a.RunID, a.StageID, a.TaskID, candidate.Host, resp.Pid, a.Executable, resp.AuditFile,
		))
		log.Printf("Restarted task %s (stage=%d) on worker %s (%s:%d, pid=%d)",
			a.TaskID, a.StageID, candidate.Host, resp.Task.Ip, resp.Task.Port, resp.Pid)
		s.notifyUpstreamRouting(a.RunID, a.StageID, updatedStage, prevStage)
		return
	}

	log.Printf("Failed to restart task %s on any worker", a.TaskID)
}

func (s *LeaderService) notifyUpstreamRouting(runID string, stageID int32, updatedStage []*pb.TaskAddress, prevStage []*pb.TaskAddress) {
	if stageID == 1 {
		if s.leaderConfig.SourceClient == nil {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if _, err := s.leaderConfig.SourceClient.UpdateStage1Tasks(ctx, &pb.UpdateStage1TasksRequest{
			RunId:       runID,
			Stage1Tasks: updatedStage,
		}); err != nil {
			log.Printf("Failed updating Stage 1 routing on Source for run %s: %v", runID, err)
		}
		return
	}

	for _, up := range prevStage {
		if up == nil {
			continue
		}
		addr := fmt.Sprintf("%s:%d", up.Ip, up.Port)
		conn, err := grpc.NewClient(addr, grpc.WithInsecure())
		if err != nil {
			log.Printf("Failed dialing upstream task %s (%s) for routing update: %v", up.TaskId, addr, err)
			continue
		}
		client := pb.NewTaskServiceClient(conn)
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_, err = client.UpdateNextStageTasks(ctx, &pb.UpdateNextStageTasksRequest{
			RunId:          runID,
			NextStageTasks: updatedStage,
		})
		cancel()
		_ = conn.Close()
		if err != nil {
			log.Printf("Failed updating routing on upstream task %s (%s): %v", up.TaskId, addr, err)
		}
	}
}

func (s *LeaderService) taskDetailLocked(a *TaskAssignment) *pb.TaskDetail {
	vm := ""
	if a.WorkerIndex >= 0 && a.WorkerIndex < len(s.leaderConfig.Workers) {
		vm = s.leaderConfig.Workers[a.WorkerIndex].Host
	}
	logFile := a.AuditFile
	if logFile == "" {
		logFile = fmt.Sprintf("task_logs/task_%s_%d.log", a.TaskID, a.StageID)
	}
	return &pb.TaskDetail{
		RunId:   a.RunID,
		StageId: a.StageID,
		TaskId:  a.TaskID,
		Vm:      vm,
		Pid:     a.Pid,
		OpExe:   a.Executable,
		LogFile: logFile,
	}
}

func (s *LeaderService) ListTasks(ctx context.Context, req *pb.ListTasksRequest) (*pb.ListTasksResponse, error) {
	s.runsMu.Lock()
	defer s.runsMu.Unlock()

	if req.GetIncludeHistory() {
		history := make([]*pb.TaskDetail, len(s.taskHistory))
		copy(history, s.taskHistory)
		return &pb.ListTasksResponse{Tasks: history}, nil
	}

	var details []*pb.TaskDetail
	for _, run := range s.runs {
		for _, a := range run.Tasks {
			if a.Stopped {
				continue
			}
			details = append(details, s.taskDetailLocked(a))
		}
	}
	return &pb.ListTasksResponse{Tasks: details}, nil
}

func (s *LeaderService) TerminateRun(ctx context.Context, req *pb.TerminateRunRequest) (*pb.TerminateRunResponse, error) {
	var toStop []*TaskAssignment
	var endedRuns []*RunState

	s.runsMu.Lock()
	for runID, run := range s.runs {
		if req.GetRunId() != "" && runID != req.GetRunId() {
			continue
		}
		endedRuns = append(endedRuns, run)
		for _, a := range run.Tasks {
			if a.Stopped {
				continue
			}
			a.Stopped = true
			toStop = append(toStop, a)
		}
	}
	s.runsMu.Unlock()

	var stopped int32
	for _, a := range toStop {
		if a.WorkerIndex < 0 || a.WorkerIndex >= len(s.leaderConfig.Workers) {
			continue
		}
		w := s.leaderConfig.Workers[a.WorkerIndex]
		stopCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		resp, err := w.Client.StopTask(stopCtx, &pb.StopTaskRequest{
			RunId:   a.RunID,
			StageId: a.StageID,
			TaskId:  a.TaskID,
		})
		cancel()
		if err != nil {
			log.Printf("Failed stopping task %s on worker %s: %v", a.TaskID, w.Host, err)
			continue
		}
		if resp.GetAccepted() {
			stopped++
		}
		if run := s.getRun(a.RunID); run != nil {
			run.AuditLogger.Log("TASK_END", fmt.Sprintf("run=%s stage=%d task=%s vm=%s pid=%d", a.RunID, a.StageID, a.TaskID, w.Host, a.Pid))
		}
	}

	for _, run := range endedRuns {
		run.AuditLogger.Log("RUN_END", fmt.Sprintf("run_id=%s", run.RunID))
		_ = run.AuditLogger.Close()
	}

	log.Printf("Terminated %d task(s) (run_id=%q)", stopped, req.GetRunId())
	return &pb.TerminateRunResponse{
		Accepted:     true,
		StoppedTasks: stopped,
	}, nil
}

func (s *LeaderService) getRun(runID string) *RunState {
	s.runsMu.Lock()
	defer s.runsMu.Unlock()
	return s.runs[runID]
}
