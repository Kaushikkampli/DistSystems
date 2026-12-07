package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"os"
	"rainstorm/internal/helper"
	"rainstorm/internal/store"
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
}

type RunState struct {
	RunID      string
	StageTasks [][]*pb.TaskAddress
	Tasks      []*TaskAssignment
	TasksByID  map[string]*TaskAssignment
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

	stageTasks := make([][]*pb.TaskAddress, nStages+1)
	runState := &RunState{
		RunID:      runID,
		StageTasks: stageTasks,
		TasksByID:  make(map[string]*TaskAssignment),
	}
	var finalTaskIDs []string

	for stage := nStages; stage > 0; stage-- {
		stageTasks[stage] = make([]*pb.TaskAddress, req.TasksPerStage)

		var nextStageTasks []*pb.TaskAddress
		var outputFile string
		if stage < nStages {
			nextStageTasks = stageTasks[stage+1]
		} else {
			outputFile = req.OutputFile
		}

		for i := 0; i < int(req.TasksPerStage); i++ {
			workerIdx := i % len(s.leaderConfig.Workers)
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
			}
			runState.Tasks = append(runState.Tasks, assignment)
			runState.TasksByID[taskID] = assignment
			s.runsMu.Lock()
			s.taskHistory = append(s.taskHistory, s.taskDetailLocked(assignment))
			s.runsMu.Unlock()
			if stage == nStages {
				finalTaskIDs = append(finalTaskIDs, taskID)
			}
		}
	}

	if req.OutputFile != "" {
		dkvsAddr, err := helper.GetDKVSAddr()
		if err != nil {
			return nil, fmt.Errorf("resolving DKVS address: %w", err)
		}
		if dkvsAddr != "" {
			manifest, err := json.Marshal(finalTaskIDs)
			if err != nil {
				return nil, fmt.Errorf("marshaling final stage task manifest: %w", err)
			}
			if err := store.NewDKVSStore(dkvsAddr).Put(ctx, req.OutputFile+"_tasks", manifest); err != nil {
				return nil, fmt.Errorf("storing final stage task manifest in DKVS: %w", err)
			}
		}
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
	}

	_, err := s.leaderConfig.SourceClient.Produce(ctx, sourceReq)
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
	activeByWorker := make([]map[string]struct{}, len(workers))
	workerHealthy := make([]bool, len(workers))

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
		active := make(map[string]struct{}, len(resp.Tasks))
		for _, t := range resp.Tasks {
			active[t.TaskId] = struct{}{}
		}
		activeByWorker[idx] = active
	}

	type failedTask struct {
		run        *RunState
		assignment *TaskAssignment
	}
	var toRestart []failedTask

	s.runsMu.Lock()
	for _, run := range s.runs {
		for _, a := range run.Tasks {
			if a.Stopped {
				continue
			}
			wIdx := a.WorkerIndex
			if wIdx < 0 || wIdx >= len(workers) {
				continue
			}
			if workerHealthy[wIdx] {
				if _, ok := activeByWorker[wIdx][a.TaskID]; !ok {
					toRestart = append(toRestart, failedTask{run: run, assignment: a})
				}
			} else if failCounts[wIdx] >= 3 {
				toRestart = append(toRestart, failedTask{run: run, assignment: a})
			}
		}
	}
	s.runsMu.Unlock()

	for _, item := range toRestart {
		s.restartTask(item.run, item.assignment, workerHealthy)
	}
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
	return &pb.TaskDetail{
		RunId:   a.RunID,
		StageId: a.StageID,
		TaskId:  a.TaskID,
		Vm:      vm,
		Pid:     a.Pid,
		OpExe:   a.Executable,
		LogFile: fmt.Sprintf("task_logs/task_%s_%d.log", a.TaskID, a.StageID),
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

	s.runsMu.Lock()
	for runID, run := range s.runs {
		if req.GetRunId() != "" && runID != req.GetRunId() {
			continue
		}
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
	}

	log.Printf("Terminated %d task(s) (run_id=%q)", stopped, req.GetRunId())
	return &pb.TerminateRunResponse{
		Accepted:     true,
		StoppedTasks: stopped,
	}, nil
}
