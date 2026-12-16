package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"rainstorm/internal/helper"
	"rainstorm/internal/store"
	"rainstorm/internal/types"
	pb "rainstorm/proto"

	"google.golang.org/grpc"
)

type mockTaskClient struct {
	reqs []*pb.ConsumeTupleRequest
}

func (m *mockTaskClient) ConsumeTuple(ctx context.Context, in *pb.ConsumeTupleRequest, opts ...grpc.CallOption) (*pb.ConsumeTupleResponse, error) {
	m.reqs = append(m.reqs, in)
	return &pb.ConsumeTupleResponse{Accepted: true}, nil
}

func newTestEventLogger(t *testing.T) (*store.EventLogger, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "events.jsonl")
	logger, err := store.NewEventLogger(path)
	if err != nil {
		t.Fatalf("failed creating event logger: %v", err)
	}
	t.Cleanup(func() {
		if err := logger.Close(); err != nil {
			t.Errorf("failed closing event logger: %v", err)
		}
	})
	return logger, path
}

func readTestLogEntries(t *testing.T, path string) []types.LogEntry {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("failed reading event log: %v", err)
	}
	var entries []types.LogEntry
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		var entry types.LogEntry
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("failed decoding event log entry %q: %v", line, err)
		}
		entries = append(entries, entry)
	}
	return entries
}

func TestReadOperatorOutputAndForwardTuple(t *testing.T) {
	c0 := &mockTaskClient{}
	c1 := &mockTaskClient{}
	eventLogger, eventLogPath := newTestEventLogger(t)

	stdoutData := strings.Join([]string{
		`{"input_msg_id":"m1","outputs":[{"msgID":"m1","key":"k1","value":"hello"}]}`,
		``,
		`not-json`,
		`{"input_msg_id":"m2","outputs":[{"msgID":"m2","key":"","value":"world"}]}`,
		`{"input_msg_id":"m3","outputs":[{"msgID":"m3","key":"","value":"again"}]}`,
		`{"input_msg_id":"m4","outputs":[]}`,
	}, "\n")

	task := &Task{
		RunID:   "run-1",
		StageID: 1,
		TaskID:  "task-1",
		Stdout:  strings.NewReader(stdoutData),
		EventLogger: eventLogger,
		PendingInputs: map[string]types.Tuple{
			"m1": {MsgID: "m1", Key: "k1", Value: "original-1"},
			"m2": {MsgID: "m2", Key: "k2", Value: "original-2"},
			"m3": {MsgID: "m3", Key: "k3", Value: "original-3"},
			"m4": {MsgID: "m4", Key: "k4", Value: "filtered"},
		},
		NextStageTasks: []*pb.TaskAddress{
			{TaskId: "next-0"},
			{TaskId: "next-1"},
		},
		NextStageClients: []pb.TaskServiceClient{c0, c1},
	}

	task.readOperatorOutput()

	total := len(c0.reqs) + len(c1.reqs)
	if total != 3 {
		t.Fatalf("expected 3 forwarded tuples, got %d", total)
	}

	for _, req := range append(c0.reqs, c1.reqs...) {
		if req.RunId != "run-1" {
			t.Errorf("expected RunId run-1, got %q", req.RunId)
		}
		if req.StageId != 2 {
			t.Errorf("expected StageId 2, got %d", req.StageId)
		}
	}

	// Tuples should be hash-partitioned by Key across c0 and c1.
	clients := []*mockTaskClient{c0, c1}
	gotByMsgID := make(map[string]int)
	for idx, client := range clients {
		wantTaskID := task.NextStageTasks[idx].TaskId
		for _, req := range client.reqs {
			if req.TaskId != wantTaskID {
				t.Errorf("expected TaskId %q for client %d, got %q", wantTaskID, idx, req.TaskId)
			}
			gotByMsgID[req.Tuple.MsgID] = idx
		}
	}

	wantPartitions := map[string]int{
		"m1": helper.PartitionIndex("k1", len(clients)),
		"m2": helper.PartitionIndex("", len(clients)),
		"m3": helper.PartitionIndex("", len(clients)),
	}
	for msgID, wantIdx := range wantPartitions {
		if gotIdx, ok := gotByMsgID[msgID]; !ok || gotIdx != wantIdx {
			t.Errorf("tuple %s routed to partition %d (present=%v), want %d", msgID, gotIdx, ok, wantIdx)
		}
	}
	if gotByMsgID["m2"] != gotByMsgID["m3"] {
		t.Errorf("expected tuples with identical key to route to same partition, got m2->%d and m3->%d",
			gotByMsgID["m2"], gotByMsgID["m3"])
	}
	if len(task.PendingInputs) != 0 {
		t.Errorf("expected processed inputs to be removed from pending map, got %d", len(task.PendingInputs))
	}
	if err := eventLogger.Close(); err != nil {
		t.Fatalf("failed closing event logger: %v", err)
	}
	entries := readTestLogEntries(t, eventLogPath)
	if len(entries) != 4 {
		t.Fatalf("expected 4 processed events, got %d", len(entries))
	}
	for _, entry := range entries {
		if entry.EventType != types.EventTypeProcessed || entry.Input == nil {
			t.Errorf("expected processed event with input, got %+v", entry)
		}
		if entry.MsgID == "m4" && len(entry.Outputs) != 0 {
			t.Errorf("expected filtered input m4 to have no outputs, got %+v", entry.Outputs)
		}
		if entry.MsgID == "m1" && (entry.Input.Value != "original-1" || len(entry.Outputs) != 1 || entry.Outputs[0].Value != "hello") {
			t.Errorf("processed event did not associate input and output: %+v", entry)
		}
	}
}

func TestReadOperatorOutputWritesFinalFile(t *testing.T) {
	outPath := filepath.Join(t.TempDir(), "result.txt")
	eventLogger, _ := newTestEventLogger(t)
	stdoutData := strings.Join([]string{
		`{"input_msg_id":"m1","outputs":[{"msgID":"m1","key":"1","value":"hi"}]}`,
		`{"input_msg_id":"m2","outputs":[{"msgID":"m2","key":"2","value":"there"}]}`,
	}, "\n")

	task := &Task{
		RunID:      "run-1",
		StageID:    2,
		TaskID:     "task-final",
		Stdout:     strings.NewReader(stdoutData),
		OutputFile: outPath,
		EventLogger: eventLogger,
		PendingInputs: map[string]types.Tuple{
			"m1": {MsgID: "m1", Key: "1", Value: "before-hi"},
			"m2": {MsgID: "m2", Key: "2", Value: "before-there"},
		},
	}

	task.readOperatorOutput()

	data, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatalf("failed reading output file: %v", err)
	}
	want := "hi\nthere\n"
	if string(data) != want {
		t.Fatalf("got %q, want %q", string(data), want)
	}
}
