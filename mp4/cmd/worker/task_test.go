package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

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

func TestReadOperatorOutputAndForwardTuple(t *testing.T) {
	c0 := &mockTaskClient{}
	c1 := &mockTaskClient{}

	stdoutData := strings.Join([]string{
		`{"msgID":"m1","key":"k1","value":"hello"}`,
		``,
		`not-json`,
		`{"msgID":"m2","key":"","value":"world"}`,
		`{"msgID":"m3","key":"","value":"again"}`,
	}, "\n")

	task := &Task{
		RunID:   "run-1",
		StageID: 1,
		TaskID:  "task-1",
		Stdout:  strings.NewReader(stdoutData),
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

	// Tuples should round-robin across c0 and c1: m1->c0, m2->c1, m3->c0.
	if len(c0.reqs) != 2 || len(c1.reqs) != 1 {
		t.Fatalf("expected round-robin counts 2 and 1, got %d and %d", len(c0.reqs), len(c1.reqs))
	}
	if c0.reqs[0].Tuple.MsgID != "m1" || c1.reqs[0].Tuple.MsgID != "m2" || c0.reqs[1].Tuple.MsgID != "m3" {
		t.Errorf("unexpected round-robin order: c0=[%s,%s], c1=[%s]",
			c0.reqs[0].Tuple.MsgID, c0.reqs[1].Tuple.MsgID, c1.reqs[0].Tuple.MsgID)
	}
}

func TestReadOperatorOutputWritesFinalFile(t *testing.T) {
	outPath := filepath.Join(t.TempDir(), "result.txt")
	stdoutData := strings.Join([]string{
		`{"msgID":"m1","key":"1","value":"hi"}`,
		`{"msgID":"m2","key":"2","value":"there"}`,
	}, "\n")

	task := &Task{
		RunID:      "run-1",
		StageID:    2,
		TaskID:     "task-final",
		Stdout:     strings.NewReader(stdoutData),
		OutputFile: outPath,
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
