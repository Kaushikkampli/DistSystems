package main

import (
	"bufio"
	"context"
	"fmt"
	"log"
	"os"
	"rainstorm/internal/helper"
	"rainstorm/internal/types"
	pb "rainstorm/proto"
	"strconv"
	"strings"
	"sync"
	"time"
)

func produceTuples(ctx context.Context, inputFile string, runID string, inputRate int, run *sourceRun) {

	file, err := os.OpenFile(inputFile, os.O_RDONLY, 0644)
	if err != nil {
		panic(err)
	}
	defer file.Close()

	// Read the file line by line and produce tuples
	// For each line, create a tuple and send it to the downstream worker / task

	scanner := bufio.NewScanner(file)
	lineNumber := 0
	startTime := time.Now()
	unacked := make(map[string]*pb.Tuple)
	var unackedMu sync.Mutex

	stopRetry := make(chan struct{})
	doneRetry := make(chan struct{})
	go func() {
		defer close(doneRetry)
		ticker := time.NewTicker(500 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopRetry:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				retryStage1Unacked(runID, run, unacked, &unackedMu)
			}
		}
	}()

	for scanner.Scan() {
		line := strings.ToValidUTF8(scanner.Text(), "\uFFFD")
		lineNumber++

		if inputRate > 0 {
			targetTime := startTime.Add(time.Duration(lineNumber-1) * time.Second / time.Duration(inputRate))
			if wait := time.Until(targetTime); wait > 0 {
				select {
				case <-ctx.Done():
					close(stopRetry)
					<-doneRetry
					return
				case <-time.After(wait):
				}
			}
		}

		// Create a tuple with the line content and line number
		tuple := types.Tuple{
			MsgID: helper.GenerateSHA256Hash(runID + strconv.Itoa(lineNumber)),
			Key:   strconv.Itoa(lineNumber),
			Value: line,
		}

		if lineNumber%500 == 0 {
			log.Printf("Produced %d tuples for run %s (elapsed=%s)", lineNumber, runID, time.Since(startTime).Round(time.Millisecond))
		}

		pbTuple := &pb.Tuple{
			MsgID: tuple.MsgID,
			Key:   tuple.Key,
			Value: tuple.Value,
		}
		if err := sendStage1Tuple(runID, run, pbTuple); err != nil {
			log.Printf("failed to send tuple to task: %v", err)
			unackedMu.Lock()
			unacked[pbTuple.MsgID] = pbTuple
			unackedMu.Unlock()
		}
	}

	close(stopRetry)
	<-doneRetry

	if err := scanner.Err(); err != nil {
		panic(err)
	}

	for {
		remaining := retryStage1Unacked(runID, run, unacked, &unackedMu)
		if remaining == 0 {
			break
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(500 * time.Millisecond):
		}
	}
	log.Printf("Finished producing and acking all %d tuples for run %s in %s",
		lineNumber, runID, time.Since(startTime).Round(time.Millisecond))
}

func sendStage1Tuple(runID string, run *sourceRun, tuple *pb.Tuple) error {
	run.mu.RLock()
	numTasks := len(run.clients)
	if numTasks == 0 {
		run.mu.RUnlock()
		return fmt.Errorf("no stage 1 tasks configured for run %s", runID)
	}
	idx := helper.PartitionIndex(tuple.Key, numTasks)
	client := run.clients[idx]
	taskID := run.tasks[idx].TaskId
	run.mu.RUnlock()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := client.ConsumeTuple(ctx, &pb.ConsumeTupleRequest{
		RunId:   runID,
		StageId: int32(1),
		TaskId:  taskID,
		Tuple:   tuple,
	})
	if err != nil {
		return err
	}
	if !resp.GetAccepted() {
		return fmt.Errorf("stage 1 task %s rejected tuple %s", taskID, tuple.MsgID)
	}
	return nil
}

func retryStage1Unacked(runID string, run *sourceRun, unacked map[string]*pb.Tuple, mu *sync.Mutex) int {
	mu.Lock()
	pending := make([]*pb.Tuple, 0, len(unacked))
	for _, t := range unacked {
		pending = append(pending, t)
	}
	mu.Unlock()

	for _, t := range pending {
		if err := sendStage1Tuple(runID, run, t); err != nil {
			log.Printf("retry failed for tuple %s: %v", t.MsgID, err)
			continue
		}
		mu.Lock()
		delete(unacked, t.MsgID)
		mu.Unlock()
	}

	mu.Lock()
	remaining := len(unacked)
	mu.Unlock()
	return remaining
}
