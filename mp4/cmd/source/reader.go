package main

import (
	"bufio"
	"context"
	"log"
	"os"
	"rainstorm/internal/helper"
	"rainstorm/internal/types"
	pb "rainstorm/proto"
	"strconv"
)

func produceTuples(inputFile string, runID string, run *sourceRun) {

	file, err := os.OpenFile(inputFile, os.O_RDONLY, 0644)
	if err != nil {
		panic(err)
	}
	defer file.Close()

	// Read the file line by line and produce tuples
	// For each line, create a tuple and send it to the downstream worker / task

	scanner := bufio.NewScanner(file)
	lineNumber := 0

	for scanner.Scan() {
		line := scanner.Text()
		lineNumber++

		// Create a tuple with the line content and line number
		tuple := types.Tuple{
			MsgID: helper.GenerateSHA256Hash(runID + strconv.Itoa(lineNumber)),
			Key:   strconv.Itoa(lineNumber),
			Value: line,
		}

		// Send the tuple to the downstream worker / task
		log.Printf("Produced tuple: %+v\n", tuple)

		run.mu.RLock()
		numTasks := len(run.clients)
		if numTasks == 0 {
			run.mu.RUnlock()
			log.Printf("no stage 1 tasks configured for run %s", runID)
			return
		}
		key := tuple.Key
		idx := helper.PartitionIndex(key, numTasks)
		client := run.clients[idx]
		taskID := run.tasks[idx].TaskId
		run.mu.RUnlock()

		_, err = client.ConsumeTuple(context.Background(), &pb.ConsumeTupleRequest{
			RunId:   runID,
			StageId: int32(1),
			TaskId:  taskID,
			Tuple: &pb.Tuple{
				MsgID: tuple.MsgID,
				Key:   key,
				Value: tuple.Value,
			},
		})
		if err != nil {
			log.Printf("failed to send tuple to task: %v", err)
			continue
		}
	}

	if err := scanner.Err(); err != nil {
		panic(err)
	}
}
