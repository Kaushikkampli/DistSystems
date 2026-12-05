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

func produceTuples(inputFile string, req *pb.ProduceRequest, taskClients []pb.TaskServiceClient) {

	file, err := os.OpenFile(inputFile, os.O_RDONLY, 0644)
	if err != nil {
		panic(err)
	}
	defer file.Close()

	// Read the file line by line and produce tuples
	// For each line, create a tuple and send it to the downstream worker / task

	scanner := bufio.NewScanner(file)
	lineNumber := 0

	numTasks := len(taskClients)
	if numTasks == 0 {
		log.Printf("no stage 1 tasks configured for run %s", req.RunId)
		return
	}

	for scanner.Scan() {
		line := scanner.Text()
		lineNumber++

		// Create a tuple with the line content and line number
		tuple := types.Tuple{
			MsgID: helper.GenerateSHA256Hash(req.RunId + strconv.Itoa(lineNumber)),
			Key:   strconv.Itoa(lineNumber),
			Value: line,
		}

		// Send the tuple to the downstream worker / task
		log.Printf("Produced tuple: %+v\n", tuple)

		key := tuple.Key
		idx := helper.PartitionIndex(key, numTasks)
		client := taskClients[idx]

		_, err = client.ConsumeTuple(context.Background(), &pb.ConsumeTupleRequest{
			RunId:   req.RunId,
			StageId: int32(1),
			TaskId:  req.Stage1Tasks[idx].TaskId,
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
