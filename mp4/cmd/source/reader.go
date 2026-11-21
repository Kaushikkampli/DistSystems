package main

import (
	"bufio"
	"log"
	"os"
	"rainstorm/internal/helper"
	"rainstorm/internal/types"
)

func produceTuples(inputFile string) {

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
			MsgID:      helper.GenerateSHA256Hash(line),
			LineNumber: lineNumber,
			Value:      line,
		}

		// Send the tuple to the downstream worker / task
		log.Printf("Produced tuple: %+v\n", tuple)
	}

	if err := scanner.Err(); err != nil {
		panic(err)
	}
}
