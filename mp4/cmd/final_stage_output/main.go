package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"rainstorm/internal/helper"
	"rainstorm/internal/store"
)

func main() {
	if len(os.Args) < 2 || len(os.Args) > 3 {
		fmt.Fprintln(os.Stderr, "Usage: final_stage_output <DKVS_dest_file> [local_output_file]")
		os.Exit(1)
	}

	dkvsDestFile := os.Args[1]
	outPath := dkvsDestFile
	if len(os.Args) == 3 {
		outPath = os.Args[2]
	}

	dkvsAddr, err := helper.GetDKVSAddr()
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error resolving DKVS address: %v\n", err)
		os.Exit(1)
	}
	if dkvsAddr == "" {
		dkvsAddr = store.DefaultDKVSAddr
	}

	kv := store.NewDKVSStore(dkvsAddr)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	manifestBytes, err := kv.Get(ctx, dkvsDestFile+"_tasks")
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error fetching final stage task manifest %q: %v\n", dkvsDestFile+"_tasks", err)
		os.Exit(1)
	}

	var taskIDs []string
	if err := json.Unmarshal(manifestBytes, &taskIDs); err != nil {
		fmt.Fprintf(os.Stderr, "Error decoding task manifest: %v\n", err)
		os.Exit(1)
	}

	if dir := filepath.Dir(outPath); dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0755); err != nil {
			fmt.Fprintf(os.Stderr, "Error creating output directory: %v\n", err)
			os.Exit(1)
		}
	}

	outFile, err := os.OpenFile(outPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error opening output file %s: %v\n", outPath, err)
		os.Exit(1)
	}
	defer outFile.Close()

	var totalBytes int
	for _, taskID := range taskIDs {
		prefix := fmt.Sprintf("%s_task_%s", dkvsDestFile, taskID)
		chunks, err := store.LoadDKVSChunks(ctx, kv, prefix)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error reading DKVS chunks for %s: %v\n", prefix, err)
			os.Exit(1)
		}
		for _, chunk := range chunks {
			n, err := outFile.Write(chunk)
			if err != nil {
				fmt.Fprintf(os.Stderr, "Error writing output file %s: %v\n", outPath, err)
				os.Exit(1)
			}
			totalBytes += n
		}
	}

	fmt.Printf("Reconstituted final stage output for %q (%d tasks, %d bytes) into %s\n",
		dkvsDestFile, len(taskIDs), totalBytes, outPath)
}
