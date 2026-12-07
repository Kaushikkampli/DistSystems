package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"rainstorm/internal/helper"
	"rainstorm/internal/types"
	"strconv"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: aggregate <column_index>")
		os.Exit(1)
	}
	col, err := strconv.Atoi(os.Args[1])
	if err != nil || col < 0 {
		fmt.Fprintf(os.Stderr, "invalid column index %q\n", os.Args[1])
		os.Exit(1)
	}

	counts := make(map[string]int)
	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var t types.OperatorTuple
		if err := json.Unmarshal(line, &t); err != nil {
			fmt.Fprintf(os.Stderr, "invalid tuple JSON %q: %v\n", string(line), err)
			continue
		}
		key := helper.CSVColumn(t.Value, col)
		counts[key]++
		out := types.OperatorTuple{
			MsgID: t.MsgID,
			Key:   key,
			Value: fmt.Sprintf("%s %d", key, counts[key]),
		}
		if err := json.NewEncoder(os.Stdout).Encode(types.OperatorResult{
			InputMsgID: t.MsgID,
			Outputs:    []types.OperatorTuple{out},
		}); err != nil {
			fmt.Fprintf(os.Stderr, "error writing operator result: %v\n", err)
		}
	}
	if err := scanner.Err(); err != nil {
		fmt.Fprintf(os.Stderr, "error reading stdin: %v\n", err)
		os.Exit(1)
	}
}
