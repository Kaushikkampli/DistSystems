package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"rainstorm/internal/types"
	"strings"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: filter <pattern>")
		os.Exit(1)
	}
	pattern := os.Args[1]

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
		outputs := make([]types.OperatorTuple, 0, 1)
		if strings.Contains(t.Value, pattern) {
			outputs = append(outputs, t)
		}
		if err := json.NewEncoder(os.Stdout).Encode(types.OperatorResult{
			InputMsgID: t.MsgID,
			Outputs:    outputs,
		}); err != nil {
			fmt.Fprintf(os.Stderr, "error writing operator result: %v\n", err)
		}
	}
	if err := scanner.Err(); err != nil {
		fmt.Fprintf(os.Stderr, "error reading stdin: %v\n", err)
		os.Exit(1)
	}
}
