package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"rainstorm/internal/types"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: grep <pattern>")
		os.Exit(1)
	}

	re, err := regexp.Compile(os.Args[1])
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid pattern %q: %v\n", os.Args[1], err)
		os.Exit(1)
	}

	scanner := bufio.NewScanner(os.Stdin)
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
		if re.MatchString(t.Value) {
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
