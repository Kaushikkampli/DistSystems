package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"rainstorm/internal/types"
)

func parseReplaceArgs(args []string) (string, string, error) {
	if len(args) >= 2 {
		return args[0], args[1], nil
	}
	if len(args) == 1 {
		arg := args[0]
		for _, sep := range []string{",", "="} {
			if strings.Contains(arg, sep) {
				parts := strings.SplitN(arg, sep, 2)
				return parts[0], parts[1], nil
			}
		}
		if fields := strings.Fields(arg); len(fields) == 2 {
			return fields[0], fields[1], nil
		}
	}
	return "", "", fmt.Errorf("usage: replace <old> <new> (or replace \"old,new\")")
}

func main() {
	oldStr, newStr, err := parseReplaceArgs(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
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

		t.Value = strings.ReplaceAll(t.Value, oldStr, newStr)

		if err := json.NewEncoder(os.Stdout).Encode(types.OperatorResult{
			InputMsgID: t.MsgID,
			Outputs:    []types.OperatorTuple{t},
		}); err != nil {
			fmt.Fprintf(os.Stderr, "error writing operator result: %v\n", err)
		}
	}

	if err := scanner.Err(); err != nil {
		fmt.Fprintf(os.Stderr, "error reading stdin: %v\n", err)
		os.Exit(1)
	}
}
