package main

import (
	"bufio"
	"bytes"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"os"
	"rainstorm/internal/helper"
	"rainstorm/internal/types"
	"strconv"
	"strings"
)

func parseRange(spec string) (int, int, error) {
	parts := strings.SplitN(spec, "-", 2)
	if len(parts) != 2 {
		return 0, 0, fmt.Errorf("usage: fields <start>-<end>")
	}
	start, err := strconv.Atoi(strings.TrimSpace(parts[0]))
	if err != nil || start < 0 {
		return 0, 0, fmt.Errorf("invalid start index %q", parts[0])
	}
	end, err := strconv.Atoi(strings.TrimSpace(parts[1]))
	if err != nil || end < start {
		return 0, 0, fmt.Errorf("invalid end index %q", parts[1])
	}
	return start, end, nil
}

func formatCSVRow(fields []string) string {
	var buf bytes.Buffer
	w := csv.NewWriter(&buf)
	_ = w.Write(fields)
	w.Flush()
	return strings.TrimSuffix(buf.String(), "\n")
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: fields <start>-<end>")
		os.Exit(1)
	}
	start, end, err := parseRange(os.Args[1])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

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
		cols := helper.ParseCSVRow(t.Value)
		selected := make([]string, 0, end-start+1)
		for i := start; i <= end; i++ {
			if i < len(cols) {
				selected = append(selected, cols[i])
			} else {
				selected = append(selected, "")
			}
		}
		t.Value = formatCSVRow(selected)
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
