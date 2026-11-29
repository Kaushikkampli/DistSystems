package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	pb "rainstorm/proto"
	"regexp"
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

		var t pb.Tuple
		if err := json.Unmarshal(line, &t); err != nil {
			fmt.Fprintf(os.Stderr, "invalid tuple JSON %q: %v\n", string(line), err)
			continue
		}

		if re.MatchString(t.Value) {
			out, err := json.Marshal(&t)
			if err != nil {
				fmt.Fprintf(os.Stderr, "error marshaling tuple: %v\n", err)
				continue
			}
			fmt.Println(string(out))
		}
	}

	if err := scanner.Err(); err != nil {
		fmt.Fprintf(os.Stderr, "error reading stdin: %v\n", err)
		os.Exit(1)
	}
}
