package helper

import (
	"encoding/csv"
	"strings"
)

// ParseCSVRow parses a CSV line into fields, falling back to comma splitting if malformed.
func ParseCSVRow(line string) []string {
	r := csv.NewReader(strings.NewReader(line))
	r.LazyQuotes = true
	r.FieldsPerRecord = -1
	fields, err := r.Read()
	if err != nil {
		return strings.Split(line, ",")
	}
	return fields
}

// CSVColumn returns the 0-indexed column value, or "" if out of bounds.
func CSVColumn(line string, col int) string {
	if col < 0 {
		return ""
	}
	cols := ParseCSVRow(line)
	if col >= len(cols) {
		return ""
	}
	return cols[col]
}
