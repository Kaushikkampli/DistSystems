package types

import (
	"io"
	"os/exec"
	"sync"
)

type SourceConfig struct {
	InputFile FileInfo
	Tasks     []TaskInfo
}

type TaskInfo struct {
	TaskID      string
	AddressInfo AddressInfo
}

type Tuple struct {
	MsgID string
	Key   string
	Value string
}

type TaskKey struct {
	RunID   string
	StageID int32
	TaskID  string
}

type Task struct {
	Cmd     *exec.Cmd
	Inpipe  io.Writer
	Outpipe io.Reader

	WriteMu sync.Mutex
}

type EventType string

const (
	EventTypeProcessed EventType = "PROCESSED"
	EventTypeSent      EventType = "SENT"
	EventTypeAcked     EventType = "ACKED"
)

type LogEntry struct {
	MsgID     string
	EventType EventType
	Tuple     *Tuple
	Timestamp int64
}
