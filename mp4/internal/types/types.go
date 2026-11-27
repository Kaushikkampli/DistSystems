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
	MsgID      string
	LineNumber int
	Value      string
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
