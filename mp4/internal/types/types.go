package types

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
