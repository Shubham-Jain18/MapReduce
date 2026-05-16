package mapReduce

import (
	"os"
	"strconv"
)


type TaskType int

const(
	MapTask TaskType = iota
	ReduceTask
	WaitTask
	ExitTask
)

// getTask is called by the worker to ask for tasks to execute from the coordinator

// reportTask is called by the worker to report that a particular task has been done

type GetTaskArgs struct {}

type GetTaskReply struct {
	TaskID int
	Type TaskType
	File string
	NReduce int
	NFiles int
}

type ReportTaskArgs struct {
	Type TaskType
	TaskID int
	
}

type ReportTaskReply struct {}

func SockAddr () string {
	return "/var/tmp/mapReduce-protocol-" + strconv.Itoa(os.Getuid())
}