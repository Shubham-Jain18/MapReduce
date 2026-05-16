package mapReduce

import (
	"fmt"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)

type TaskState int

const (
	Idle TaskState = iota
	InProgress
	Completed
)

type Task struct {
	Status TaskState
	StartTime time.Time

}

type Coordinator struct {
	mu sync.Mutex
	mapTasks []Task
	reduceTasks []Task
	files []string
	nReduce int
	phase TaskType
}

// GetTask is called by the worker to get tasks from the Coordinator
func (c *Coordinator) GetTask (args *GetTaskArgs, reply *GetTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()


	if c.phase == MapTask {
		// check if there is any idle mapping task available or not
		if c.check(c.mapTasks, reply) {
			// c.check has assigned the reply with the ID of the idle task
			reply.Type = MapTask
			reply.File = c.files[reply.TaskID]
			// mapping function also needs to know how many partitions to divide our maps to
			reply.NReduce = c.nReduce

			fmt.Printf("[DEBUG COORD] Assigned TaskID %d with File: '%s'\n", reply.TaskID, reply.File)
			return nil
		} 
		if !c.completed(c.mapTasks){
			reply.Type = WaitTask
			return nil

		} else if c.completed(c.mapTasks) {
			c.phase = ReduceTask

		}
		

	}

	if c.phase == ReduceTask {
		// check if there is any idle reduce task available or not
		if c.check(c.reduceTasks, reply) {
			reply.Type = ReduceTask
			reply.NFiles = len(c.files)

			return nil

		} 
		if !c.completed(c.reduceTasks){
			reply.Type = WaitTask
		} else if c.completed(c.reduceTasks) {
			reply.Type = ExitTask
		}
	}

	return nil
}

func (c *Coordinator) check (tasks []Task, reply *GetTaskReply) bool {
	for i := range tasks {
		if tasks[i].Status == Idle {
			tasks[i].Status = InProgress
			tasks[i].StartTime = time.Now()
			reply.TaskID = i
			return true
		}
	}
	return false
}

func (c *Coordinator) completed (tasks []Task) bool {
	for i := range tasks {
		if tasks[i].Status != Completed {
			return false
		}
	}

	return true
}


// ReportTask is called by the worker to report to the Coordinator that the given task has been completed

func (c *Coordinator) ReportTask (args *ReportTaskArgs, reply *ReportTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	switch args.Type {
		case MapTask:
			c.mapTasks[args.TaskID].Status = Completed
		case ReduceTask:
			c.reduceTasks[args.TaskID].Status = Completed
	}

	return nil
}

func (c *Coordinator) checkTimeouts () {
	for {
		time.Sleep(2*time.Second)
		c.mu.Lock()
		var target []Task
		switch c.phase {
			case MapTask:
				target = c.mapTasks
			case ReduceTask:
				target = c.reduceTasks
		}

		for i := range target {
			if target[i].Status == InProgress && time.Since(target[i].StartTime)>=10*time.Second {
				target[i].Status = Idle
			}
		}



		c.mu.Unlock()
	}
}

func (c * Coordinator) Done () bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.phase == ReduceTask && c.completed(c.reduceTasks)
}

func MakeCoordinator (nReduce int, files []string) *Coordinator {
	c := Coordinator{
		mapTasks: make([]Task, len(files)),
		reduceTasks: make([]Task, nReduce),
		files: files,
		nReduce: nReduce,
		phase: MapTask,
	}

	rpc.Register(&c)
	rpc.HandleHTTP()
	os.Remove(SockAddr())
	l,_ := net.Listen("unix", SockAddr())
	go http.Serve(l,nil)
	go c.checkTimeouts()
	return &c
}