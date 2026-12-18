package mr

import (
	"errors"
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)

type TaskStatus int
type TaskType int

const (
	Idle TaskStatus = iota
	InProgress
	Completed
)

const (
	MapTask TaskType = iota
	ReduceTask
	WaitTask
	ExitTask
)

type Task struct {
	ID        int
	Filename  string
	StartedAt time.Time
	Status    TaskStatus
	Type      TaskType
}

type Coordinator struct {
	Tasks   []Task
	mu      sync.Mutex
	NReduce int
	NMap    int
	Phase   TaskType
}

// Your code here -- RPC handlers for the worker to call.

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}

// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server(sockname string) {
	rpc.Register(c)
	rpc.HandleHTTP()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatalf("listen error %s: %v", sockname, e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
    c.mu.Lock()
    defer c.mu.Unlock()

    return c.Phase == ReduceTask && c.allTasksCompleted()
}

func (c *Coordinator) RequestTask(
	args *RequestTaskArgs,
	reply *RequestTaskReply,
) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	reply.NReduce = c.NReduce
	reply.NMap = c.NMap

	var idleTask *Task
	var hasInProgress bool

	for i := range c.Tasks {
		if time.Since(c.Tasks[i].StartedAt) >= 10*time.Second && c.Tasks[i].Status == InProgress {
			c.Tasks[i].Status = Idle
		}

		if c.Tasks[i].Status == Idle {
			idleTask = &c.Tasks[i]

			break
		}

		if c.Tasks[i].Status == InProgress {
			hasInProgress = true
		}
	}

	if idleTask == nil {
		typeTask := ExitTask

		if hasInProgress {
			typeTask = WaitTask
		}

		reply.Task = Task{Type: typeTask}

		return nil
	}

	idleTask.Status = InProgress
	idleTask.StartedAt = time.Now()

	reply.Task = *idleTask

	return nil
}

func (c *Coordinator) ReportTaskDone(
	args *ReportTaskDoneArgs,
	reply *ReportTaskDoneReply,
) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	var curTask *Task

	for i := range c.Tasks {
		if c.Tasks[i].ID == args.TaskID && c.Tasks[i].Type == args.TaskType {
			curTask = &c.Tasks[i]
			break
		}
	}

	if curTask == nil {
		return errors.New("task not found")
	}

	if curTask.Status != InProgress {
		return nil
	}

	curTask.Status = Completed

	if c.Phase == MapTask && c.allTasksCompleted() {
		c.startReducePhase()
	}

	return nil
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(sockname string, files []string, nReduce int) *Coordinator {
	c := Coordinator{
		NReduce: nReduce,
		NMap:    len(files),
		Phase:   MapTask,
	}

	tasks := []Task{}

	for id, filename := range files {
		tasks = append(tasks, Task{
			ID:       id,
			Filename: filename,
			Type:     MapTask,
			Status:   Idle,
		})
	}

	c.Tasks = tasks

	c.server(sockname)
	return &c
}

func (c *Coordinator) allTasksCompleted() bool {
	for _, t := range c.Tasks {
		if t.Status != Completed {
			return false
		}
	}

	return true
}

func (c *Coordinator) startReducePhase() {
	c.Phase = ReduceTask

	c.Tasks = make([]Task, c.NReduce)

	for i := range c.Tasks {
		c.Tasks[i] = Task{
			ID: i,
			Status: Idle,
			Type: ReduceTask,
		}
	}
}
