package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

//
// example to show how to declare the arguments
// and reply for an RPC.
//

type ExampleArgs struct {
	X int
}

type ExampleReply struct {
	Y int
}

type RequestTaskArgs struct{}

type RequestTaskReply struct {
	Task    Task
	NReduce int
	NMap    int
}

type ReportTaskDoneArgs struct {
	TaskID   int
	TaskType TaskType
}

type ReportTaskDoneReply struct{}
