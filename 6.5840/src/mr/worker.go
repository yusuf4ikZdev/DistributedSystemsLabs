package mr

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"net/rpc"
	"os"
	"sort"
	"time"
)

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

var coordSockName string // socket for coordinator

// main/mrworker.go calls this function.
func Worker(sockname string, mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	coordSockName = sockname

	for {
		args := RequestTaskArgs{}
		reply := RequestTaskReply{}

		ok := call("Coordinator.RequestTask", &args, &reply)
		if !ok {
			return
		}

		switch reply.Task.Type {
		case MapTask:
			err := executeMapTask(reply.Task, reply.NReduce, mapf)
			if err != nil {
				log.Fatal(err)
			}
		case ReduceTask:
			err := executeReduceTask(reply.Task, reply.NMap, reducef)
			if err != nil {
				log.Fatal(err)
			}
		case WaitTask:
			time.Sleep(time.Second)
			continue
		case ExitTask:
			return
		}

		ok = call("Coordinator.ReportTaskDone", &ReportTaskDoneArgs{TaskID: reply.Task.ID, TaskType: reply.Task.Type}, &ReportTaskDoneReply{})
		if !ok {
			return
		}
	}
}

// example function to show how to make an RPC call to the coordinator.
//
// the RPC argument and reply types are defined in rpc.go.
func CallExample() {

	// declare an argument structure.
	args := ExampleArgs{}

	// fill in the argument(s).
	args.X = 99

	// declare a reply structure.
	reply := ExampleReply{}

	// send the RPC request, wait for the reply.
	// the "Coordinator.Example" tells the
	// receiving server that we'd like to call
	// the Example() method of struct Coordinator.
	ok := call("Coordinator.Example", &args, &reply)
	if ok {
		// reply.Y should be 100.
		fmt.Printf("reply.Y %v\n", reply.Y)
	} else {
		fmt.Printf("call failed!\n")
	}
}

func executeMapTask(task Task, nReduce int, mapf func(string, string) []KeyValue) error {
	content, err := os.ReadFile(task.Filename)
	if err != nil {
		return err
	}

	kva := mapf(task.Filename, string(content))

	partitions := make([][]KeyValue, nReduce)

	for _, kv := range kva {
		partition := ihash(kv.Key) % nReduce

		partitions[partition] = append(partitions[partition], kv)
	}

	for reduceID, kva := range partitions {
		if err := writePartition(task.ID, reduceID, kva); err != nil {
			return err
		}
	}

	return nil
}

func executeReduceTask(task Task, nMap int, reducef func(string, []string) string) error {
	var kva []KeyValue

	for mapID := 0; mapID < nMap; mapID++ {
		filename := fmt.Sprintf("mr-%d-%d", mapID, task.ID)

		kvItem, err := readPartition(filename)
		if err != nil {
			return err
		}

		kva = append(kva, kvItem...)
	}

	sort.Slice(kva, func(i, j int) bool {
		return kva[i].Key < kva[j].Key
	})

	ofile, err := os.CreateTemp(".", "mr-temp-out-*")
	if err != nil {
		return err
	}

	i := 0
	for i < len(kva) {
		j := i + 1

		for j < len(kva) && kva[i].Key == kva[j].Key {
			j++
		}

		values := []string{}
		for k := i; k < j; k++ {
			values = append(values, kva[k].Value)
		}

		output := reducef(kva[i].Key, values)
		if _, err := fmt.Fprintf(ofile, "%v %v\n", kva[i].Key, output); err != nil {
			ofile.Close()
			return err
		}

		i = j
	}

	if err := ofile.Close(); err != nil {
		return err
	}

	return os.Rename(ofile.Name(), fmt.Sprintf("mr-out-%d", task.ID))
}

func writePartition(mapID, reduceID int, kva []KeyValue) error {
	file, err := os.CreateTemp(".", "mr-temp-*")
	if err != nil {
		return err
	}

	encoder := json.NewEncoder(file)

	for _, kv := range kva {
		if err := encoder.Encode(kv); err != nil {
			if err := file.Close(); err != nil {
				return err
			}
			return err
		}
	}

	if err := file.Close(); err != nil {
		return err
	}

	return os.Rename(file.Name(), fmt.Sprintf("mr-%d-%d", mapID, reduceID))
}

func readPartition(filename string) ([]KeyValue, error) {
	file, err := os.Open(filename)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	decoder := json.NewDecoder(file)

	kva := []KeyValue{}

	for {
		var kv KeyValue

		err := decoder.Decode(&kv)

		if err == io.EOF {
			break
		}

		if err != nil {
			return nil, err
		}

		kva = append(kva, kv)
	}

	return kva, nil
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	c, err := rpc.DialHTTP("unix", coordSockName)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	if err := c.Call(rpcname, args, reply); err == nil {
		return true
	}
	log.Printf("%d: call failed err %v", os.Getpid(), err)
	return false
}
