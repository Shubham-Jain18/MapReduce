package mapReduce

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"net/rpc"
	"os"
	"sort"
	"time"
)

type KeyValue struct {
	Key string
	Value string
}

func Worker(mapf func(string,string) []KeyValue, reducef func(string,[]string) string){
	for {
		args := GetTaskArgs{}
		reply := GetTaskReply{}
		if !call("Coordinator.GetTask", &args, &reply) || reply.Type == ExitTask {
			break
		}

		if reply.Type == MapTask {
            fmt.Printf("[DEBUG WORKER] Received MapTask from RPC. TaskID: %d, File: '%s'\n", reply.TaskID, reply.File)
        }

		switch reply.Type {
		case MapTask:
			runMap(mapf,reply)
		case ReduceTask:
			runReduce(reducef,reply)
		case WaitTask:
			time.Sleep(time.Second)
		}
		
	}
}

func runMap(mapf func(string,string) []KeyValue, reply GetTaskReply){
	f, err := os.Open(reply.File)
	if err != nil {
		fmt.Printf("Worker Map Error: Cannot open input file %s: %v\n", reply.File, err)
		return
	}
	content, _ := io.ReadAll(f)
	f.Close()

	kva := mapf(reply.File, string(content))
	buckets := make([][]KeyValue, reply.NReduce)

	for _,kv := range kva {
		idx := ihash(kv.Key)%reply.NReduce
		buckets[idx] = append(buckets[idx], kv)
	}

	for i,bucket := range buckets {
		tmp, err := os.CreateTemp(".", "mapreduce-map-*")
        if err != nil {
            fmt.Printf("Worker Map Error: Temp file creation failed: %v\n", err)
            return
        }
		enc := json.NewEncoder(tmp)
		for _,kv := range bucket{
			enc.Encode(&kv)
		}
		tmp.Close()
		finalName := fmt.Sprintf("mapreduce-%d-%d", reply.TaskID, i)
        err = os.Rename(tmp.Name(), finalName)
        if err != nil {
            fmt.Printf("Worker Map Error: Rename failed from %s to %s: %v\n", tmp.Name(), finalName, err)
        }
	}

	call("Coordinator.ReportTask",&ReportTaskArgs{Type:MapTask, TaskID:reply.TaskID}, &ReportTaskReply{})


}

func runReduce(reducef func(string,[]string) string, reply GetTaskReply){
	var kva []KeyValue
	for i:=0; i<reply.NFiles;i++ {
		fileName := fmt.Sprintf("mapreduce-%d-%d", i, reply.TaskID)
        file, err := os.Open(fileName)
        if err != nil {
            // Log this to see if the files are actually missing
            fmt.Printf("Worker Reduce Warning: Missing intermediate file %s\n", fileName)
            continue 
        }
		dec := json.NewDecoder(file)
		for{
			var kv KeyValue
			if err := dec.Decode(&kv); err != nil {break}
			kva = append(kva, kv)
		}
	}
	if len(kva) == 0 {
        fmt.Printf("Worker Reduce Warning: No data collected for Reduce Task %d. Output will be empty.\n", reply.TaskID)
    }
	sort.Slice(kva, func(i,j int) bool {return kva[i].Key<kva[j].Key})

	tmp, err := os.CreateTemp(".", "mapreduce-out-*")
    if err != nil {
        fmt.Printf("Worker Reduce Error: Temp file creation failed: %v\n", err)
        return
    }

	for i:=0;i<len(kva);{
		j:= i+1
		for j<len(kva) && kva[j].Key == kva[i].Key {j++}
		var values []string
		for k:=i;k<j;k++ {
			values = append(values,kva[k].Value)
		}
		output := reducef(kva[i].Key,values)
		fmt.Fprintf(tmp, "%v %v\n",kva[i].Key, output)
		i=j
	}
	tmp.Close()
	finalName := fmt.Sprintf("mapreduce-out-%d", reply.TaskID)
    err = os.Rename(tmp.Name(), finalName)
    if err != nil {
        fmt.Printf("Worker Reduce Error: Final rename failed: %v\n", err)
    }
	call("Coordinator.ReportTask", &ReportTaskArgs{Type: ReduceTask, TaskID: reply.TaskID }, &ReportTaskReply{})
}

func call(rpcName string, args interface{}, reply interface{}) bool {
	c, err := rpc.DialHTTP("unix", SockAddr())
	if err != nil {return false}
	defer c.Close()
	return c.Call(rpcName,args,reply) == nil
}

func ihash(key string) int{
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}