package mr

import (
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"io/ioutil"
	"log"
	"net/rpc"
	"os"
	"sort"
	"strconv"
	"time"
)

// for sorting by key.
type ByKey []KeyValue

// for sorting by key.
func (a ByKey) Len() int           { return len(a) }
func (a ByKey) Swap(i, j int)      { a[i], a[j] = a[j], a[i] }
func (a ByKey) Less(i, j int) bool { return a[i].Key < a[j].Key }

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

// main/mrworker.go calls this function.
func Worker(mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	// Your worker implementation here.
	for {
		job, err := CallForJob()
		if err != nil || job.JobId == -1 {
			fmt.Printf("Can't get job to do!\n")
			time.Sleep(1 * time.Second)
			continue
		} else {
			fmt.Printf("JobId: %d\n", job.JobId)
		}

		switch job.JobType {
		case MapJob:
			filename := job.InputFile[0]
			file, err := os.Open(filename)
			if err != nil {
				log.Fatalf("cannot opne %v", filename)
			}
			content, err := ioutil.ReadAll(file)
			if err != nil {
				log.Fatalf("cannot read %v", filename)
			}
			file.Close()
			kva := mapf(filename, string(content))
			fmt.Println(len(kva))

			// sort by key
			sort.Sort(ByKey(kva))

			err01 := WriteToTempFile(filename, job.JobId, job.ReduceNum, kva)
			if err01 != nil {
				fmt.Printf("write to file error, jobId: %d\n", job.JobId)
			}

			// rpc call master this job has been done!
			args := ReceiveMapJobsDoneArgs{
				JobId: job.JobId,
			}
			reply := ReceiveMapJobsDoneReply{}
			ok := call("Master.ReceiveMapJobsDone", &args, &reply)
			if !ok {
				fmt.Printf("call failed!\n")
			}
			fmt.Printf("jobId: %d done!\n", job.JobId)
			// uncomment to send the Example RPC to the master.
			// CallExample()

		case ReduceJob:
			filenames := job.InputFile
			kva := []KeyValue{}
			fmt.Printf("jobId: %d, filenames: %v\n", job.JobId, filenames)

			// read from json kv to KeyValue
			for _, filename := range filenames {
				file, err := os.Open(filename)
				if err != nil {
					fmt.Printf("警告: 无法打开文件 %s: %v\n", filename, err)
					continue
				}
				dec := json.NewDecoder(file)
				for {
					var kv KeyValue
					if err := dec.Decode(&kv); err != nil {
						if err == io.EOF {
							break // 正常结束
						}
						fmt.Printf("警告: 读取文件 %s 时解析 JSON 出错: %v\n", filename, err)
						break // 或 continue？但通常一个文件出错就跳过整个文件
					}
					kva = append(kva, kv)
				}
				file.Close()
			}

			sort.Sort(ByKey(kva))
			kva = ByKey(kva)

			// output
			oname := "mr-out-" + strconv.Itoa(job.JobId) + ".txt"
			tfile, err := ioutil.TempFile(".", fmt.Sprintf(".mr-out-%d-*", job.JobId))
			if err != nil {
				fmt.Printf("创建临时文件失败: %v\n", err)
				return
			}
			tname := tfile.Name()
			defer tfile.Close()
			i := 0
			for i < len(kva) {
				j := i + 1
				for j < len(kva) && kva[j].Key == kva[i].Key {
					j++
				}
				values := []string{}
				for k := i; k < j; k++ {
					values = append(values, kva[k].Value)
				}
				output := reducef(kva[i].Key, values)

				// this is the correct format for each line of Reduce output.
				fmt.Fprintf(tfile, "%v %v\n", kva[i].Key, output)

				i = j
			}

			os.Rename(tname, oname)

			// rpc call master this job has been done!
			args := ReceiveReduceJobsDoneArgs{
				JobId: job.JobId,
			}
			reply := ReceiveReduceJobsDoneReply{}
			ok := call("Master.ReceiveReduceJobsDone", &args, &reply)
			if !ok {
				fmt.Printf("call failed!\n")
			}
			fmt.Printf("jobId: %d done!\n", job.JobId)

		default:
		}
	}

}

// write to mr-temp-X-Y file
func WriteToTempFile(filename string, jobId int, reduceNum int, kva []KeyValue) error {
	X := strconv.Itoa(jobId)
	files := make([]*os.File, reduceNum)
	for i := 0; i < reduceNum; i++ {
		tempFileName := "mr-temp-" + X + "-" + strconv.Itoa(i) + ".txt"
		file, err := os.Create(tempFileName)
		if err != nil {
			// 关闭已打开的文件
			for j := 0; j < i; j++ {
				files[j].Close()
			}
			return err
		}
		files[i] = file
	}

	// encoders
	encoders := make([]*json.Encoder, reduceNum)
	for i, file := range files {
		encoders[i] = json.NewEncoder(file)
	}

	for _, kv := range kva {
		Y := ihash(kv.Key) % reduceNum
		enc := encoders[Y]
		err := enc.Encode(&kv)
		if err != nil {
			return err
		}
	}
	return nil
}

// func ReadFromTempFile(filenames []string)

// write to the final file
// func WriteToFinalFile() error {

// }

func CallForJob() (Job, error) {

	args := AssignWorksArgs{}
	reply := AssignWorksReply{}

	ok := call("Master.AssignWorks", &args, &reply)
	if ok {
		// reply.Y should be 100.
		fmt.Printf("reply.job.jobId %v\n", reply.Job.JobId)
		return reply.Job, nil
	} else {
		fmt.Printf("call failed!\n")
	}
	return Job{JobId: -1}, errors.New("RPC call failed")
}

// example function to show how to make an RPC call to the Master.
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
	// the "Master.Example" tells the
	// receiving server that we'd like to call
	// the Example() method of struct Master.
	ok := call("Master.Example", &args, &reply)
	if ok {
		// reply.Y should be 100.
		fmt.Printf("reply.Y %v\n", reply.Y)
	} else {
		fmt.Printf("call failed!\n")
	}
}

// send an RPC request to the Master, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	sockname := masterSock()
	c, err := rpc.DialHTTP("unix", sockname)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	err = c.Call(rpcname, args, reply)
	if err == nil {
		return true
	}

	fmt.Println(err)
	return false
}
