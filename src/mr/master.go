package mr

import (
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"strconv"
	"sync"
	"time"
)

type JobType int

const (
	MapJob    JobType = 0
	ReduceJob JobType = 1
)

type MasterState int

const (
	MapStart       MasterState = 0
	ReduceStart    MasterState = 1
	WaitMapDone    MasterState = 2
	WaitReduceDone MasterState = 3
	Finish         MasterState = 4
)

type Job struct {
	JobType   JobType
	InputFile []string
	JobId     int //mr-tmp-x-y
	ReduceNum int
	startTime time.Time
}

type Master struct {
	// Your definitions here.
	MapJobChannel     chan Job
	ReduceJobChannel  chan Job
	MapNum            int
	AllMapJob         map[int]Job
	AllReduceJob      map[int]Job
	FinishedMapJob    map[int]bool
	FinishedReduceJob map[int]bool
	ReduceNum         int
	State             MasterState
	Index             int
	Mutex             sync.Mutex
}

// Your code here -- RPC handlers for the worker to call.
func (c *Master) AssignWorks(args *AssignWorksArgs, reply *AssignWorksReply) error {
	if c.State == WaitMapDone || c.State == WaitReduceDone {
		return errors.New("no more jobs to do")
	}
	select {
	case job := <-c.MapJobChannel:
		if c.State >= WaitMapDone || c.FinishedMapJob[job.JobId] {
			return errors.New("no more jobs to do")
		}
		job.startTime = time.Now()
		c.AllMapJob[job.JobId] = job
		reply.Job = job
		break
	case job := <-c.ReduceJobChannel:
		if c.FinishedReduceJob[job.JobId] {
			return errors.New("no more jobs to do")
		}
		job.startTime = time.Now()
		c.AllReduceJob[job.JobId] = job
		reply.Job = job
		break
	default:
		// no more jobs temporary
		switch c.State {
		case MapStart:
			c.State = WaitMapDone
		case ReduceStart:
			c.State = WaitReduceDone
		}
		return errors.New("no more jobs to do")
	}
	return nil
}

func (c *Master) checkTimeoutJobs() {
	for {
		time.Sleep(2000 * time.Millisecond) // 2s per check
		fmt.Println("-----------start checking")

		// check map jobs
		for _, job := range c.AllMapJob {
			if job.startTime.IsZero() || c.FinishedMapJob[job.JobId] || c.State >= ReduceStart {
				continue
			}
			duration := time.Since(job.startTime)
			// job timeout
			if duration > 1500*time.Millisecond {
				fmt.Printf("----job timeout, jobId: %d\n", job.JobId)
				reJob := job
				reJob.startTime = time.Time{}
				c.MapJobChannel <- reJob
				c.AllMapJob[job.JobId] = reJob
				if c.State == WaitMapDone {
					c.State = MapStart
				}
			}
		}

		// check reduce jobs
		for _, job := range c.AllReduceJob {
			if job.startTime.IsZero() || c.FinishedReduceJob[job.JobId] || c.State < ReduceStart {
				continue
			}
			duration := time.Since(job.startTime)
			// job timeout
			if duration > 1500*time.Millisecond {
				fmt.Printf("----job timeout, jobId: %d\n", job.JobId)
				reJob := job
				reJob.startTime = time.Time{}
				c.ReduceJobChannel <- reJob
				c.AllReduceJob[job.JobId] = reJob
				if c.State == WaitReduceDone {
					c.State = ReduceStart
				}
			}
		}
		fmt.Println("-----------end checking")
	}
}

// RPC handler for works to call
func (c *Master) ReceiveMapJobsDone(args *ReceiveMapJobsDoneArgs, reply *ReceiveMapJobsDoneReply) error {
	if c.State == ReduceStart {
		return nil
	}
	c.FinishedMapJob[args.JobId] = true
	if len(c.FinishedMapJob) == c.MapNum {
		c.State = ReduceStart
		c.Index = 0
		c.PrepareReduceJobs()
	}
	return nil
	//todo if job failed, reassign works and not change c.State
}

func (c *Master) ReceiveReduceJobsDone(args *ReceiveReduceJobsDoneArgs, reply *ReceiveReduceJobsDoneReply) error {
	c.FinishedReduceJob[args.JobId] = true
	if len(c.FinishedReduceJob) == c.ReduceNum {
		c.State = Finish
	}
	return nil
	//todo if job failed, reassign works and not change c.State
}

func (c *Master) PrepareMapJobs(filenames []string) {
	for _, filename := range filenames {
		inputFiles := []string{}
		jobId := c.IncreaseJobId()
		job := Job{
			JobType:   MapJob,
			InputFile: append(inputFiles, filename),
			JobId:     jobId,
			ReduceNum: c.ReduceNum,
			startTime: time.Time{},
		}
		c.AllMapJob[jobId] = job
		c.MapJobChannel <- job
		fmt.Printf("jobId: %d, filename: %v\n", jobId, filename)
	}
}

func (c *Master) PrepareReduceJobs() {
	for i := 0; i < c.ReduceNum; i++ {
		inputFiles := []string{}
		jobId := i
		for j := 0; j < c.MapNum; j++ {
			filename := "mr-temp-" + strconv.Itoa(j) + "-" + strconv.Itoa(i) + ".txt"
			inputFiles = append(inputFiles, filename)
		}
		job := Job{
			JobType:   ReduceJob,
			InputFile: inputFiles,
			JobId:     jobId,
			ReduceNum: c.ReduceNum,
			startTime: time.Time{},
		}
		c.AllReduceJob[jobId] = job
		c.ReduceJobChannel <- job
		fmt.Printf("jobId: %d, filename: %v\n", jobId, inputFiles)
	}
}

func (c *Master) IncreaseJobId() int {
	c.Mutex.Lock()
	defer c.Mutex.Unlock()
	jobId := c.Index
	c.Index++
	return jobId
}

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
func (c *Master) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}

// start a thread that listens for RPCs from worker.go
func (c *Master) server() {
	rpc.Register(c)
	rpc.HandleHTTP()
	//l, e := net.Listen("tcp", ":1234")
	sockname := masterSock()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatal("listen error:", e)
	}
	go http.Serve(l, nil)
}

// main/mrMaster.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Master) Done() bool {
	ret := false

	// Your code here.
	if c.State == Finish {
		ret = true
	}

	return ret
}

// create a Master.
// main/mrMaster.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeMaster(files []string, nReduce int) *Master {
	jobNum := len(files)
	c := Master{
		MapJobChannel:     make(chan Job, jobNum),
		ReduceJobChannel:  make(chan Job, nReduce),
		AllMapJob:         make(map[int]Job),
		AllReduceJob:      make(map[int]Job),
		MapNum:            jobNum,
		FinishedMapJob:    make(map[int]bool),
		FinishedReduceJob: make(map[int]bool),
		ReduceNum:         nReduce,
		State:             MapStart,
	}

	// Your code here.
	c.PrepareMapJobs(files)
	fmt.Println("jobs are prepared successfully!")

	go c.checkTimeoutJobs()

	c.server()
	return &c
}
