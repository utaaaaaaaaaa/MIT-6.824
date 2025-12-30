package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

import "os"
import "strconv"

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

type AssignWorksArgs struct {
}

type AssignWorksReply struct {
	Job Job
}

type ReceiveMapJobsDoneArgs struct {
	JobId int
}

type ReceiveMapJobsDoneReply struct {
	Job Job
}

type ReceiveReduceJobsDoneArgs struct {
	JobId int
}

type ReceiveReduceJobsDoneReply struct {
	Job Job
}

// Add your RPC definitions here.

// Cook up a unique-ish UNIX-domain socket name
// in /var/tmp, for the master.
// Can't use the current directory since
// Athena AFS doesn't support UNIX-domain sockets.
func masterSock() string {
	s := "/var/tmp/824-mr-"
	s += strconv.Itoa(os.Getuid())
	return s
}
