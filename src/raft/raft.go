package raft

//
// this is an outline of the API that raft must expose to
// the service (or tester). see comments below for
// each of these functions for more details.
//
// rf = Make(...)
//   create a new Raft server.
// rf.Start(command interface{}) (index, term, isleader)
//   start agreement on a new log entry
// rf.GetState() (term, isLeader)
//   ask a Raft for its current term, and whether it thinks it is leader
// ApplyMsg
//   each time a new entry is committed to the log, each Raft peer
//   should send an ApplyMsg to the service (or tester)
//   in the same server.
//

import (
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"../labrpc"
)

// import "bytes"
// import "../labgob"

// as each Raft peer becomes aware that successive log entries are
// committed, the peer should send an ApplyMsg to the service (or
// tester) on the same server, via the applyCh passed to Make(). set
// CommandValid to true to indicate that the ApplyMsg contains a newly
// committed log entry.
//
// in Lab 3 you'll want to send other kinds of messages (e.g.,
// snapshots) on the applyCh; at that point you can add fields to
// ApplyMsg, but set CommandValid to false for these other uses.
type ApplyMsg struct {
	CommandValid bool
	Command      interface{}
	CommandIndex int
}

type Entry struct {
	Term    int
	Command interface{}
}

type RaftState int

const (
	Leader    RaftState = 0
	Candidate RaftState = 1
	Follower  RaftState = 2
)

// A Go object implementing a single Raft peer.
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *Persister          // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]
	dead      int32               // set by Kill()

	// Your data here (2A, 2B, 2C).
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.
	state RaftState

	currentTerm int
	votedFor    int // when currentTerm increase, init votedFor to rf.me
	log         []Entry

	commitIndex int
	lastApplied int

	applyCh chan ApplyMsg

	nextIndex  []int
	matchIndex []int

	lastReset       time.Time
	electionTimeout time.Duration
}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {

	var term int
	var isleader bool
	// Your code here (2A).
	rf.mu.Lock()
	term = rf.currentTerm
	isleader = rf.state == Leader
	rf.mu.Unlock()
	fmt.Printf("[GetState()] raftId: %d, term: %d, rf.State = %d\n", rf.me, term, rf.state)
	return term, isleader
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
func (rf *Raft) persist() {
	// Your code here (2C).
	// Example:
	// w := new(bytes.Buffer)
	// e := labgob.NewEncoder(w)
	// e.Encode(rf.xxx)
	// e.Encode(rf.yyy)
	// data := w.Bytes()
	// rf.persister.SaveRaftState(data)
}

// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	if data == nil || len(data) < 1 { // bootstrap without any state?
		return
	}
	// Your code here (2C).
	// Example:
	// r := bytes.NewBuffer(data)
	// d := labgob.NewDecoder(r)
	// var xxx
	// var yyy
	// if d.Decode(&xxx) != nil ||
	//    d.Decode(&yyy) != nil {
	//   error...
	// } else {
	//   rf.xxx = xxx
	//   rf.yyy = yyy
	// }
}

func (rf *Raft) ticker() {
	for !rf.killed() {
		rf.mu.Lock()
		escapeTime := time.Since(rf.lastReset)
		electionTimeout := rf.electionTimeout
		state := rf.state
		rf.mu.Unlock()

		if state != Leader && escapeTime > electionTimeout {
			rf.startElection()
		}

		if state == Leader {
			rf.broadcastHeartbeat()
		}
		time.Sleep(40 * time.Millisecond)
	}
}

// StartElection
func (rf *Raft) startElection() {
	rf.mu.Lock()
	rf.currentTerm += 1
	rf.votedFor = rf.me
	currentTerm := rf.currentTerm
	rf.state = Candidate
	rf.electionTimeout = time.Duration(rand.Intn(150)+150) * time.Millisecond
	electionTimeout := rf.electionTimeout
	rf.lastReset = time.Now()
	lastLogTerm := rf.log[len(rf.log)-1].Term
	lastLogIndex := len(rf.log) - 1
	nPeers := len(rf.peers)
	rf.mu.Unlock()
	// request for vote RPC
	fmt.Printf("---start election, raftId: %d---\n", rf.me)

	voteChan := make(chan RequestVoteReply, nPeers-1)

	// collect vote result
	for i := 0; i < nPeers; i++ {
		if i == rf.me {
			continue
		}
		go func(server int) {
			args := RequestVoteArgs{
				Term:         currentTerm,
				CandidateId:  rf.me,
				LastLogTerm:  lastLogTerm,
				LastLogIndex: lastLogIndex,
			}
			reply := RequestVoteReply{}

			ok := rf.sendRequestVote(server, &args, &reply)
			if ok {
				voteChan <- reply
			} else {
				fmt.Printf("RPC RequestVote Failed!!!\n")
			}
		}(i)
	}

	timeout := time.After(electionTimeout)
	votes := 1
	needed := nPeers/2 + 1
	for votes < needed {
		select {
		case result := <-voteChan:
			if result.VoteGranted {
				votes++
				if votes >= needed && rf.state == Candidate {
					// rf become leader
					rf.mu.Lock()
					rf.state = Leader
					// init when become leader
					rf.nextIndex = make([]int, nPeers)
					index := len(rf.log)
					for i := 0; i < nPeers; i++ {
						rf.nextIndex[i] = index
					}
					rf.matchIndex = make([]int, nPeers)
					rf.mu.Unlock()
					fmt.Printf("====raftId: %d become new Leader!!!====\n", rf.me)
					// send a fast heartbeat to info other servers
					rf.broadcastHeartbeat()
					return
				}
			} else if result.Term > currentTerm {
				rf.mu.Lock()
				if result.Term > rf.currentTerm {
					rf.currentTerm = result.Term
					rf.state = Follower
					rf.votedFor = -1
				}
				rf.mu.Unlock()
				break
			}
		case <-timeout:
			return
		}
	}
}

func (rf *Raft) broadcastHeartbeat() {
	rf.mu.Lock()
	if rf.state != Leader {
		rf.mu.Unlock()
		return
	}
	currentTerm := rf.currentTerm
	leaderId := rf.me
	commitIndex := rf.commitIndex
	nPeers := len(rf.peers)
	log := rf.log
	nextIndex := rf.nextIndex
	rf.mu.Unlock()
	// leader send a single fast heartbeat
	for server := 0; server < nPeers; server++ {
		if server == rf.me {
			continue
		}

		prevLogIndex := nextIndex[server] - 1
		prevLogTerm := 0
		if prevLogIndex >= 0 {
			prevLogTerm = log[prevLogIndex].Term
		}

		entries := log[nextIndex[server]:]
		args := AppendEntriesArgs{
			Term:         currentTerm,
			LeaderId:     leaderId,
			PrevLogIndex: prevLogIndex,
			PrevLogTerm:  prevLogTerm,
			LeaderCommit: commitIndex,
			Entries:      entries,
		}

		go func(server int, args AppendEntriesArgs) {
			reply := AppendEntriesReply{}
			ok := rf.sendAppendEntries(server, &args, &reply)
			if !ok {
				return
			}

			success := reply.Success
			term := reply.Term

			rf.mu.Lock()
			if !success {
				if term > args.Term {
					rf.currentTerm = term
					rf.state = Follower
					rf.votedFor = -1
				} else {
					// decrease and retry
					if rf.nextIndex[server] > 1 {
						rf.nextIndex[server]--
					}
				}
				rf.mu.Unlock()
			} else {
				// If successful: update nextIndex and matchIndex for follower
				rf.matchIndex[server] = args.PrevLogIndex + len(args.Entries)
				rf.nextIndex[server] = rf.matchIndex[server] + 1
				// check if commited
				rf.updateCommitIndex()
				rf.mu.Unlock()

			}
		}(server, args)
	}
}

func (rf *Raft) updateCommitIndex() {
	nPeers := len(rf.peers)

	for N := len(rf.log) - 1; N > rf.commitIndex && rf.log[N].Term == rf.currentTerm; N-- {
		count := 1
		for i := 0; i < nPeers; i++ {
			if i != rf.me && rf.matchIndex[i] >= N {
				count++
			}
			if count > nPeers/2 {
				if rf.commitIndex < N {
					rf.commitIndex = N
				}
				return
			}
		}
	}
}

type AppendEntriesArgs struct {
	// Your data here (2A, 2B).
	Term         int
	LeaderId     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []Entry
	LeaderCommit int
}

type AppendEntriesReply struct {
	// Your data here (2A).
	Term    int
	Success bool
}

// recieve appendEntries or heartbeat
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	// Your code here (2A, 2B).
	// rf.mu.Lock()
	// if args.Term < rf.currentTerm {
	// 	reply.Success = false
	// 	reply.Term = rf.currentTerm
	// 	rf.mu.Unlock()
	// 	return
	// } else if rf.state == Candidate && args.Term >= rf.currentTerm {
	// 	reply.Success = true
	// 	rf.currentTerm = args.Term
	// 	rf.votedFor = -1
	// 	rf.state = Follower
	// } else {
	// 	if len(args.Entries) == 0 {
	// 		reply.Success = true
	// 	} else {
	// 		if args.PrevLogIndex >= len(rf.log) || rf.log[args.PrevLogIndex].Term != args.PrevLogTerm {
	// 			reply.Success = false
	// 		} else {
	// 			rf.log = rf.log[:args.PrevLogIndex+1]
	// 			rf.log = append(rf.log, args.Entries...)
	// 			reply.Success = true
	// 			fmt.Printf("[AppendEntries()] rfId : %d append entry, %v\n", rf.me, args.Entries)
	// 		}
	// 	}
	// 	if args.Term > rf.currentTerm {
	// 		rf.currentTerm = args.Term
	// 		rf.state = Follower
	// 		rf.votedFor = -1
	// 	}
	// }
	// rf.lastReset = time.Now()
	// if args.LeaderCommit > rf.commitIndex {
	// 	rf.commitIndex = min(args.LeaderCommit, len(rf.log)-1)
	// }

	// rf.mu.Unlock()
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm

	// 1.term 检查
	if args.Term < rf.currentTerm {
		reply.Success = false
		return
	}
	// 2.更新任期 & 转 follower
	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
		rf.state = Follower
	}

	rf.lastReset = time.Now()

	// 3.日志一致性检查
	if args.PrevLogIndex >= len(rf.log) ||
		rf.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		reply.Success = false
		return
	}
	// 4.截断 + append
	rf.log = rf.log[:args.PrevLogIndex+1]
	rf.log = append(rf.log, args.Entries...)

	reply.Success = true
	fmt.Printf("[AppendEntries()] rfId : %d append entry, %v\n", rf.me, args.Entries)

	// 5.只有成功后，才能更新 commitIndex
	if args.LeaderCommit > rf.commitIndex {
		rf.commitIndex = min(args.LeaderCommit, len(rf.log)-1)
	}
}

func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	ok := rf.peers[server].Call("Raft.AppendEntries", args, reply)
	return ok
}

// example RequestVote RPC arguments structure.
// field names must start with capital letters!
type RequestVoteArgs struct {
	// Your data here (2A, 2B).
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
}

// example RequestVote RPC reply structure.
// field names must start with capital letters!
type RequestVoteReply struct {
	// Your data here (2A).
	Term        int
	VoteGranted bool
}

// example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (2A, 2B).
	rf.mu.Lock()
	isUpToDate := rf.isUpToDate(args.LastLogTerm, args.LastLogIndex)
	if args.Term < rf.currentTerm {
		reply.VoteGranted = false
		reply.Term = rf.currentTerm
	} else if !isUpToDate {
		reply.VoteGranted = false
	} else if args.Term == rf.currentTerm {
		if rf.votedFor == -1 {
			reply.VoteGranted = true
			rf.votedFor = args.CandidateId
		}
	} else {
		reply.VoteGranted = true
		rf.currentTerm = args.Term
		rf.votedFor = args.CandidateId
		rf.state = Follower
	}
	fmt.Printf("---【Voting term: %d】, current rf: %d, voteFor: %d\n", rf.currentTerm, rf.me, rf.votedFor)
	rf.mu.Unlock()
}

func (rf *Raft) isUpToDate(candidateLastTerm int, candidateLastIndex int) bool {
	myLastTerm := rf.log[len(rf.log)-1].Term
	myLastIndex := len(rf.log) - 1

	if myLastTerm != candidateLastTerm {
		return candidateLastTerm > myLastTerm
	}
	return candidateLastIndex >= myLastIndex
}

// example code to send a RequestVote RPC to a server.
// server is the index of the target server in rf.peers[].
// expects RPC arguments in args.
// fills in *reply with RPC reply, so caller should
// pass &reply.
// the types of the args and reply passed to Call() must be
// the same as the types of the arguments declared in the
// handler function (including whether they are pointers).
//
// The labrpc package simulates a lossy network, in which servers
// may be unreachable, and in which requests and replies may be lost.
// Call() sends a request and waits for a reply. If a reply arrives
// within a timeout interval, Call() returns true; otherwise
// Call() returns false. Thus Call() may not return for a while.
// A false return can be caused by a dead server, a live server that
// can't be reached, a lost request, or a lost reply.
//
// Call() is guaranteed to return (perhaps after a delay) *except* if the
// handler function on the server side does not return.  Thus there
// is no need to implement your own timeouts around Call().
//
// look at the comments in ../labrpc/labrpc.go for more details.
//
// if you're having trouble getting RPC to work, check that you've
// capitalized all field names in structs passed over RPC, and
// that the caller passes the address of the reply struct with &, not
// the struct itself.
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}

// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately. there is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election. even if the Raft instance has been killed,
// this function should return gracefully.
//
// the first return value is the index that the command will appear at
// if it's ever committed. the second return value is the current
// term. the third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	rf.mu.Lock()
	index := len(rf.log)
	term := rf.currentTerm
	isLeader := rf.state == Leader

	// Your code here (2B).
	if !isLeader {
		rf.mu.Unlock()
		return index, term, false
	}
	// append log entries
	entry := Entry{
		Term:    term,
		Command: command,
	}
	rf.log = append(rf.log, entry)
	rf.mu.Unlock()
	rf.broadcastHeartbeat()
	fmt.Printf("[Start()] raftId(Leader): %d append a new log entry...\n", rf.me)

	return index, term, isLeader
}

// the tester doesn't halt goroutines created by Raft after each test,
// but it does call the Kill() method. your code can use killed() to
// check whether Kill() has been called. the use of atomic avoids the
// need for a lock.
//
// the issue is that long-running goroutines use memory and may chew
// up CPU time, perhaps causing later tests to fail and generating
// confusing debug output. any goroutine with a long-running loop
// should call killed() to check whether it should stop.
func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.dead, 1)
	// Your code here, if desired.
}

func (rf *Raft) killed() bool {
	z := atomic.LoadInt32(&rf.dead)
	return z == 1
}

// the service or tester wants to create a Raft server. the ports
// of all the Raft servers (including this one) are in peers[]. this
// server's port is peers[me]. all the servers' peers[] arrays
// have the same order. persister is a place for this server to
// save its persistent state, and also initially holds the most
// recent saved state, if any. applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
func Make(peers []*labrpc.ClientEnd, me int,
	persister *Persister, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me

	rf.state = Follower
	rf.currentTerm = 0 // todo should be persistent state
	rf.votedFor = -1

	rf.commitIndex = 0
	rf.lastApplied = 0

	rf.applyCh = applyCh

	rf.log = make([]Entry, 1)
	rf.lastReset = time.Now()
	rf.electionTimeout = time.Duration(rand.Intn(150)+150) * time.Millisecond

	// Your initialization code here (2A, 2B, 2C).
	go rf.ticker()

	go func() {
		for !rf.killed() {
			rf.mu.Lock()
			for rf.lastApplied < rf.commitIndex {
				rf.lastApplied++
				msg := ApplyMsg{
					CommandValid: true,
					Command:      rf.log[rf.lastApplied].Command,
					CommandIndex: rf.lastApplied,
				}
				rf.mu.Unlock()
				rf.applyCh <- msg
				fmt.Printf("[ApplyCh] rfId: %d apply msg: %v\n", rf.me, msg)
				rf.mu.Lock()
			}
			rf.mu.Unlock()
			time.Sleep(10 * time.Millisecond)
		}
	}()

	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())

	return rf
}
