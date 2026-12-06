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
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"bytes"

	"6.824/labgob"
	"6.824/labrpc"
)

// as each Raft peer becomes aware that successive log entries are
// committed, the peer should send an ApplyMsg to the service (or
// tester) on the same server, via the applyCh passed to Make(). set
// CommandValid to true to indicate that the ApplyMsg contains a newly
// committed log entry.
//
// in part 2D you'll want to send other kinds of messages (e.g.,
// snapshots) on the applyCh, but set CommandValid to false for these
// other uses.
type ApplyMsg struct {
	CommandValid bool
	Command      interface{}
	CommandIndex int

	// For 2D:
	SnapshotValid bool
	Snapshot      []byte
	SnapshotTerm  int
	SnapshotIndex int
}

// LogEntry represents a single log entry in the Raft log.
type LogEntry struct {
	Term    int         // Term when entry was received by leader
	Command interface{} // Command for state machine
}

// ServerState represents the state of a Raft server.
type ServerState int

const (
	follower  ServerState = iota // Follower state
	candidate                    // Candidate state
	leader                       // Leader state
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

	state ServerState // server state: follower, candidate, or leader

	// Persistent state on all servers:
	currentTerm int        // latest term server has seen (initialized to 0 on first boot, increases monotonically)
	votedFor    int        // candidateId that received vote in current term (or -1 if none)
	log         []LogEntry // log entries; each entry contains command for state machine, and term when entry was received by leader (first index is 1)

	// Volatile state on all servers:
	commitIndex int // index of highest log entry known to be committed (initialized to 0, increases monotonically)
	lastApplied int // index of highest log entry applied to state machine (initialized to 0, increases monotonically)

	// Volatile state on leaders:
	nextIndex  []int // for each server, index of the next log entry to send to that server (initialized to leader last log index + 1)
	matchIndex []int // for each server, index of highest log entry known to be replicated on server (initialized to 0, increases monotonically)

	// Snapshot state (2D):
	lastIncludedIndex int // Raft index of the last entry included in the snapshot (0 = no snapshot)
	lastIncludedTerm  int // term of the lastIncludedIndex entry

	// Election timer:
	lastHeartbeat time.Time // time of last heartbeat (or vote granted) received; used to detect election timeout

	// Channel to send committed log entries to the service (or tester).
	applyCh chan ApplyMsg

	// Pending snapshot to send to applyCh
	snapshotPending bool
	snapshotData    []byte
	snapshotIndex   int
	snapshotTerm    int
}

// lastRaftIndex returns the Raft index of the last log entry.
func (rf *Raft) lastRaftIndex() int {
	return rf.lastIncludedIndex + len(rf.log) - 1
}

// lastRaftTerm returns the term of the last log entry.
func (rf *Raft) lastRaftTerm() int {
	return rf.log[len(rf.log)-1].Term
}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {

	var term int
	var isleader bool
	// Your code here (2A).
	rf.mu.Lock()
	term = rf.currentTerm
	isleader = rf.state == leader
	rf.mu.Unlock()
	return term, isleader
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
func (rf *Raft) raftStateBytes() []byte {
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	e.Encode(rf.currentTerm)
	e.Encode(rf.votedFor)
	e.Encode(rf.log)
	e.Encode(rf.lastIncludedIndex)
	e.Encode(rf.lastIncludedTerm)
	return w.Bytes()
}

func (rf *Raft) persist() {
	// Your code here (2C).
	rf.persister.SaveRaftState(rf.raftStateBytes())
}

func (rf *Raft) persistWithSnapshot(snapshot []byte) {
	rf.persister.SaveStateAndSnapshot(rf.raftStateBytes(), snapshot)
}

// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	if len(data) < 1 { // bootstrap without any state?
		return
	}
	// Your code here (2C).
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)
	var currentTerm int
	var votedFor int
	var log []LogEntry
	var lastIncludedIndex int
	var lastIncludedTerm int
	if d.Decode(&currentTerm) != nil ||
		d.Decode(&votedFor) != nil ||
		d.Decode(&log) != nil ||
		d.Decode(&lastIncludedIndex) != nil ||
		d.Decode(&lastIncludedTerm) != nil {
		return
	} else {
		rf.currentTerm = currentTerm
		rf.votedFor = votedFor
		rf.log = log
		rf.lastIncludedIndex = lastIncludedIndex
		rf.lastIncludedTerm = lastIncludedTerm
	}
}

// A service wants to switch to snapshot.  Only do so if Raft hasn't
// have more recent info since it communicate the snapshot on applyCh.
func (rf *Raft) CondInstallSnapshot(lastIncludedTerm int, lastIncludedIndex int, snapshot []byte) bool {

	// Your code here (2C).

	return true
}

// the service says it has created a snapshot that has
// all info up to and including index. this means the
// service no longer needs the log through (and including)
// that index. Raft should now trim its log as much as possible.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	// Your code here (2D).
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if index <= rf.lastIncludedIndex {
		return // ya fue snapshotteado
	}

	sliceIdx := index - rf.lastIncludedIndex
	// la entrada en sliceIdx se convierte en el nuevo centinela (log[0])
	// su Term pasa a ser el nuevo lastIncludedTerm
	rf.lastIncludedTerm = rf.log[sliceIdx].Term
	rf.log = rf.log[sliceIdx:]
	rf.lastIncludedIndex = index

	if rf.commitIndex < index {
		rf.commitIndex = index
	}
	if rf.lastApplied < index {
		rf.lastApplied = index
	}

	rf.persistWithSnapshot(snapshot)
}

// example RequestVote RPC arguments structure.
// field names must start with capital letters!
type RequestVoteArgs struct {
	// Your data here (2A, 2B).
	Term         int // candidate’s term
	CandidateId  int // candidate requesting vote
	LastLogIndex int // index of candidate’s last log entry
	LastLogTerm  int // term of candidate’s last log entry
}

// example RequestVote RPC reply structure.
// field names must start with capital letters!
type RequestVoteReply struct {
	// Your data here (2A).
	Term        int  // currentTerm, for candidate to update itself
	VoteGranted bool // true means candidate received vote
}

// example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (2A, 2B).
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// Rule for all servers: If RPC request or response contains term T > currentTerm: set currentTerm = T, convert to follower
	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.state = follower
		rf.votedFor = -1
		rf.persist()
	}

	reply.Term = rf.currentTerm

	// Reply false if term < currentTerm
	if args.Term < rf.currentTerm {
		reply.VoteGranted = false
		return
	}

	// If votedFor is null or candidateId, and candidate’s log is at least as up-to-date as receiver’s log, grant vote
	if (rf.votedFor == -1 || rf.votedFor == args.CandidateId) && rf.isCandidateLogUpToDate(args.LastLogIndex, args.LastLogTerm) {
		rf.votedFor = args.CandidateId
		rf.persist()
		reply.VoteGranted = true
		rf.lastHeartbeat = time.Now() // Reset election timer on granting vote
	} else {
		reply.VoteGranted = false
	}
}

// Helper function to determine if candidate's log is at least as up-to-date as receiver's log
func (rf *Raft) isCandidateLogUpToDate(candidateLastLogIndex int, candidateLastLogTerm int) bool {
	lastLogIndex := rf.lastRaftIndex()
	lastLogTerm := rf.lastRaftTerm()

	if candidateLastLogTerm > lastLogTerm {
		return true
	} else if candidateLastLogTerm < lastLogTerm {
		return false
	} else {
		return candidateLastLogIndex >= lastLogIndex
	}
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

// AppendEntries RPC arguments structure.
type AppendEntriesArgs struct {
	Term         int        // leader’s term
	LeaderId     int        // so followers can redirect clients
	PrevLogIndex int        // index of log entry immediately preceding new ones
	PrevLogTerm  int        // term of prevLogIndex entry
	Entries      []LogEntry // log entries to store (empty for heartbeat; may send more than one for efficiency)
	LeaderCommit int        // leader’s commitIndex
}

// AppendEntries RPC reply structure.
type AppendEntriesReply struct {
	Term    int  // currentTerm, for leader to update itself
	Success bool // true if follower contained entry matching prevLogIndex and prevLogTerm

	// para optimizacion:
	XTerm  int // term en la entrada conflictiva en el log del follower (o -1 si no hay tal entrada -> el log del follower es mas corto que prevLogIndex)
	XIndex int // indice de la primera entrada con ese term (si existe)
	XLen   int // longitud del log del follower
}

// AppendEntries RPC handler.
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// Rule for all servers: If RPC request or response contains term T > currentTerm: set currentTerm = T, convert to follower
	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.state = follower
		rf.votedFor = -1
		rf.persist()
	}

	reply.Term = rf.currentTerm
	reply.Success = false

	// Reply false if term < currentTerm
	if args.Term < rf.currentTerm {
		return
	}

	// Reset election timer on receiving valid AppendEntries RPC
	rf.lastHeartbeat = time.Now()
	rf.state = follower

	// Reply false if log doesn’t contain an entry at prevLogIndex whose term matches prevLogTerm
	// esto garantiza que el log del follower es consistente con el del lider hasta prevLogIndex
	if args.PrevLogIndex > rf.lastRaftIndex() {
		// Caso 3: el log del follower es demasiado corto
		reply.XTerm = -1
		reply.XLen = rf.lastRaftIndex() + 1
		return
	}
	if rf.log[args.PrevLogIndex-rf.lastIncludedIndex].Term != args.PrevLogTerm {
		// Casos 1/2: hay una entrada conflictiva -> se informa el term y el primer indice con ese term
		reply.XTerm = rf.log[args.PrevLogIndex-rf.lastIncludedIndex].Term
		xIndex := args.PrevLogIndex
		for xIndex > rf.lastIncludedIndex+1 && rf.log[xIndex-1-rf.lastIncludedIndex].Term == reply.XTerm {
			xIndex--
		}
		reply.XIndex = xIndex
		reply.XLen = rf.lastRaftIndex() + 1
		return
	}

	// If an existing entry conflicts with a new one (same index but different terms),
	// delete the existing entry and all that follow it
	// recorro las nuevas entradas y las comparo con las del log para ver si hay conflicto
	for i, entry := range args.Entries {
		idx := args.PrevLogIndex + 1 + i // indice Raft
		if idx <= rf.lastRaftIndex() {
			if rf.log[idx-rf.lastIncludedIndex].Term != entry.Term {
				// CONFLICTO: la entrada en idx tiene un term distinto
				// borro todo desde idx en adelante y appendeo las nuevas entradas a partir de ahi
				rf.log = rf.log[:idx-rf.lastIncludedIndex]
				rf.log = append(rf.log, args.Entries[i:]...)
				break
			}
			// esta entrada ya esta en nuestro log, se ignora y seguimos comparando las siguientes
		} else {
			// el log es mas corto que lo que el lider nos manda, se appendean todas directo
			rf.log = append(rf.log, args.Entries[i:]...)
			break
		}
	}

	rf.persist()

	// If leaderCommit > commitIndex, set commitIndex = min(leaderCommit, index of last new entry)
	if args.LeaderCommit > rf.commitIndex {
		lastNewIndex := args.PrevLogIndex + len(args.Entries)
		if args.LeaderCommit < lastNewIndex {
			rf.commitIndex = args.LeaderCommit
		} else {
			rf.commitIndex = lastNewIndex
		}
	}

	reply.Success = true
}

func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	ok := rf.peers[server].Call("Raft.AppendEntries", args, reply)
	return ok
}

// InstallSnapshot RPC arguments structure.
type InstallSnapshotArgs struct {
	Term              int    // leader's term
	LeaderId          int    // so follower can redirect clients
	LastIncludedIndex int    // the snapshot replaces all entries up through and including this index
	LastIncludedTerm  int    // term of lastIncludedIndex
	Data              []byte // raw snapshot bytes
}

// InstallSnapshot RPC reply structure.
type InstallSnapshotReply struct {
	Term int // currentTerm, for leader to update itself
}

// InstallSnapshot RPC handler.
func (rf *Raft) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.state = follower
		rf.votedFor = -1
		rf.persist()
	}

	reply.Term = rf.currentTerm

	if args.Term < rf.currentTerm {
		return
	}

	rf.lastHeartbeat = time.Now()
	rf.state = follower

	if args.LastIncludedIndex <= rf.lastIncludedIndex {
		return // ya tenemos este snapshot o uno mas reciente
	}

	// recortar o reemplazar el log
	if args.LastIncludedIndex <= rf.lastRaftIndex() {
		// el snapshot cubre parte del log
		sliceIdx := args.LastIncludedIndex - rf.lastIncludedIndex
		rf.log = rf.log[sliceIdx:]
	} else {
		// el snapshot va mas alla del log, se reemplaza todo
		rf.log = []LogEntry{{Term: args.LastIncludedTerm}}
	}
	rf.log[0].Term = args.LastIncludedTerm // centinela siempre refleja el ultimo snapshot

	rf.lastIncludedIndex = args.LastIncludedIndex
	rf.lastIncludedTerm = args.LastIncludedTerm

	if rf.commitIndex < args.LastIncludedIndex {
		rf.commitIndex = args.LastIncludedIndex
	}

	// marcar snapshot pendiente para que applyToService lo envie al servicio
	rf.snapshotPending = true
	rf.snapshotData = args.Data
	rf.snapshotIndex = args.LastIncludedIndex
	rf.snapshotTerm = args.LastIncludedTerm

	rf.persistWithSnapshot(args.Data)
}

func (rf *Raft) sendInstallSnapshot(server int, args *InstallSnapshotArgs, reply *InstallSnapshotReply) bool {
	ok := rf.peers[server].Call("Raft.InstallSnapshot", args, reply)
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
	index := -1
	term := -1
	isLeader := true

	// Your code here (2B).
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.state != leader {
		isLeader = false
		return index, term, isLeader
	}

	// se agrega el comando al log del lider
	rf.log = append(rf.log, LogEntry{
		Term:    rf.currentTerm,
		Command: command,
	})
	rf.persist()
	index = rf.lastRaftIndex() // indice Raft real de la nueva entrada (no el slice index)
	term = rf.currentTerm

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

// The ticker go routine starts a new election if this peer hasn't received
// heartsbeats recently.
func (rf *Raft) ticker() {
	for rf.killed() == false {

		// Your code here to check if a leader election should
		// be started and to randomize sleeping time using
		// time.Sleep().
		timeout := time.Duration(rand.Intn(300)+200) * time.Millisecond
		time.Sleep(timeout)

		rf.mu.Lock()
		if rf.state != leader && time.Since(rf.lastHeartbeat) >= timeout {
			go rf.startElection()
		}
		rf.mu.Unlock()
	}
}

// startElection transitions this server to candidate state and sends RequestVote RPCs to all peers
// Called by ticker() when the election timeout expires
func (rf *Raft) startElection() {
	rf.mu.Lock()

	rf.state = candidate
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.lastHeartbeat = time.Now()
	rf.persist()

	term := rf.currentTerm
	lastLogIndex := rf.lastRaftIndex()
	lastLogTerm := rf.lastRaftTerm()

	rf.mu.Unlock()

	votes := 1

	for i := range rf.peers {
		if i == rf.me {
			continue
		}
		// send all RequestVote RPCs in parallel
		go func(server int) {
			args := &RequestVoteArgs{
				Term:         term,
				CandidateId:  rf.me,
				LastLogIndex: lastLogIndex,
				LastLogTerm:  lastLogTerm,
			}
			reply := &RequestVoteReply{}

			if rf.sendRequestVote(server, args, reply) {
				rf.mu.Lock()
				defer rf.mu.Unlock()

				if reply.Term > rf.currentTerm {
					rf.currentTerm = reply.Term
					rf.state = follower
					rf.votedFor = -1
					rf.persist()
					return
				}

				// only count votes for the current term and candidate
				if rf.state != candidate || rf.currentTerm != term {
					return
				}

				if reply.VoteGranted {
					votes++
					// majority rule
					if votes > len(rf.peers)/2 {
						rf.becomeLeader()
					}
				}
			}
		}(i)
	}
}

// becomeLeader transitions this server to leader state and initializes leader-specific volatile state
func (rf *Raft) becomeLeader() {
	rf.state = leader

	// nextIndex[i] -> indice del proximo entry a enviarle al peer i (se inicializa en len(log))
	// matchIndex[i] -> indice mas alto del log confirmado como replicado en el peer i (se inicializa en 0)

	for i := range rf.peers {
		rf.nextIndex[i] = rf.lastRaftIndex() + 1
		rf.matchIndex[i] = 0
	}

	// send heartbeats to establish leadership and prevent new elections
	go rf.sendHeartbeats()
}

// sendHeartbeats sends AppendEntries RPCs to all peers
func (rf *Raft) sendHeartbeats() {
	rf.mu.Lock()
	if rf.state != leader {
		rf.mu.Unlock()
		return
	}
	rf.mu.Unlock()

	for i := range rf.peers {
		if i == rf.me {
			continue
		}
		go func(server int) {
			rf.mu.Lock()
			if rf.state != leader {
				rf.mu.Unlock()
				return
			}
			term := rf.currentTerm
			nextIdx := rf.nextIndex[server]
			if nextIdx <= rf.lastIncludedIndex {
				// el follower esta tan atrasado que no tiene las entradas que necesita:
				// se le manda el snapshot completo para que pueda ponerse al dia
				snapArgs := &InstallSnapshotArgs{
					Term:              term,
					LeaderId:          rf.me,
					LastIncludedIndex: rf.lastIncludedIndex,
					LastIncludedTerm:  rf.lastIncludedTerm,
					Data:              rf.persister.ReadSnapshot(),
				}
				rf.mu.Unlock()

				snapReply := &InstallSnapshotReply{}
				if rf.sendInstallSnapshot(server, snapArgs, snapReply) {
					rf.mu.Lock()
					defer rf.mu.Unlock()

					if snapReply.Term > rf.currentTerm {
						rf.currentTerm = snapReply.Term
						rf.state = follower
						rf.votedFor = -1
						rf.persist()
						return
					}

					if rf.state != leader || rf.currentTerm != term {
						return
					}

					// el follower instalo el snapshot -> se avanza nextIndex y matchIndex
					newNext := snapArgs.LastIncludedIndex + 1
					if newNext > rf.nextIndex[server] {
						rf.nextIndex[server] = newNext
						rf.matchIndex[server] = snapArgs.LastIncludedIndex
					}
				}
				return
			}
			prevLogIndex := nextIdx - 1
			prevLogTerm := rf.log[prevLogIndex-rf.lastIncludedIndex].Term
			entries := make([]LogEntry, len(rf.log[nextIdx-rf.lastIncludedIndex:]))
			copy(entries, rf.log[nextIdx-rf.lastIncludedIndex:])
			leaderCommit := rf.commitIndex
			rf.mu.Unlock()

			args := &AppendEntriesArgs{
				Term:         term,
				LeaderId:     rf.me,
				PrevLogIndex: prevLogIndex,
				PrevLogTerm:  prevLogTerm,
				Entries:      entries,
				LeaderCommit: leaderCommit,
			}
			reply := &AppendEntriesReply{}

			if rf.sendAppendEntries(server, args, reply) {
				rf.mu.Lock()
				defer rf.mu.Unlock()

				if reply.Term > rf.currentTerm {
					rf.currentTerm = reply.Term
					rf.state = follower
					rf.votedFor = -1
					rf.persist()
					return
				}

				// solo se procesan respuestas del term actual y si seguimos siendo lider
				if rf.state != leader || rf.currentTerm != term {
					return
				}

				if reply.Success {
					// si el follower acepto, se actualizan nextIndex y matchIndex para ese follower
					// nextIndex[server] = primer indice que el peer aún no tiene
					// matchIndex[server] = ultimo indice que sabemos que ya tiene
					newNextIndex := nextIdx + len(entries)
					if newNextIndex > rf.nextIndex[server] {
						rf.nextIndex[server] = newNextIndex
						rf.matchIndex[server] = newNextIndex - 1
					}
					rf.maybeAdvanceCommitIndex()
				} else {
					// para optimizacion: saltar nextIndex varios pasos en vez de decrementar de a uno
					if reply.XTerm == -1 {
						// Caso 3: log del follower demasiado corto -> salto directo a la longitud del log del follower
						rf.nextIndex[server] = reply.XLen
					} else {
						// busco la ultima entrada del lider con XTerm (lastWithXTerm es slice index)
						lastWithXTerm := -1
						for i := len(rf.log) - 1; i >= 0; i-- {
							if rf.log[i].Term == reply.XTerm {
								lastWithXTerm = i
								break
							}
						}
						if lastWithXTerm != -1 {
							// Caso 2: el lider tiene XTerm -> salto a la ultima entrada con ese term
							// convertir slice index a Raft index
							rf.nextIndex[server] = rf.lastIncludedIndex + lastWithXTerm + 1
						} else {
							// Caso 1: el lider no tiene XTerm -> salto al primer indice del follower con ese term para
							// descartar todo lo que el follower tiene a partir de ese indice
							rf.nextIndex[server] = reply.XIndex
						}
					}
					if rf.nextIndex[server] < 1 {
						rf.nextIndex[server] = 1
					}
				}
			}
		}(i)
	}
}

// leaderHeartbeatLoop runs in a background goroutine and sends heartbeats every 100ms while leader
func (rf *Raft) leaderHeartbeatLoop() {
	for rf.killed() == false {
		rf.sendHeartbeats()
		time.Sleep(100 * time.Millisecond)
	}
}

// maybeAdvanceCommitIndex checks if the leader can advance its commitIndex
// Debe llamarse con rf.mu tomado
// If there exists an N such that N > commitIndex, a majority of matchIndex[i] ≥ N,
// and log[N].term == currentTerm: set commitIndex = N
func (rf *Raft) maybeAdvanceCommitIndex() {
	for n := rf.lastRaftIndex(); n > rf.commitIndex; n-- {
		// solo se pueden commitear entradas del term actual
		if rf.log[n-rf.lastIncludedIndex].Term != rf.currentTerm {
			continue
		}
		count := 1
		for i := range rf.peers {
			if i != rf.me && rf.matchIndex[i] >= n {
				count++
			}
		}
		if count > len(rf.peers)/2 {
			rf.commitIndex = n
			break
		}
	}
}

// applyToService runs in a background goroutine and sends committed log entries to applyCh
func (rf *Raft) applyToService() {
	for rf.killed() == false {
		rf.mu.Lock()
		var msgs []ApplyMsg
		if rf.snapshotPending {
			msgs = append(msgs, ApplyMsg{
				SnapshotValid: true,
				Snapshot:      rf.snapshotData,
				SnapshotTerm:  rf.snapshotTerm,
				SnapshotIndex: rf.snapshotIndex,
			})
			rf.lastApplied = rf.snapshotIndex
			rf.snapshotPending = false
			rf.snapshotData = nil
		} else {
			for rf.lastApplied < rf.commitIndex {
				rf.lastApplied++
				msgs = append(msgs, ApplyMsg{
					CommandValid: true,
					Command:      rf.log[rf.lastApplied-rf.lastIncludedIndex].Command,
					CommandIndex: rf.lastApplied,
				})
			}
		}
		rf.mu.Unlock()

		// se envian los mensajes fuera del lock para evitar bloquear el canal
		for _, msg := range msgs {
			rf.applyCh <- msg
		}

		time.Sleep(10 * time.Millisecond)
	}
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

	// Your initialization code here (2A, 2B, 2C).
	rf.currentTerm = 0
	rf.votedFor = -1
	rf.state = follower
	rf.log = make([]LogEntry, 1) // log starts at index 1
	rf.commitIndex = 0
	rf.lastApplied = 0
	rf.nextIndex = make([]int, len(peers))
	rf.matchIndex = make([]int, len(peers))
	rf.lastIncludedIndex = 0
	rf.lastIncludedTerm = 0
	rf.lastHeartbeat = time.Now()
	rf.applyCh = applyCh

	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())
	// commitIndex y lastApplied deben ser al menos lastIncludedIndex al reiniciar
	if rf.commitIndex < rf.lastIncludedIndex {
		rf.commitIndex = rf.lastIncludedIndex
	}
	if rf.lastApplied < rf.lastIncludedIndex {
		rf.lastApplied = rf.lastIncludedIndex
	}

	// start ticker goroutine to start elections
	go rf.ticker()
	// start heartbeat goroutine for when this server becomes leader
	go rf.leaderHeartbeatLoop()
	// start apply loop to send committed entries to the service
	go rf.applyToService()

	return rf
}
