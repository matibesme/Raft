package raft

import (
	"math/rand"
	"time"
)

// example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.VoteGranted = false
		return
	}

	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
	}

	reply.Term = rf.currentTerm

	upToDate := rf.isCandidateEligible(args.LastLogTerm, args.LastLogIndex)
	if (rf.votedFor == -1 || rf.votedFor == args.CandidateId) && upToDate {
		rf.votedFor = args.CandidateId
		reply.VoteGranted = true
		rf.resetElectionTimer()
		rf.persist()
		return
	}

	reply.VoteGranted = false
}

func (rf *Raft) becomeFollower(term int) {
	if term > rf.currentTerm {
		rf.currentTerm = term
		rf.votedFor = -1
		rf.persist()
	}
	rf.state = Follower
	rf.resetElectionTimer()
}

func (rf *Raft) isCandidateEligible(term int, index int) bool {
	lastTerm := rf.lastLogTerm()
	if term != lastTerm {
		return term > lastTerm
	}
	return index >= rf.lastLogIndex()
}

// The ticker go routine starts a new election if this peer hasn't received
// heartsbeats recently.
func (rf *Raft) ticker() {
	for rf.killed() == false {
		rf.mu.Lock()
		state := rf.state
		timeout := rf.electionTimeout
		lastReset := rf.lastElectionReset
		rf.mu.Unlock()

		if state == Leader {
			if time.Since(lastReset) >= heartbeatInterval {
				rf.replicateToAllFollowers()
			}
			time.Sleep(heartbeatInterval / 3)
			continue
		}

		if time.Since(lastReset) >= timeout {
			rf.startElection()
		}

		time.Sleep(15 * time.Millisecond)
	}
}

func (rf *Raft) startElection() {
	rf.mu.Lock()
	if rf.state == Leader {
		rf.mu.Unlock()
		return
	}
	rf.state = Candidate
	rf.currentTerm++
	term := rf.currentTerm
	lastLogIndex := rf.lastLogIndex()
	lastLogTerm := rf.lastLogTerm()
	rf.votedFor = rf.me
	rf.resetElectionTimer()
	votes := 1
	majority := len(rf.peers)/2 + 1
	rf.persist()
	rf.mu.Unlock()

	for server := range rf.peers {
		if server == rf.me {
			continue
		}
		go rf.requestVoteFromPeer(server, term, lastLogIndex, lastLogTerm, &votes, majority)
	}
}

func (rf *Raft) requestVoteFromPeer(server int, term int, lastLogIndex int, lastLogTerm int, votes *int, majority int) {
	args := &RequestVoteArgs{
		Term:         term,
		CandidateId:  rf.me,
		LastLogIndex: lastLogIndex,
		LastLogTerm:  lastLogTerm,
	}
	reply := &RequestVoteReply{}
	if !rf.sendRequestVote(server, args, reply) {
		return
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()

	if reply.Term > rf.currentTerm {
		rf.becomeFollower(reply.Term)
		return
	}
	if rf.currentTerm != term || rf.state != Candidate {
		return
	}

	if reply.VoteGranted {
		*votes = *votes + 1
		if *votes >= majority {
			rf.becomeLeader()
			go rf.replicateToAllFollowers()
		}
	}
}

func (rf *Raft) becomeLeader() {
	rf.state = Leader
	lastIndex := rf.lastLogIndex()
	rf.nextIndex = make([]int, len(rf.peers))
	rf.matchIndex = make([]int, len(rf.peers))
	for i := range rf.peers {
		rf.nextIndex[i] = lastIndex + 1
		if i == rf.me {
			rf.matchIndex[i] = lastIndex
		} else {
			rf.matchIndex[i] = 0
		}
	}
	rf.lastHeartbeatSent = time.Now().Add(-heartbeatInterval)
}

func (rf *Raft) resetElectionTimer() {
	rf.electionTimeout = rf.randomElectionTimeout()
	rf.lastElectionReset = time.Now()
}

func (rf *Raft) randomElectionTimeout() time.Duration {
	if rf.electionRandom == nil {
		rf.electionRandom = rand.New(rand.NewSource(time.Now().UnixNano()))
	}
	maxRandom := maxElectionTimeout - minElectionTimeout
	if maxRandom <= 0 {
		return minElectionTimeout
	}
	randomOffset := time.Duration(rf.electionRandom.Int63n(int64(maxRandom)))
	return minElectionTimeout + randomOffset
}
