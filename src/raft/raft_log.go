package raft

import "time"

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Success = false
	reply.Term = rf.currentTerm

	if args.Term < rf.currentTerm {
		return
	}

	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
	} else {
		rf.state = Follower
	}

	rf.resetElectionTimer()
	reply.Term = rf.currentTerm

	// check if prev log index and term match
	if args.PrevLogIndex < rf.lastIncludedIndex {
		return
	}
	if args.PrevLogIndex > rf.lastLogIndex() {
		return
	}

	if rf.termAt(args.PrevLogIndex) != args.PrevLogTerm {
		return
	}
	// prev log index and term match, append new entries
	insertIndex := args.PrevLogIndex + 1
	for i, entry := range args.Entries {
		logIndex := insertIndex + i
		logPosition := rf.logPosition(logIndex)
		// if log index is beyond current log, append new entrys
		if logPosition >= len(rf.log) {
			rf.log = append(rf.log, args.Entries[i:]...)
			rf.persist()
			break
		}
		// if log index is within current log but term doesn't match, delete existing entry and append new entrys
		if rf.log[logPosition].Term != entry.Term {
			// delete existings entries from log index and append new entrys
			newLog := make([]LogEntry, logPosition, logPosition+len(args.Entries[i:]))
			copy(newLog, rf.log[:logPosition])
			rf.log = append(newLog, args.Entries[i:]...)
			rf.persist()
			break
		}
	}

	lastNewEntryIndex := args.PrevLogIndex
	if len(args.Entries) > 0 {
		lastNewEntryIndex = args.PrevLogIndex + len(args.Entries)
	}
	// update commit index with leader commit index, but not beyond last new entry index
	if args.LeaderCommit > rf.commitIndex {
		rf.commitIndex = min(args.LeaderCommit, lastNewEntryIndex)
	}

	reply.Success = true
}

func (rf *Raft) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	rf.mu.Lock()
	if !rf.validateInstallSnapshotTerm(args, reply) {
		rf.mu.Unlock()
		return
	}

	if args.LastIncludedIndex <= rf.lastIncludedIndex {
		rf.mu.Unlock()
		return
	}

	rf.compactLogToSnapshot(args)
	rf.lastIncludedIndex = args.LastIncludedIndex
	rf.lastIncludedTerm = args.LastIncludedTerm
	rf.snapshot = append([]byte(nil), args.Data...)
	rf.advanceSnapshotIndexes()
	rf.saveStateAndSnapshot()

	snapshotMsg := rf.buildSnapshotApplyMsg(args)
	rf.mu.Unlock()

	rf.applyCh <- snapshotMsg
}

func (rf *Raft) validateInstallSnapshotTerm(args *InstallSnapshotArgs, reply *InstallSnapshotReply) bool {
	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		return false
	}

	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
	} else {
		rf.state = Follower
		rf.resetElectionTimer()
	}
	reply.Term = rf.currentTerm
	return true
}

func (rf *Raft) compactLogToSnapshot(args *InstallSnapshotArgs) {
	if args.LastIncludedIndex < rf.lastLogIndex() && rf.termAt(args.LastIncludedIndex) == args.LastIncludedTerm {
		suffix := append([]LogEntry(nil), rf.log[rf.logPosition(args.LastIncludedIndex+1):]...)
		rf.log = append([]LogEntry{{Term: args.LastIncludedTerm}}, suffix...)
	} else {
		rf.log = []LogEntry{{Term: args.LastIncludedTerm}}
	}
}

func (rf *Raft) advanceSnapshotIndexes() {
	if rf.commitIndex < rf.lastIncludedIndex {
		rf.commitIndex = rf.lastIncludedIndex
	}
	if rf.lastApplied < rf.lastIncludedIndex {
		rf.lastApplied = rf.lastIncludedIndex
	}
}

func (rf *Raft) buildSnapshotApplyMsg(args *InstallSnapshotArgs) ApplyMsg {
	return ApplyMsg{
		SnapshotValid: true,
		Snapshot:      append([]byte(nil), args.Data...),
		SnapshotTerm:  args.LastIncludedTerm,
		SnapshotIndex: args.LastIncludedIndex,
	}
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
	// Your code here (2B).
	rf.mu.Lock()
	if rf.state != Leader {
		term := rf.currentTerm
		rf.mu.Unlock()
		return -1, term, false
	}

	term := rf.currentTerm
	rf.log = append(rf.log, LogEntry{Term: term, Command: command})
	index := rf.lastLogIndex()
	// match index is the index of the highest log entry known to be replicated on server i (initialized to 0, increases monotonically)
	rf.matchIndex[rf.me] = index
	// next index is the index of the next log entry to send to server i (initialized to leader last log index + 1)
	rf.nextIndex[rf.me] = index + 1

	rf.persist()
	rf.mu.Unlock()

	rf.replicateToAllFollowers()

	return index, term, true
}

func (rf *Raft) replicateToAllFollowers() {
	if rf.state != Leader {
		return
	}
	rf.lastHeartbeatSent = time.Now()

	for server := range rf.peers {
		if server == rf.me {
			continue
		}
		// send append entries to followers in parallel and wait for their replies to update match index and commit index
		go rf.replicateToFollower(server)
	}
}

func (rf *Raft) replicateToFollower(server int) {
	rf.mu.Lock()
	if rf.state != Leader {
		rf.mu.Unlock()
		return
	}

	if rf.nextIndex[server] <= rf.lastIncludedIndex {
		args := rf.buildInstallSnapshotArgs()
		rf.mu.Unlock()

		reply := &InstallSnapshotReply{}
		if !rf.sendInstallSnapshot(server, args, reply) {
			return
		}

		rf.mu.Lock()
		defer rf.mu.Unlock()
		rf.handleInstallSnapshotReply(server, args, reply)
		return
	}

	term := rf.currentTerm
	nextIndex := rf.nextIndex[server]
	prevLogIndex := nextIndex - 1
	prevLogTerm := rf.termAt(prevLogIndex)
	entries := append([]LogEntry(nil), rf.log[rf.logPosition(nextIndex):]...)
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
	if !rf.sendAppendEntries(server, args, reply) {
		return
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()

	if reply.Term > rf.currentTerm {
		rf.becomeFollower(reply.Term)
		return
	}

	if rf.currentTerm != term || rf.state != Leader {
		return
	}

	// if reply is successful, update match index and next index for follower, and update commit index if possible
	if reply.Success {
		matchIndex := args.PrevLogIndex + len(args.Entries)
		rf.matchIndex[server] = matchIndex
		rf.nextIndex[server] = matchIndex + 1
		rf.updateCommitIndex()
		return
	}

	if rf.nextIndex[server] > rf.lastIncludedIndex+1 {
		rf.nextIndex[server]--
	}
	go rf.replicateToFollower(server)
}

func (rf *Raft) buildInstallSnapshotArgs() *InstallSnapshotArgs {
	return &InstallSnapshotArgs{
		Term:              rf.currentTerm,
		LeaderId:          rf.me,
		LastIncludedIndex: rf.lastIncludedIndex,
		LastIncludedTerm:  rf.lastIncludedTerm,
		Data:              append([]byte(nil), rf.snapshot...),
	}
}

func (rf *Raft) handleInstallSnapshotReply(server int, args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	if reply.Term > rf.currentTerm {
		rf.becomeFollower(reply.Term)
		return
	}

	if rf.currentTerm != args.Term || rf.state != Leader {
		return
	}

	rf.matchIndex[server] = args.LastIncludedIndex
	rf.nextIndex[server] = args.LastIncludedIndex + 1
}

func (rf *Raft) lastLogIndex() int {
	if len(rf.log) == 0 {
		return rf.lastIncludedIndex
	}
	return rf.lastIncludedIndex + len(rf.log) - 1
}

func (rf *Raft) lastLogTerm() int {
	if len(rf.log) == 0 {
		return rf.lastIncludedTerm
	}
	return rf.log[len(rf.log)-1].Term
}

func (rf *Raft) logPosition(index int) int {
	return index - rf.lastIncludedIndex
}

func (rf *Raft) termAt(index int) int {
	if index == rf.lastIncludedIndex {
		return rf.lastIncludedTerm
	}
	return rf.log[rf.logPosition(index)].Term
}

func (rf *Raft) updateCommitIndex() {
	// try to commit log entries from the last log index down to the current commit index + 1, and update commit index if an entry is replicated on majority of servers
	for index := rf.lastLogIndex(); index > rf.commitIndex; index-- {
		if rf.termAt(index) != rf.currentTerm {
			continue
		}

		replicated := 1
		for server := range rf.peers {
			if server == rf.me {
				continue
			}
			// count how many servers have replicated log entries up to index
			if rf.matchIndex[server] >= index {
				replicated++
			}
		}
		// if is replicated on majority of servers, update commit index
		if replicated >= len(rf.peers)/2+1 {
			rf.commitIndex = index
			return
		}
	}
}

func (rf *Raft) applyCommittedEntries() {
	// goroutine that continuously applies committed log entries to the state machine and sends apply messages to the apply channel
	for !rf.killed() {
		rf.mu.Lock()
		messages := make([]ApplyMsg, 0)
		// apply log entries from the last applied index + 1 to the commit index, and update last applied index
		for rf.lastApplied < rf.commitIndex {
			rf.lastApplied++
			if rf.lastApplied == rf.lastIncludedIndex {
				continue
			}
			messages = append(messages, ApplyMsg{
				CommandValid: true,
				Command:      rf.log[rf.logPosition(rf.lastApplied)].Command,
				CommandIndex: rf.lastApplied,
			})
		}
		rf.mu.Unlock()

		for _, msg := range messages {
			rf.applyCh <- msg
		}

		time.Sleep(10 * time.Millisecond)
	}
}
