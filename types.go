package main

type AppendEntriesArgs struct {
	term         int
	leaderId     int
	prevLogIndex int
	prevLogTerm  int
	entries      []int
	leaderCommit int
}

type AppendEntriesResponse struct {
	term    int
	success bool
}

type RequestVoteArgs struct {
	term         int
	candidateId  int
	lastLogIndex int
	lastLogTerm  int
}

type RequestVoteResponse struct {
	term        int
	voteGranted bool
}
