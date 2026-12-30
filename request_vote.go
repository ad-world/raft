package raft

type RequestVoteArgs struct {
	Term         int
	CandidateID  int
	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

const noVote = 0

func (r *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if args.Term < r.currentTerm {
		reply.Term = r.currentTerm
		reply.VoteGranted = false
		return nil
	}

	if args.Term > r.currentTerm {
		r.votedFor = noVote
		r.currentTerm = args.Term
		r.role = Follower
	}

	voterLastIndex := len(r.log) - 1
	voterLastTerm := r.log[voterLastIndex].Term

	canVote := r.votedFor == noVote || r.votedFor == args.CandidateID
	// The candidate's log must be at least as up to date as ours
	logOK := args.LastLogTerm > voterLastTerm ||
		(args.LastLogTerm == voterLastTerm && args.LastLogIndex >= voterLastIndex)

	granted := canVote && logOK
	if granted {
		r.votedFor = args.CandidateID
	}

	// Save before replying, so a restart can't make us forget this term or vote
	if err := r.persist(); err != nil {
		return err
	}

	reply.Term = r.currentTerm
	reply.VoteGranted = granted

	if granted {
		select {
		case r.heartbeat <- struct{}{}:
		default: // a signal is already waiting, so there's nothing to do
		}
	}

	return nil
}
