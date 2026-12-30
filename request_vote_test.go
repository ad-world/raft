package raft

import (
	"net"
	"net/rpc"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

const (
	voterID     = 1
	candidateID = 2
	otherID     = 3
)

// makeLog builds a log with one entry per term. Position 0 holds a dummy entry,
// so real entries start at index 1 as in the Raft paper.
func makeLog(terms ...int) []LogEntry {
	log := []LogEntry{{Term: 0}}
	for _, term := range terms {
		log = append(log, LogEntry{Term: term})
	}
	return log
}

// makeArgs builds the request candidateID would send if its log had one entry
// per term in logTerms.
func makeArgs(term int, logTerms ...int) *RequestVoteArgs {
	args := &RequestVoteArgs{
		Term:         term,
		CandidateID:  candidateID,
		LastLogIndex: len(logTerms),
	}
	if len(logTerms) > 0 {
		args.LastLogTerm = logTerms[len(logTerms)-1]
	}
	return args
}

func newVoter(t *testing.T, role Role, term, votedFor int, logTerms ...int) *Raft {
	t.Helper()
	return &Raft{
		id:          voterID,
		role:        role,
		currentTerm: term,
		votedFor:    votedFor,
		log:         makeLog(logTerms...),
		heartbeat:   make(chan struct{}, 8), // buffered: no main loop is reading
		statePath:   filepath.Join(t.TempDir(), "state.json"),
	}
}

func callRequestVote(t *testing.T, r *Raft, args *RequestVoteArgs) RequestVoteReply {
	t.Helper()
	var reply RequestVoteReply
	if err := r.RequestVote(args, &reply); err != nil {
		t.Fatalf("RequestVote returned error: %v", err)
	}
	if !r.mu.TryLock() {
		t.Fatal("RequestVote returned without releasing the lock")
	}
	r.mu.Unlock()
	return reply
}

// Every log here is equal, so only the term and vote rules decide the result.
func TestRequestVoteTermAndVote(t *testing.T) {
	tests := []struct {
		name     string
		role     Role
		term     int
		votedFor int
		argsTerm int

		wantGranted  bool
		wantTerm     int // expected in both the reply and the voter's state
		wantVotedFor int
		wantRole     Role
	}{
		{
			name: "older term is rejected",
			role: Follower, term: 3, votedFor: noVote, argsTerm: 2,
			wantGranted: false, wantTerm: 3, wantVotedFor: noVote, wantRole: Follower,
		},
		{
			name: "older term is rejected even if already voted for candidate",
			role: Follower, term: 3, votedFor: candidateID, argsTerm: 2,
			wantGranted: false, wantTerm: 3, wantVotedFor: candidateID, wantRole: Follower,
		},
		{
			name: "older term does not depose a leader",
			role: Leader, term: 3, votedFor: voterID, argsTerm: 2,
			wantGranted: false, wantTerm: 3, wantVotedFor: voterID, wantRole: Leader,
		},
		{
			name: "same term with no vote yet is granted",
			role: Follower, term: 3, votedFor: noVote, argsTerm: 3,
			wantGranted: true, wantTerm: 3, wantVotedFor: candidateID, wantRole: Follower,
		},
		{
			name: "same term retry from same candidate is granted",
			role: Follower, term: 3, votedFor: candidateID, argsTerm: 3,
			wantGranted: true, wantTerm: 3, wantVotedFor: candidateID, wantRole: Follower,
		},
		{
			name: "same term is rejected if voted for another server",
			role: Follower, term: 3, votedFor: otherID, argsTerm: 3,
			wantGranted: false, wantTerm: 3, wantVotedFor: otherID, wantRole: Follower,
		},
		{
			name: "same term does not make a candidate give up its own vote",
			role: Candidate, term: 3, votedFor: voterID, argsTerm: 3,
			wantGranted: false, wantTerm: 3, wantVotedFor: voterID, wantRole: Candidate,
		},
		{
			name: "same term does not depose a leader",
			role: Leader, term: 3, votedFor: voterID, argsTerm: 3,
			wantGranted: false, wantTerm: 3, wantVotedFor: voterID, wantRole: Leader,
		},
		{
			name: "newer term clears old vote and is granted",
			role: Follower, term: 3, votedFor: otherID, argsTerm: 4,
			wantGranted: true, wantTerm: 4, wantVotedFor: candidateID, wantRole: Follower,
		},
		{
			name: "newer term makes a candidate step down",
			role: Candidate, term: 3, votedFor: voterID, argsTerm: 4,
			wantGranted: true, wantTerm: 4, wantVotedFor: candidateID, wantRole: Follower,
		},
		{
			name: "newer term makes a leader step down",
			role: Leader, term: 3, votedFor: voterID, argsTerm: 4,
			wantGranted: true, wantTerm: 4, wantVotedFor: candidateID, wantRole: Follower,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := newVoter(t, tt.role, tt.term, tt.votedFor, 1, 1, 2)
			reply := callRequestVote(t, r, makeArgs(tt.argsTerm, 1, 1, 2))

			if reply.VoteGranted != tt.wantGranted {
				t.Errorf("VoteGranted = %v, want %v", reply.VoteGranted, tt.wantGranted)
			}
			if reply.Term != tt.wantTerm {
				t.Errorf("reply term = %d, want %d", reply.Term, tt.wantTerm)
			}
			if r.currentTerm != tt.wantTerm {
				t.Errorf("currentTerm = %d, want %d", r.currentTerm, tt.wantTerm)
			}
			if r.votedFor != tt.wantVotedFor {
				t.Errorf("votedFor = %d, want %d", r.votedFor, tt.wantVotedFor)
			}
			if r.role != tt.wantRole {
				t.Errorf("role = %d, want %d", r.role, tt.wantRole)
			}
		})
	}
}

// The voter hasn't voted this term, so only the log check decides the result.
func TestRequestVoteLogCheck(t *testing.T) {
	tests := []struct {
		name         string
		voterLog     []int // the term of each entry
		candidateLog []int
		wantGranted  bool
	}{
		{"both empty", nil, nil, true},
		{"voter empty", nil, []int{1}, true},
		{"candidate empty", []int{1}, nil, false},
		{"equal", []int{1, 1, 2}, []int{1, 1, 2}, true},
		{"same last term, candidate longer", []int{1, 1, 2}, []int{1, 1, 2, 2}, true},
		{"same last term, candidate shorter", []int{1, 1, 2, 2}, []int{1, 1, 2}, false},
		{"later last term beats longer log", []int{1, 1, 1, 1, 1}, []int{1, 1, 2}, true},
		{"earlier last term loses despite longer log", []int{1, 1, 2}, []int{1, 1, 1, 1, 1}, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			const term = 5
			r := newVoter(t, Follower, term, noVote, tt.voterLog...)
			reply := callRequestVote(t, r, makeArgs(term, tt.candidateLog...))

			if reply.VoteGranted != tt.wantGranted {
				t.Errorf("VoteGranted = %v, want %v", reply.VoteGranted, tt.wantGranted)
			}
			wantVotedFor := noVote
			if tt.wantGranted {
				wantVotedFor = candidateID
			}
			if r.votedFor != wantVotedFor {
				t.Errorf("votedFor = %d, want %d", r.votedFor, wantVotedFor)
			}
		})
	}
}

// A newer term must be adopted even when the log check then denies the vote.
func TestRequestVoteNewerTermWithStaleLog(t *testing.T) {
	r := newVoter(t, Leader, 3, voterID, 1, 1, 2)
	reply := callRequestVote(t, r, makeArgs(9, 1, 1))

	if reply.VoteGranted {
		t.Error("granted a vote to a candidate with a stale log")
	}
	if reply.Term != 9 {
		t.Errorf("reply term = %d, want 9", reply.Term)
	}
	if r.currentTerm != 9 {
		t.Errorf("currentTerm = %d, want 9", r.currentTerm)
	}
	if r.votedFor != noVote {
		t.Errorf("votedFor = %d, want noVote", r.votedFor)
	}
	if r.role != Follower {
		t.Errorf("role = %d, want Follower", r.role)
	}
}

// Only granting a vote may reset the election timer.
func TestRequestVoteElectionTimer(t *testing.T) {
	t.Run("reset when vote is granted", func(t *testing.T) {
		r := newVoter(t, Follower, 3, noVote, 1)
		callRequestVote(t, r, makeArgs(3, 1))
		select {
		case <-r.heartbeat:
		case <-time.After(time.Second):
			t.Error("no signal on heartbeat after granting a vote")
		}
	})

	denied := []struct {
		name string
		r    *Raft
		args *RequestVoteArgs
	}{
		{"older term", newVoter(t, Follower, 3, noVote, 1), makeArgs(2, 1)},
		{"already voted", newVoter(t, Follower, 3, otherID, 1), makeArgs(3, 1)},
		{"stale log", newVoter(t, Follower, 3, noVote, 1, 2), makeArgs(3, 1)},
	}
	for _, tt := range denied {
		t.Run("not reset when denied: "+tt.name, func(t *testing.T) {
			callRequestVote(t, tt.r, tt.args)
			select {
			case <-tt.r.heartbeat:
				t.Error("heartbeat signalled after denying a vote")
			default:
			}
		})
	}
}

// Candidates asking at the same moment must not both get this voter's vote.
// Run with -race to also catch missing locking.
func TestRequestVoteConcurrentCandidates(t *testing.T) {
	const candidates = 20
	r := newVoter(t, Follower, 3, noVote, 1)
	r.heartbeat = make(chan struct{}, candidates)

	replies := make([]RequestVoteReply, candidates)
	var wg sync.WaitGroup
	for i := range candidates {
		wg.Go(func() {
			args := makeArgs(4, 1)
			args.CandidateID = candidateID + i
			if err := r.RequestVote(args, &replies[i]); err != nil {
				t.Errorf("RequestVote returned error: %v", err)
			}
		})
	}
	wg.Wait()

	granted := 0
	for i, reply := range replies {
		if !reply.VoteGranted {
			continue
		}
		granted++
		if r.votedFor != candidateID+i {
			t.Errorf("granted vote to %d, but votedFor = %d", candidateID+i, r.votedFor)
		}
	}
	if granted != 1 {
		t.Errorf("granted %d votes in one term, want 1", granted)
	}
}

// A restarted server must remember its term and vote.
func TestRequestVoteSurvivesRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	start := func() *Raft {
		t.Helper()
		r, err := New(voterID, nil, path)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}

	if reply := callRequestVote(t, start(), makeArgs(4)); !reply.VoteGranted {
		t.Fatal("first vote was not granted")
	}

	r := start()
	args := makeArgs(4)
	args.CandidateID = otherID
	reply := callRequestVote(t, r, args)
	if reply.VoteGranted {
		t.Error("voted twice in one term after a restart")
	}
	if reply.Term != 4 {
		t.Errorf("reply term = %d, want 4", reply.Term)
	}
	if r.votedFor != candidateID {
		t.Errorf("votedFor = %d, want %d", r.votedFor, candidateID)
	}
}

// A newer term must be saved even when the vote is denied.
func TestRequestVoteSavesTermWhenDenied(t *testing.T) {
	r := newVoter(t, Follower, 3, otherID, 1, 2)
	callRequestVote(t, r, makeArgs(9, 1))

	state, err := LoadPersistantState(r.statePath)
	if err != nil {
		t.Fatal(err)
	}
	if state.CurrentTerm != 9 || state.VotedFor != noVote {
		t.Errorf("saved term %d and vote %d, want 9 and noVote", state.CurrentTerm, state.VotedFor)
	}
}

// If the vote can't be saved it must not be granted, including on a retry.
func TestRequestVoteSaveFails(t *testing.T) {
	r := newVoter(t, Follower, 3, noVote, 1)
	r.statePath = filepath.Join(t.TempDir(), "missing", "state.json")

	for range 2 {
		var reply RequestVoteReply
		if err := r.RequestVote(makeArgs(3, 1), &reply); err == nil {
			t.Error("want an error when state can't be saved")
		}
		if reply.VoteGranted {
			t.Error("granted a vote that wasn't saved")
		}
	}
}

// Catches registration and encoding problems, such as unexported fields.
func TestRequestVoteOverRPC(t *testing.T) {
	server := rpc.NewServer()
	if err := server.Register(newVoter(t, Follower, 3, noVote, 1)); err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go server.Accept(l)

	client, err := rpc.Dial("tcp", l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })

	var reply RequestVoteReply
	if err := client.Call("Raft.RequestVote", makeArgs(4, 1), &reply); err != nil {
		t.Fatal(err)
	}
	if !reply.VoteGranted || reply.Term != 4 {
		t.Errorf("reply = %+v, want a granted vote in term 4", reply)
	}
}

func TestNewRejectsInvalidID(t *testing.T) {
	if _, err := New(0, nil, filepath.Join(t.TempDir(), "state.json")); err == nil {
		t.Error("want an error for ID 0, which means no vote")
	}
}
