package raft

import (
	"errors"
	"fmt"
	"os"
	"sync"
)

type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

type LogEntry struct {
	Term    int
	Command []byte
}

type Raft struct {
	mu sync.Mutex

	id    int
	peers []string
	role  Role

	// Persistent
	currentTerm int
	votedFor    int
	log         []LogEntry

	// Volatile
	commitIndex int
	lastApplied int

	// leader only volatile
	nextIndex  []int
	matchIndex []int

	heartbeat chan struct{}
	statePath string
}

// New creates a follower, restoring any state previously saved at statePath.
// Server IDs start at 1, because 0 means "no vote".
func New(id int, peers []string, statePath string) (*Raft, error) {
	if id <= 0 {
		return nil, fmt.Errorf("server ID must be at least 1, got %d", id)
	}

	state, err := LoadPersistantState(statePath)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if len(state.Log) == 0 {
		state.Log = []LogEntry{{Term: 0}} // dummy entry, so real entries start at 1
	}

	return &Raft{
		id:          id,
		peers:       peers,
		role:        Follower,
		currentTerm: state.CurrentTerm,
		votedFor:    state.VotedFor,
		log:         state.Log,
		heartbeat:   make(chan struct{}, 1),
		statePath:   statePath,
	}, nil
}

// persist saves the persistent state. The caller must hold r.mu.
func (r *Raft) persist() error {
	return SavePersistantState(PersistantState{
		CurrentTerm: r.currentTerm,
		VotedFor:    r.votedFor,
		Log:         r.log,
	}, r.statePath)
}
