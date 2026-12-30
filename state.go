package main

import (
	"encoding/json"
	"fmt"
	"os"
)

type PersistantState struct {
	CurrentTerm int   `json:"currentTerm"`
	VotedFor    int   `json:"votedFor"`
	Log         []int `json:"log"`
}

type VolatileState struct {
	commitIndex int
	lastApplied int
}

type LeaderVolatileState struct {
	nextIndex  []int
	matchIndex []int
}

type LocalState struct {
	FollowerState VolatileState
	LeaderState   LeaderVolatileState
}

var PATH string = "/raft/state.json"
var Local LocalState

func SavePersistantState(state PersistantState) error {
	data, err := json.MarshalIndent(state, "", " ")
	if err != nil {
		return fmt.Errorf("Could not format state: %w", state)
	}

	if err := os.WriteFile(PATH, data, 0o644); err != nil {
		return fmt.Errorf("Could not write state to path %q with error %w", PATH, err)
	}

	return nil
}

func LoadPersistantState() (PersistantState, error) {
	data, err := os.ReadFile(PATH)
	if err != nil {
		return PersistantState{}, fmt.Errorf("Could not read state from path %q with error %w", path, err)
	}

	var state PersistantState

	if err := json.Unmarshal(data, &state); err != nil {
		return PersistantState{}, fmt.Errorf("Could not unmarshal json")
	}

	return state, nil
}
