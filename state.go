package raft

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

type PersistantState struct {
	CurrentTerm int        `json:"currentTerm"`
	VotedFor    int        `json:"votedFor"`
	Log         []LogEntry `json:"log"`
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

// SavePersistantState writes to a temporary file and renames it over path, so a
// crash leaves either the old state or the new state, never a partial file.
func SavePersistantState(state PersistantState, path string) error {
	data, err := json.MarshalIndent(state, "", " ")
	if err != nil {
		return fmt.Errorf("Could not format state: %w", err)
	}

	if err := writeFileAtomic(path, data); err != nil {
		return fmt.Errorf("Could not write state to path %q with error %w", path, err)
	}

	return nil
}

func writeFileAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name()) // does nothing once the rename succeeds
	defer tmp.Close()

	if _, err := tmp.Write(data); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil { // force the data to disk
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return err
	}

	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync() // force the rename to disk
}

func LoadPersistantState(path string) (PersistantState, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return PersistantState{}, fmt.Errorf("Could not read state from path %q with error %w", path, err)
	}

	var state PersistantState

	if err := json.Unmarshal(data, &state); err != nil {
		return PersistantState{}, fmt.Errorf("Could not unmarshal json: %w", err)
	}

	return state, nil
}
