// tftpclient_go/internal/app/sendstate.go
package app

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
)

// FileSendState tracks which servers have received a specific file.
type FileSendState struct {
	CompletedServers map[string]bool `json:"completed_servers"`
}

// SendState persists file-to-server send status to disk so that
// program restarts do not re-send files to servers that already received them.
type SendState struct {
	mu       sync.Mutex
	path     string
	States   map[string]*FileSendState `json:"states"`
}

// NewSendState loads or creates a send state file at the given path.
func NewSendState(path string) *SendState {
	ss := &SendState{
		path:   path,
		States: make(map[string]*FileSendState),
	}
	ss.load()
	return ss
}

// IsCompleted returns true if the file was already sent to the given server.
func (ss *SendState) IsCompleted(filePath, serverName string) bool {
	ss.mu.Lock()
	defer ss.mu.Unlock()

	state, ok := ss.States[filePath]
	if !ok {
		return false
	}
	return state.CompletedServers[serverName]
}

// MarkCompleted records that a file was successfully sent to a server.
func (ss *SendState) MarkCompleted(filePath, serverName string) {
	ss.mu.Lock()
	defer ss.mu.Unlock()

	state, ok := ss.States[filePath]
	if !ok {
		state = &FileSendState{CompletedServers: make(map[string]bool)}
		ss.States[filePath] = state
	}
	state.CompletedServers[serverName] = true
	ss.save()
}

// RemoveFile deletes all state for a file (called after successful backup/delete).
func (ss *SendState) RemoveFile(filePath string) {
	ss.mu.Lock()
	defer ss.mu.Unlock()

	delete(ss.States, filePath)
	ss.save()
}

// GetCompletedServers returns the list of servers that have received the file.
func (ss *SendState) GetCompletedServers(filePath string) []string {
	ss.mu.Lock()
	defer ss.mu.Unlock()

	state, ok := ss.States[filePath]
	if !ok {
		return nil
	}
	result := make([]string, 0, len(state.CompletedServers))
	for name := range state.CompletedServers {
		result = append(result, name)
	}
	return result
}

func (ss *SendState) load() {
	data, err := os.ReadFile(ss.path)
	if err != nil {
		return
	}
	json.Unmarshal(data, &ss.States)
}

func (ss *SendState) save() {
	dir := filepath.Dir(ss.path)
	os.MkdirAll(dir, 0755)

	data, err := json.MarshalIndent(ss.States, "", "  ")
	if err != nil {
		return
	}
	os.WriteFile(ss.path, data, 0644)
}
