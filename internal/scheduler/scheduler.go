// tftpclient_go/internal/scheduler/scheduler.go
package scheduler

import (
	"sync"

	"tftpclient_go/internal/serverconfig"
)

// SendTask represents a file send task targeting one or more servers.
type SendTask struct {
	FilePath         string
	TargetServers    []serverconfig.Server
	CompletedServers map[string]bool
	FailedServers    map[string]bool
}

// SendResult contains the outcome of a file send task across all servers.
type SendResult struct {
	FilePath  string
	Succeeded []string // server names that received the file
	Failed    []string // server names that failed
}

// Scheduler manages a queue of file send tasks and dispatches them
// according to the configured scheduling policy.
type Scheduler struct {
	mu             sync.Mutex
	serverCfg      *serverconfig.Config
	queue          []SendTask
	active         map[string]*SendTask
	sendingFiles   map[string]bool
	roundRobinIdx  int
	onSendRequest  func(filePath string, server serverconfig.Server)
	onAllSucceeded func(filePath string)                           // all servers received OK
	onPartialDone  func(filePath string, succeeded, failed []string) // some OK, some failed
	onAllFailed    func(filePath string, reason string)
}

// New creates a Scheduler with the given server configuration and callbacks.
func New(
	sc *serverconfig.Config,
	onRequest func(string, serverconfig.Server),
	onAllSucceeded func(string),
	onPartialDone func(string, []string, []string),
	onAllFailed func(string, string),
) *Scheduler {
	return &Scheduler{
		serverCfg:      sc,
		active:         make(map[string]*SendTask),
		sendingFiles:   make(map[string]bool),
		onSendRequest:  onRequest,
		onAllSucceeded: onAllSucceeded,
		onPartialDone:  onPartialDone,
		onAllFailed:    onAllFailed,
	}
}

// EnqueueFile adds a file to the send queue. Duplicate files are ignored.
func (s *Scheduler) EnqueueFile(filePath string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, t := range s.queue {
		if t.FilePath == filePath {
			return
		}
	}
	if s.active[filePath] != nil {
		return
	}

	servers := s.serverCfg.EnabledServers()
	if len(servers) == 0 {
		if s.onAllFailed != nil {
			s.onAllFailed(filePath, "no enabled servers")
		}
		return
	}

	task := SendTask{
		FilePath:         filePath,
		TargetServers:    servers,
		CompletedServers: make(map[string]bool),
		FailedServers:    make(map[string]bool),
	}
	s.active[filePath] = &task
	s.sendingFiles[filePath] = true
	go s.processQueue(&task)
}

// NotifyCompleted marks a server as completed for a given file.
func (s *Scheduler) NotifyCompleted(filePath, serverName string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	task, ok := s.active[filePath]
	if !ok {
		return
	}
	task.CompletedServers[serverName] = true

	if s.allServersDone(task) {
		s.finishTask(task)
		return
	}

	if s.serverCfg.Policy() == serverconfig.PolicyPriorityFirst {
		if next := s.nextServerForTask(task); next != nil {
			s.doSendRequest(filePath, *next)
		}
	}
}

// NotifyFailed marks a server as failed for a given file.
func (s *Scheduler) NotifyFailed(filePath, serverName, reason string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	task, ok := s.active[filePath]
	if !ok {
		return
	}
	task.FailedServers[serverName] = true

	if s.allServersDone(task) {
		s.finishTask(task)
		return
	}

	if s.serverCfg.Policy() == serverconfig.PolicyPriorityFirst {
		if next := s.nextServerForTask(task); next != nil {
			s.doSendRequest(filePath, *next)
		}
	}
}

// Cancel removes a file from the queue or active tasks.
func (s *Scheduler) Cancel(filePath string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for i, t := range s.queue {
		if t.FilePath == filePath {
			s.queue = append(s.queue[:i], s.queue[i+1:]...)
			break
		}
	}
	delete(s.active, filePath)
	delete(s.sendingFiles, filePath)
}

// CancelAll clears all queued and active tasks.
func (s *Scheduler) CancelAll() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.queue = nil
	s.active = make(map[string]*SendTask)
	s.sendingFiles = make(map[string]bool)
}

// PendingCount returns the number of queued plus active tasks.
func (s *Scheduler) PendingCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return len(s.queue) + len(s.active)
}

// SendingFiles returns a copy of the set of currently sending file paths.
func (s *Scheduler) SendingFiles() map[string]bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	result := make(map[string]bool, len(s.sendingFiles))
	for k, v := range s.sendingFiles {
		result[k] = v
	}
	return result
}

// finishTask handles task completion: determines success/partial/failed
// and calls the appropriate callback.
func (s *Scheduler) finishTask(task *SendTask) {
	filePath := task.FilePath
	delete(s.active, filePath)
	delete(s.sendingFiles, filePath)

	succeeded := make([]string, 0, len(task.CompletedServers))
	failed := make([]string, 0, len(task.FailedServers))
	for name := range task.CompletedServers {
		succeeded = append(succeeded, name)
	}
	for name := range task.FailedServers {
		failed = append(failed, name)
	}

	if len(failed) == 0 {
		// All servers received successfully
		if s.onAllSucceeded != nil {
			s.onAllSucceeded(filePath)
		}
	} else if len(succeeded) > 0 {
		// Partial success: some OK, some failed
		if s.onPartialDone != nil {
			s.onPartialDone(filePath, succeeded, failed)
		}
	} else {
		// All failed
		if s.onAllFailed != nil {
			s.onAllFailed(filePath, "all servers failed")
		}
	}
}

// processQueue dispatches send requests according to the scheduling policy.
func (s *Scheduler) processQueue(task *SendTask) {
	policy := s.serverCfg.Policy()
	switch policy {
	case serverconfig.PolicyBroadcast:
		for _, sv := range task.TargetServers {
			s.doSendRequest(task.FilePath, sv)
		}
	case serverconfig.PolicyPriorityFirst:
		if len(task.TargetServers) > 0 {
			s.doSendRequest(task.FilePath, task.TargetServers[0])
		}
	case serverconfig.PolicyRoundRobin:
		if len(task.TargetServers) > 0 {
			idx := s.roundRobinIdx % len(task.TargetServers)
			s.roundRobinIdx++
			s.doSendRequest(task.FilePath, task.TargetServers[idx])
		}
	}
}

func (s *Scheduler) doSendRequest(filePath string, server serverconfig.Server) {
	if s.onSendRequest != nil {
		s.onSendRequest(filePath, server)
	}
}

func (s *Scheduler) allServersDone(task *SendTask) bool {
	for _, sv := range task.TargetServers {
		if !task.CompletedServers[sv.Name] && !task.FailedServers[sv.Name] {
			return false
		}
	}
	return true
}

func (s *Scheduler) nextServerForTask(task *SendTask) *serverconfig.Server {
	for _, sv := range task.TargetServers {
		if !task.CompletedServers[sv.Name] && !task.FailedServers[sv.Name] {
			return &sv
		}
	}
	return nil
}
