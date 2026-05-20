// tftpclient_go/internal/filemanager/filemanager.go
package filemanager

import (
	"sync"
	"time"
)

type FileState int

const (
	StateIdle FileState = iota
	StateReceiving
	StateSending
	StatePendingSend
)

type stabilityInfo struct {
	lastSize      int64
	firstSeenTime time.Time
}

type Manager struct {
	mu            sync.RWMutex
	fileStates    map[string]FileState
	stability     map[string]stabilityInfo
	stableSec     int
	onReadyToSend func(string)
}

func New(stableSec int, onReady func(string)) *Manager {
	return &Manager{
		fileStates:    make(map[string]FileState),
		stability:     make(map[string]stabilityInfo),
		stableSec:     stableSec,
		onReadyToSend: onReady,
	}
}

func (m *Manager) MarkReceiving(path string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fileStates[path] != StateIdle {
		return false
	}
	m.fileStates[path] = StateReceiving
	return true
}

func (m *Manager) MarkSending(path string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	state := m.fileStates[path]
	if state != StateIdle && state != StatePendingSend {
		return false
	}
	m.fileStates[path] = StateSending
	return true
}

func (m *Manager) MarkPendingSend(path string) {
	m.mu.Lock()
	m.fileStates[path] = StatePendingSend
	m.mu.Unlock()
	if m.onReadyToSend != nil {
		m.onReadyToSend(path)
	}
}

func (m *Manager) MarkIdle(path string) {
	m.mu.Lock()
	delete(m.fileStates, path)
	m.mu.Unlock()
}

func (m *Manager) IsLocked(path string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	state := m.fileStates[path]
	return state == StateReceiving || state == StateSending || state == StatePendingSend
}

func (m *Manager) FileState(path string) FileState {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.fileStates[path]
}

func (m *Manager) UpdateStability(path string, size int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fileStates[path] != StateIdle {
		return
	}
	now := time.Now()
	if info, ok := m.stability[path]; ok {
		if info.lastSize != size {
			m.stability[path] = stabilityInfo{lastSize: size, firstSeenTime: now}
		}
	} else {
		m.stability[path] = stabilityInfo{lastSize: size, firstSeenTime: now}
	}
}

func (m *Manager) CheckStability(path string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	info, ok := m.stability[path]
	if !ok {
		return false
	}
	return time.Since(info.firstSeenTime) >= time.Duration(m.stableSec)*time.Second
}

func (m *Manager) ClearStability(path string) {
	m.mu.Lock()
	delete(m.stability, path)
	m.mu.Unlock()
}
