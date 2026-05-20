// tftpclient_go/internal/filemanager/filemanager_test.go
package filemanager

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestMarkReceiving(t *testing.T) {
	m := New(5, func(string) {})
	if !m.MarkReceiving("/a.dat") {
		t.Fatal("Idle -> Receiving should succeed")
	}
	if m.MarkReceiving("/a.dat") {
		t.Fatal("Receiving -> Receiving should fail")
	}
	if m.MarkSending("/a.dat") {
		t.Fatal("Receiving -> Sending should fail")
	}
}

func TestMarkSending(t *testing.T) {
	m := New(5, func(string) {})
	if !m.MarkSending("/a.dat") {
		t.Fatal("Idle -> Sending should succeed")
	}
	if m.MarkSending("/a.dat") {
		t.Fatal("Sending -> Sending should fail")
	}
}

func TestMarkPendingSend(t *testing.T) {
	var called string
	var mu sync.Mutex
	m := New(5, func(path string) {
		mu.Lock()
		called = path
		mu.Unlock()
	})
	m.MarkPendingSend("/a.dat")
	mu.Lock()
	if called != "/a.dat" {
		t.Errorf("onReadyToSend called with %q, want /a.dat", called)
	}
	mu.Unlock()
}

func TestMarkSendingFromPendingSend(t *testing.T) {
	m := New(5, func(string) {})
	m.MarkPendingSend("/a.dat")
	if !m.MarkSending("/a.dat") {
		t.Fatal("PendingSend -> Sending should succeed")
	}
}

func TestMarkIdle(t *testing.T) {
	m := New(5, func(string) {})
	m.MarkReceiving("/a.dat")
	m.MarkIdle("/a.dat")
	if m.FileState("/a.dat") != StateIdle {
		t.Fatal("After MarkIdle, state should be Idle")
	}
}

func TestIsLocked(t *testing.T) {
	m := New(5, func(string) {})
	if m.IsLocked("/a.dat") {
		t.Fatal("Idle file should not be locked")
	}
	m.MarkReceiving("/a.dat")
	if !m.IsLocked("/a.dat") {
		t.Fatal("Receiving file should be locked")
	}
	m.MarkIdle("/a.dat")
	m.MarkSending("/a.dat")
	if !m.IsLocked("/a.dat") {
		t.Fatal("Sending file should be locked")
	}
	m.MarkIdle("/a.dat")
	m.MarkPendingSend("/a.dat")
	if !m.IsLocked("/a.dat") {
		t.Fatal("PendingSend file should be locked")
	}
}

func TestStabilityDetection(t *testing.T) {
	m := New(1, func(string) {})
	m.UpdateStability("/a.dat", 1024)
	if m.CheckStability("/a.dat") {
		t.Fatal("Should not be stable immediately")
	}
	time.Sleep(1100 * time.Millisecond)
	if !m.CheckStability("/a.dat") {
		t.Fatal("Should be stable after 1s with same size")
	}
}

func TestStabilityReset(t *testing.T) {
	m := New(1, func(string) {})
	m.UpdateStability("/a.dat", 1024)
	time.Sleep(500 * time.Millisecond)
	m.UpdateStability("/a.dat", 2048)
	time.Sleep(600 * time.Millisecond)
	if m.CheckStability("/a.dat") {
		t.Fatal("Should not be stable after size change reset")
	}
}

func TestConcurrentAccess(t *testing.T) {
	m := New(1, func(string) {})
	var wg sync.WaitGroup
	var ops atomic.Int64
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m.MarkSending("/a.dat")
			m.MarkIdle("/a.dat")
			m.IsLocked("/a.dat")
			m.UpdateStability("/a.dat", 100)
			ops.Add(1)
		}()
	}
	wg.Wait()
	if ops.Load() != 100 {
		t.Errorf("completed %d/100 operations", ops.Load())
	}
}
