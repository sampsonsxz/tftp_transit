// tftpclient_go/internal/eventbus/eventbus.go
package eventbus

import (
	"encoding/json"
	"net"
	"os"
	"sync"
	"time"
)

// Event is a single notification emitted to connected clients.
type Event struct {
	Type       string    `json:"type"`
	File       string    `json:"file"`
	Filename   string    `json:"filename"`
	Size       int64     `json:"size"`
	RemoteAddr string    `json:"remote_addr,omitempty"`
	Server     string    `json:"server,omitempty"`
	ServerAddr string    `json:"server_addr,omitempty"`
	Status     string    `json:"status,omitempty"`
	Succeeded  []string  `json:"succeeded,omitempty"`
	Failed     []string  `json:"failed,omitempty"`
	Reason     string    `json:"reason,omitempty"`
	Timestamp  time.Time `json:"timestamp"`
}

// Bus manages Unix Domain Socket connections and broadcasts events.
type Bus struct {
	mu       sync.RWMutex
	clients  []net.Conn
	listener net.Listener
	sockPath string
	closed   bool
}

// New creates a Bus listening on the given Unix socket path.
// Returns error if the address is already in use or path is invalid.
func New(sockPath string) (*Bus, error) {
	if err := os.MkdirAll(sockPath, 0755); err != nil {
		return nil, err
	}
	sockFile := sockPath + "/events.sock"
	os.Remove(sockFile) // clean stale socket

	ln, err := net.Listen("unix", sockFile)
	if err != nil {
		return nil, err
	}

	b := &Bus{
		listener: ln,
		sockPath: sockFile,
	}
	go b.acceptLoop()
	return b, nil
}

func (b *Bus) acceptLoop() {
	for {
		conn, err := b.listener.Accept()
		if err != nil {
			return // listener closed
		}
		b.mu.Lock()
		b.clients = append(b.clients, conn)
		b.mu.Unlock()
		go b.handleClient(conn)
	}
}

func (b *Bus) handleClient(conn net.Conn) {
	// Read and discard — client disconnects when read returns error.
	// We detect disconnection and remove from list.
	buf := make([]byte, 256)
	for {
		_, err := conn.Read(buf)
		if err != nil {
			break
		}
	}
	b.mu.Lock()
	for i, c := range b.clients {
		if c == conn {
			b.clients = append(b.clients[:i], b.clients[i+1:]...)
			break
		}
	}
	b.mu.Unlock()
	conn.Close()
}

// Emit broadcasts an event to all connected clients.
// Write errors cause the client to be removed on next read loop.
func (b *Bus) Emit(evt Event) {
	evt.Timestamp = time.Now().UTC()
	// Set filename from file path if not already set
	if evt.Filename == "" && evt.File != "" {
		evt.Filename = evt.File
		// Extract basename: find last separator
		for i := len(evt.File) - 1; i >= 0; i-- {
			if evt.File[i] == '/' || evt.File[i] == '\\' {
				evt.Filename = evt.File[i+1:]
				break
			}
		}
	}

	data, err := json.Marshal(evt)
	if err != nil {
		return
	}
	data = append(data, '\n')

	b.mu.RLock()
	defer b.mu.RUnlock()
	for _, c := range b.clients {
		c.SetWriteDeadline(time.Now().Add(100 * time.Millisecond))
		c.Write(data)
	}
}

// Close stops the listener, closes all client connections, and removes
// the socket file.
func (b *Bus) Close() {
	b.mu.Lock()
	b.closed = true
	for _, c := range b.clients {
		c.Close()
	}
	b.clients = nil
	b.mu.Unlock()

	b.listener.Close()
	os.Remove(b.sockPath)
}
