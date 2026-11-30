package server

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/VideoGameOutlaw/quorumcraft/internal/raft"
)

// peer is one outgoing connection with its own queue and goroutine, so a peer
// that is slow or unreachable never delays messages to the others.
type peer struct {
	addr string
	out  chan []byte
}

// Transport moves Raft messages and client requests over TCP on a single port.
type Transport struct {
	id      raft.NodeID
	addr    string
	ln      net.Listener
	out     map[raft.NodeID]*peer
	inbound map[net.Conn]struct{}
	mu      sync.Mutex
	node    *Node
	done    chan struct{}
	wg      sync.WaitGroup
	logger  *slog.Logger
}

func newTransport(id raft.NodeID, addr string, peers map[raft.NodeID]string, node *Node, logger *slog.Logger) *Transport {
	t := &Transport{
		id: id, addr: addr, node: node,
		out:     map[raft.NodeID]*peer{},
		inbound: map[net.Conn]struct{}{},
		done:    make(chan struct{}), logger: logger,
	}
	for pid, paddr := range peers {
		if pid != id {
			t.out[pid] = &peer{addr: paddr, out: make(chan []byte, 256)}
		}
	}
	return t
}

func (t *Transport) Start() error {
	ln, err := net.Listen("tcp", t.addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", t.addr, err)
	}
	t.ln = ln
	t.addr = ln.Addr().String()
	t.wg.Add(1 + len(t.out))
	go t.acceptLoop()
	for _, p := range t.out {
		go t.sendLoop(p)
	}
	return nil
}

// Addr returns the bound address.
func (t *Transport) Addr() string { return t.addr }

func (t *Transport) acceptLoop() {
	defer t.wg.Done()
	for {
		conn, err := t.ln.Accept()
		if err != nil {
			select {
			case <-t.done:
				return
			case <-time.After(20 * time.Millisecond): // e.g. out of descriptors
				continue
			}
		}
		t.mu.Lock()
		select {
		case <-t.done: // Stop has already closed the others
			t.mu.Unlock()
			conn.Close()
			return
		default:
		}
		t.inbound[conn] = struct{}{}
		t.mu.Unlock()
		t.wg.Add(1)
		go func() {
			defer t.wg.Done()
			defer func() {
				t.mu.Lock()
				delete(t.inbound, conn)
				t.mu.Unlock()
				conn.Close()
			}()
			t.serveConn(conn)
		}()
	}
}

func (t *Transport) serveConn(conn net.Conn) {
	for {
		payload, err := readFrame(conn)
		if err != nil {
			return
		}
		if len(payload) == 0 {
			continue
		}
		switch payload[0] {
		case kindRaft:
			var msg raft.Message
			if err := json.Unmarshal(payload[1:], &msg); err != nil {
				t.logger.Warn("bad raft frame", "err", err)
				continue
			}
			if msg.To != t.id {
				// Another node used to listen here, or the peer map is wrong.
				t.logger.Warn("raft message for another node", "to", msg.To, "from", msg.From)
				continue
			}
			select {
			case t.node.inbox <- msg:
			case <-t.done:
				return
			}
		case kindRequest:
			t.node.serveClient(conn, payload[1:])
		default:
			return
		}
	}
}

func (t *Transport) sendLoop(p *peer) {
	defer t.wg.Done()
	var conn net.Conn
	defer func() {
		if conn != nil {
			conn.Close()
		}
	}()
	for {
		var payload []byte
		select {
		case <-t.done:
			return
		case payload = <-p.out:
		}
		// One retry: the first write on a connection the peer has closed is the
		// one that discovers it.
		for attempt := 0; attempt < 2; attempt++ {
			if conn == nil {
				c, err := net.DialTimeout("tcp", p.addr, time.Second)
				if err != nil {
					break // Raft retransmits
				}
				conn = c
			}
			conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
			if err := writeFrame(conn, payload); err == nil {
				break
			}
			conn.Close()
			conn = nil
		}
	}
}

// Send enqueues a Raft message.
func (t *Transport) Send(to raft.NodeID, msg raft.Message) {
	p := t.out[to]
	if p == nil {
		return
	}
	b, err := json.Marshal(msg)
	if err != nil {
		return
	}
	payload := make([]byte, len(b)+1)
	payload[0] = kindRaft
	copy(payload[1:], b)
	select {
	case p.out <- payload:
	default:
		// A full queue means the peer is unreachable; Raft tolerates the loss.
	}
}

// Stop closes the listener and all peer connections.
func (t *Transport) Stop() {
	close(t.done)
	if t.ln != nil {
		t.ln.Close()
	}
	t.mu.Lock()
	for conn := range t.inbound {
		conn.Close()
	}
	t.mu.Unlock()
	t.wg.Wait()
}
