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

type outbound struct {
	to      raft.NodeID
	payload []byte
}

type peerConn struct {
	addr string
	mu   sync.Mutex
	conn net.Conn
}

// Transport moves Raft messages and client requests over TCP on a single port.
type Transport struct {
	id      raft.NodeID
	addr    string
	peers   map[raft.NodeID]string
	ln      net.Listener
	out     chan outbound
	conns   map[raft.NodeID]*peerConn
	inbound map[net.Conn]struct{}
	mu      sync.Mutex
	node    *Node
	done    chan struct{}
	wg      sync.WaitGroup
	logger  *slog.Logger
}

func newTransport(id raft.NodeID, addr string, peers map[raft.NodeID]string, node *Node, logger *slog.Logger) *Transport {
	return &Transport{
		id: id, addr: addr, peers: peers, node: node,
		out: make(chan outbound, 1024), conns: map[raft.NodeID]*peerConn{},
		inbound: map[net.Conn]struct{}{},
		done:    make(chan struct{}), logger: logger,
	}
}

func (t *Transport) Start() error {
	ln, err := net.Listen("tcp", t.addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", t.addr, err)
	}
	t.ln = ln
	t.addr = ln.Addr().String()
	t.wg.Add(2)
	go t.acceptLoop()
	go t.sendLoop()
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
			default:
				continue
			}
		}
		t.mu.Lock()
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

func (t *Transport) sendLoop() {
	defer t.wg.Done()
	for {
		select {
		case <-t.done:
			return
		case m := <-t.out:
			t.deliver(m)
		}
	}
}

func (t *Transport) deliver(m outbound) {
	pc := t.peerConn(m.to)
	if pc == nil {
		return
	}
	if err := t.writePeer(pc, m.payload); err != nil {
		t.dropConn(m.to, pc)
		// One retry with a fresh connection.
		pc = t.peerConn(m.to)
		if pc == nil {
			return
		}
		if err := t.writePeer(pc, m.payload); err != nil {
			t.dropConn(m.to, pc)
		}
	}
}

func (t *Transport) writePeer(pc *peerConn, payload []byte) error {
	pc.mu.Lock()
	defer pc.mu.Unlock()
	if pc.conn == nil {
		conn, err := net.DialTimeout("tcp", pc.addr, 2*time.Second)
		if err != nil {
			return err
		}
		pc.conn = conn
	}
	pc.conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
	if err := writeFrame(pc.conn, payload); err != nil {
		pc.conn.Close()
		pc.conn = nil
		return err
	}
	return nil
}

func (t *Transport) peerConn(id raft.NodeID) *peerConn {
	t.mu.Lock()
	defer t.mu.Unlock()
	if pc := t.conns[id]; pc != nil {
		return pc
	}
	addr := t.peers[id]
	if addr == "" {
		return nil
	}
	pc := &peerConn{addr: addr}
	t.conns[id] = pc
	return pc
}

func (t *Transport) dropConn(id raft.NodeID, pc *peerConn) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.conns[id] == pc {
		delete(t.conns, id)
	}
}

// Send enqueues a Raft message.
func (t *Transport) Send(to raft.NodeID, msg raft.Message) {
	b, err := json.Marshal(msg)
	if err != nil {
		return
	}
	payload := make([]byte, len(b)+1)
	payload[0] = kindRaft
	copy(payload[1:], b)
	select {
	case t.out <- outbound{to: to, payload: payload}:
	case <-t.done:
	default:
		t.logger.Warn("send queue full, dropping message", "to", to, "kind", msg.Kind.String())
	}
}

// Stop closes the listener and all peer connections.
func (t *Transport) Stop() {
	close(t.done)
	if t.ln != nil {
		t.ln.Close()
	}
	t.mu.Lock()
	for _, pc := range t.conns {
		pc.mu.Lock()
		if pc.conn != nil {
			pc.conn.Close()
		}
		pc.mu.Unlock()
	}
	t.conns = map[raft.NodeID]*peerConn{}
	for conn := range t.inbound {
		conn.Close()
	}
	t.mu.Unlock()
	t.wg.Wait()
}
