package server

import (
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/VideoGameOutlaw/quorumcraft/internal/kv"
)

// ErrNotLeader is returned by the daemon when no leader is known.
var ErrNotLeader = errors.New("not leader")

// MaxCommand is the largest accepted request, in bytes.
const MaxCommand = 1 << 20

// ErrTooLarge is returned for a request above MaxCommand.
var ErrTooLarge = errors.New("command too large")

func encodeRequest(forwarded bool, cmd kv.Command) []byte {
	b := cmd.Encode()
	out := make([]byte, len(b)+1)
	if forwarded {
		out[0] = 1
	}
	copy(out[1:], b)
	return out
}

func decodeRequest(b []byte) (bool, kv.Command, error) {
	if len(b) < 1 {
		return false, kv.Command{}, errors.New("empty request")
	}
	cmd, err := kv.DecodeCommand(b[1:])
	if err == nil && (cmd.Kind < kv.KindGet || cmd.Kind > kv.KindWatch) {
		err = errors.New("unknown command kind")
	}
	return b[0] == 1, cmd, err
}

type request struct {
	cmd       kv.Command
	forwarded bool
	reply     chan kv.Result
}

func (n *Node) serveClient(conn net.Conn, body []byte) {
	forwarded, cmd, err := decodeRequest(body)
	if err != nil {
		writeFrame(conn, append([]byte{kindReply}, kv.Result{Err: err.Error()}.Encode()...))
		return
	}
	if len(body) > MaxCommand {
		// A command that does not fit a peer frame would be logged here and
		// never replicate, blocking everything behind it.
		writeFrame(conn, append([]byte{kindReply}, kv.Result{Err: ErrTooLarge.Error()}.Encode()...))
		return
	}
	if cmd.Kind == kv.KindWatch {
		n.serveWatch(conn, cmd, forwarded)
		conn.Close() // a watch is the last request on its connection
		return
	}
	res := n.submit(cmd, forwarded)
	payload := append([]byte{kindReply}, res.Encode()...)
	writeFrame(conn, payload)
}

// serveWatch streams the current prefix contents and then one reply per change.
// It is a local (applied-state) watch; see the limitations in the README.
func (n *Node) serveWatch(conn net.Conn, cmd kv.Command, forwarded bool) {
	if !forwarded && !n.isLeader.Load() {
		// Watches are streamed by a single node; forward once at subscription.
		if addr := n.leaderAddr(); addr != "" {
			if c, err := net.DialTimeout("tcp", addr, 2*time.Second); err == nil {
				defer c.Close()
				stopForward := make(chan struct{})
				defer close(stopForward)
				go func() {
					select {
					case <-n.stopCh:
					case <-stopForward:
					}
					c.Close()
				}()
				go func() {
					// The subscriber sends nothing more; this read ends when it
					// goes away, and takes the upstream connection with it.
					conn.Read(make([]byte, 1))
					c.Close()
				}()
				if err := writeFrame(c, append([]byte{kindRequest}, encodeRequest(true, cmd)...)); err == nil {
					for {
						frame, err := readFrame(c)
						if err != nil {
							return
						}
						conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
						if err := writeFrame(conn, frame); err != nil {
							return
						}
					}
				}
			}
		}
		writeFrame(conn, append([]byte{kindReply}, kv.Result{Err: ErrNotLeader.Error()}.Encode()...))
		return
	}
	w := n.store.Watcher(cmd.Key)
	defer n.store.Remove(w.ID)
	send := func() bool {
		pairs := n.store.Scan(cmd.Key, cmd.Limit)
		conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
		if err := writeFrame(conn, append([]byte{kindReply}, kv.Result{OK: true, Pairs: pairs}.Encode()...)); err != nil {
			return false
		}
		return true
	}
	if !send() {
		return
	}
	done := make(chan struct{})
	go func() {
		buf := make([]byte, 1)
		conn.Read(buf)
		close(done)
	}()
	for {
		select {
		case <-done:
			return
		case <-n.stopCh:
			return
		case <-w.C:
			if !send() {
				return
			}
		}
	}
}

func (n *Node) submit(cmd kv.Command, forwarded bool) kv.Result {
	if n.stopped.Load() {
		return kv.Result{Err: "node is shutting down"}
	}
	// A follower does not have to make the client find the leader.
	if !forwarded && !n.isLeader.Load() {
		return n.forward(cmd)
	}
	req := request{cmd: cmd, forwarded: forwarded, reply: make(chan kv.Result, 1)}
	select {
	case n.requests <- req:
	case <-n.stopCh:
		return kv.Result{Err: "node is shutting down"}
	case <-time.After(3 * time.Second):
		return kv.Result{Err: "request queue busy"}
	}
	select {
	case res := <-req.reply:
		if res.Err == ErrNotLeader.Error() && !forwarded {
			return n.forward(cmd)
		}
		return res
	case <-time.After(8 * time.Second):
		return kv.Result{Err: "request timed out"}
	case <-n.stopCh:
		return kv.Result{Err: "node is shutting down"}
	}
}

func (n *Node) forward(cmd kv.Command) kv.Result {
	leader := n.leaderAddr()
	if leader == "" {
		return kv.Result{Err: ErrNotLeader.Error()}
	}
	conn, err := net.DialTimeout("tcp", leader, 2*time.Second)
	if err != nil {
		return kv.Result{Err: "forward to leader: " + err.Error()}
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(10 * time.Second))
	payload := append([]byte{kindRequest}, encodeRequest(true, cmd)...)
	if err := writeFrame(conn, payload); err != nil {
		return kv.Result{Err: "forward write: " + err.Error()}
	}
	frame, err := readFrame(conn)
	if err != nil {
		return kv.Result{Err: "forward read: " + err.Error()}
	}
	if len(frame) < 2 || frame[0] != kindReply {
		return kv.Result{Err: "forward: bad reply"}
	}
	res, err := kv.DecodeResult(frame[1:])
	if err != nil {
		return kv.Result{Err: "forward decode: " + err.Error()}
	}
	return res
}

// Client is a small TCP client for the key-value service.
type Client struct {
	addr string
	conn net.Conn
}

// Dial connects to a Quorumcraft node.
func Dial(addr string) (*Client, error) {
	conn, err := net.DialTimeout("tcp", addr, 4*time.Second)
	if err != nil {
		return nil, err
	}
	return &Client{addr: addr, conn: conn}, nil
}

// Close closes the connection.
func (c *Client) Close() error {
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}

// Watch subscribes to a key prefix. The callback is called with the initial
// contents and after every change; returning false stops the watch.
func (c *Client) Watch(cmd kv.Command, fn func(kv.Result) bool) error {
	if c.conn == nil {
		conn, err := net.DialTimeout("tcp", c.addr, 4*time.Second)
		if err != nil {
			return err
		}
		c.conn = conn
	}
	// The stream ends only with the connection.
	defer func() {
		c.conn.Close()
		c.conn = nil
	}()
	c.conn.SetDeadline(time.Time{})
	cmd.Kind = kv.KindWatch
	payload := append([]byte{kindRequest}, encodeRequest(false, cmd)...)
	if err := writeFrame(c.conn, payload); err != nil {
		return err
	}
	for {
		frame, err := readFrame(c.conn)
		if err != nil {
			return err
		}
		if len(frame) < 2 || frame[0] != kindReply {
			return fmt.Errorf("bad watch reply")
		}
		res, err := kv.DecodeResult(frame[1:])
		if err != nil {
			return err
		}
		if !fn(res) {
			return nil
		}
	}
}

// Do sends one command. The receiving node forwards it to the leader if
// necessary, so a client only needs one address.
func (c *Client) Do(cmd kv.Command) (kv.Result, error) {
	if c.conn == nil {
		conn, err := net.DialTimeout("tcp", c.addr, 4*time.Second)
		if err != nil {
			return kv.Result{}, err
		}
		c.conn = conn
	}
	c.conn.SetDeadline(time.Now().Add(12 * time.Second))
	payload := append([]byte{kindRequest}, encodeRequest(false, cmd)...)
	if err := writeFrame(c.conn, payload); err != nil {
		c.conn.Close()
		c.conn = nil
		return kv.Result{}, err
	}
	frame, err := readFrame(c.conn)
	if err != nil {
		c.conn.Close()
		c.conn = nil
		return kv.Result{}, err
	}
	if len(frame) < 2 || frame[0] != kindReply {
		return kv.Result{}, fmt.Errorf("bad reply frame")
	}
	return kv.DecodeResult(frame[1:])
}
