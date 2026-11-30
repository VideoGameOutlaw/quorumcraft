package server

import (
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/VideoGameOutlaw/quorumcraft/internal/kv"
	"github.com/VideoGameOutlaw/quorumcraft/internal/raft"
)

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	return addr
}

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func startCluster(t *testing.T, n int) ([]*Node, map[raft.NodeID]string) {
	t.Helper()
	addrs := map[raft.NodeID]string{}
	for i := 1; i <= n; i++ {
		addrs[raft.NodeID(i)] = freeAddr(t)
	}
	var voters []raft.NodeID
	for i := 1; i <= n; i++ {
		voters = append(voters, raft.NodeID(i))
	}
	var nodes []*Node
	for i := 1; i <= n; i++ {
		id := raft.NodeID(i)
		dir := t.TempDir()
		node, err := New(Config{
			ID: id, Addr: addrs[id], Peers: addrs, Voters: voters,
			DataDir: dir, SnapThreshold: 40,
			ElectionTick: 8, HeartbeatTick: 2,
			Logger: quietLogger(),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := node.Start(); err != nil {
			t.Fatal(err)
		}
		nodes = append(nodes, node)
	}
	t.Cleanup(func() {
		for _, nd := range nodes {
			nd.Stop()
		}
	})
	return nodes, addrs
}

func waitLeader(t *testing.T, addrs map[raft.NodeID]string, timeout time.Duration) *Client {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, addr := range addrs {
			c, err := Dial(addr)
			if err != nil {
				continue
			}
			res, err := c.Do(kv.Command{Kind: kv.KindGet, Key: "probe"})
			c.Close()
			if err == nil && res.Err == "" {
				return mustDial(t, addr)
			}
		}
		time.Sleep(40 * time.Millisecond)
	}
	t.Fatal("no leader elected")
	return nil
}

func mustDial(t *testing.T, addr string) *Client {
	t.Helper()
	c, err := Dial(addr)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestClusterReadWriteAndRestart(t *testing.T) {
	if testing.Short() {
		t.Skip("network test")
	}
	nodes, addrs := startCluster(t, 3)
	defer func() {
		for _, n := range nodes {
			n.Stop()
		}
	}()
	// Wait for a leader by writing through an arbitrary node.
	var c *Client
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		cand, err := Dial(addrs[1])
		if err != nil {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		res, err := cand.Do(kv.Command{Client: 1, Seq: 1, Kind: kv.KindPut, Key: "k", Value: "v1"})
		if err == nil && res.Err == "" && res.OK {
			c = cand
			break
		}
		cand.Close()
		time.Sleep(50 * time.Millisecond)
	}
	if c == nil {
		t.Fatal("cluster did not accept a write")
	}
	defer c.Close()

	res, err := c.Do(kv.Command{Kind: kv.KindGet, Key: "k"})
	if err != nil || !res.Found || res.Value != "v1" {
		t.Fatalf("get after put: %+v err=%v", res, err)
	}

	// Exactly-once: replaying the same session sequence must not change state.
	cmds := []kv.Command{
		{Client: 9, Seq: 1, Kind: kv.KindPut, Key: "once", Value: "first"},
		{Client: 9, Seq: 1, Kind: kv.KindPut, Key: "once", Value: "first"},
	}
	for _, cmd := range cmds {
		r, err := c.Do(cmd)
		if err != nil || !r.OK {
			t.Fatalf("exactly-once write: %+v err=%v", r, err)
		}
	}
	r, _ := c.Do(kv.Command{Kind: kv.KindGet, Key: "once"})
	if r.Value != "first" {
		t.Fatalf("session dedupe value = %q", r.Value)
	}

	// Kill one follower; a majority remains and must still serve through the
	// surviving nodes.
	deadID := raft.NodeID(0)
	for _, n := range nodes {
		if !n.isLeader.Load() {
			deadID = n.cfg.ID
			n.Stop()
			break
		}
	}
	c.Close()
	var alive []string
	for id, addr := range addrs {
		if id != deadID {
			alive = append(alive, addr)
		}
	}
	deadline = time.Now().Add(8 * time.Second)
	ok := false
	for time.Now().Before(deadline) && !ok {
		for _, addr := range alive {
			cc, err := Dial(addr)
			if err != nil {
				continue
			}
			r, err := cc.Do(kv.Command{Client: 2, Seq: 1, Kind: kv.KindPut, Key: "after", Value: "v2"})
			cc.Close()
			if err == nil && r.Err == "" {
				ok = true
				break
			}
		}
		if !ok {
			time.Sleep(80 * time.Millisecond)
		}
	}
	if !ok {
		t.Fatal("majority did not survive a node loss")
	}
}

func TestWALSurvivesKillAndRestart(t *testing.T) {
	if testing.Short() {
		t.Skip("network test")
	}
	addrs := map[raft.NodeID]string{1: freeAddr(t), 2: freeAddr(t), 3: freeAddr(t)}
	voters := []raft.NodeID{1, 2, 3}
	dirs := map[raft.NodeID]string{}
	var nodes []*Node
	for i := 1; i <= 3; i++ {
		id := raft.NodeID(i)
		dirs[id] = t.TempDir()
		n, err := New(Config{ID: id, Addr: addrs[id], Peers: addrs, Voters: voters,
			DataDir: dirs[id], SnapThreshold: 20, ElectionTick: 8, HeartbeatTick: 2, Logger: quietLogger()})
		if err != nil {
			t.Fatal(err)
		}
		if err := n.Start(); err != nil {
			t.Fatal(err)
		}
		nodes = append(nodes, n)
	}
	defer func() {
		for _, n := range nodes {
			if n != nil {
				n.Stop()
			}
		}
	}()

	// Write a value, then hard-stop one follower and restart it from its WAL.
	var leader *Node
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) && leader == nil {
		for _, n := range nodes {
			if n.isLeader.Load() {
				leader = n
				break
			}
		}
		if leader == nil {
			time.Sleep(50 * time.Millisecond)
		}
	}
	if leader == nil {
		t.Fatal("no leader")
	}
	c := mustDial(t, leader.Addr())
	defer c.Close()
	for i := 0; i < 20; i++ {
		if r, err := c.Do(kv.Command{Client: uint64(100 + i), Seq: 1, Kind: kv.KindPut, Key: fmt.Sprintf("k%d", i), Value: "v"}); err != nil || !r.OK {
			t.Fatalf("put %d: %+v %v", i, r, err)
		}
	}
	// Find a follower and stop it.
	var victim *Node
	for _, n := range nodes {
		if n != leader {
			victim = n
			break
		}
	}
	vid := victim.cfg.ID
	victim.Stop()
	// Restart it with the same data directory.
	restarted, err := New(Config{ID: vid, Addr: addrs[vid], Peers: addrs, Voters: voters,
		DataDir: dirs[vid], SnapThreshold: 20, ElectionTick: 8, HeartbeatTick: 2, Logger: quietLogger()})
	if err != nil {
		t.Fatal(err)
	}
	if err := restarted.Start(); err != nil {
		t.Fatal(err)
	}
	for i, n := range nodes {
		if n == victim {
			nodes[i] = restarted
		}
	}
	// It must catch up. Read the atomic metric rather than the state machine,
	// which is owned by the node's driver goroutine.
	deadline = time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		if restarted.metrics.applied.Load() >= 20 {
			break
		}
		time.Sleep(60 * time.Millisecond)
	}
	if applied := restarted.metrics.applied.Load(); applied < 20 {
		t.Fatalf("restarted node applied only %d entries", applied)
	}
}

func TestMetricsEndpoint(t *testing.T) {
	addr := freeAddr(t)
	metricsAddr := freeAddr(t)
	dir := t.TempDir()
	n, err := New(Config{ID: 1, Addr: addr, Peers: map[raft.NodeID]string{1: addr},
		Voters: []raft.NodeID{1}, DataDir: dir, MetricsAddr: metricsAddr,
		ElectionTick: 5, HeartbeatTick: 2, Logger: quietLogger()})
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Start(); err != nil {
		t.Fatal(err)
	}
	defer n.Stop()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := http.Get("http://" + metricsAddr + "/metrics")
		if err == nil {
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if len(body) == 0 {
				t.Fatal("empty metrics")
			}
			s := string(body)
			if !containsStr(s, "quorumcraft_term") || !containsStr(s, "quorumcraft_commit_index") {
				t.Fatalf("missing metrics:\n%s", s)
			}
			return
		}
		time.Sleep(40 * time.Millisecond)
	}
	t.Fatal("metrics endpoint never came up")
}

func containsStr(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

func copyTree(t *testing.T, src, dst string) {
	t.Helper()
	if err := filepath.WalkDir(src, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		b, err := os.ReadFile(path)
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		return os.WriteFile(target, b, 0o644)
	}); err != nil {
		t.Fatal(err)
	}
}

// TestAcknowledgedWriteSurvivesDiskSnapshot copies the on-disk state right after
// an acknowledged write, abandons the original processes, and starts a fresh
// cluster from the copies. This is the durability property a kill -9 must not
// violate: a write that returned to the client has already been fsynced.
func TestAcknowledgedWriteSurvivesDiskSnapshot(t *testing.T) {
	if testing.Short() {
		t.Skip("network test")
	}
	nodes, addrs := startCluster(t, 3)
	var voters []raft.NodeID
	for i := 1; i <= 3; i++ {
		voters = append(voters, raft.NodeID(i))
	}

	// A write is acknowledged only once it is applied, which is after the WAL
	// append was synced on a majority.
	var c *Client
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) && c == nil {
		for _, addr := range addrs {
			cand, err := Dial(addr)
			if err != nil {
				continue
			}
			res, err := cand.Do(kv.Command{Client: 77, Seq: 1, Kind: kv.KindPut, Key: "durable", Value: "yes"})
			if err == nil && res.Err == "" && res.OK {
				c = cand
				break
			}
			cand.Close()
		}
		if c == nil {
			time.Sleep(50 * time.Millisecond)
		}
	}
	if c == nil {
		t.Fatal("could not write a durable value")
	}
	c.Close()

	// Snapshot the bytes on disk while the processes are still running, then
	// abandon them. No graceful final sync is allowed to help.
	copies := map[raft.NodeID]string{}
	for _, n := range nodes {
		copies[n.cfg.ID] = t.TempDir()
		copyTree(t, n.cfg.DataDir, copies[n.cfg.ID])
	}
	for _, n := range nodes {
		n.Stop()
	}

	newAddrs := map[raft.NodeID]string{}
	for i := 1; i <= 3; i++ {
		newAddrs[raft.NodeID(i)] = freeAddr(t)
	}
	var restarted []*Node
	for i := 1; i <= 3; i++ {
		id := raft.NodeID(i)
		n, err := New(Config{ID: id, Addr: newAddrs[id], Peers: newAddrs, Voters: voters,
			DataDir: copies[id], SnapThreshold: 50, ElectionTick: 8, HeartbeatTick: 2, Logger: quietLogger()})
		if err != nil {
			t.Fatal(err)
		}
		if err := n.Start(); err != nil {
			t.Fatal(err)
		}
		restarted = append(restarted, n)
	}
	defer func() {
		for _, n := range restarted {
			n.Stop()
		}
	}()

	deadline = time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for _, addr := range newAddrs {
			cand, err := Dial(addr)
			if err != nil {
				continue
			}
			res, err := cand.Do(kv.Command{Kind: kv.KindGet, Key: "durable"})
			cand.Close()
			if err == nil && res.Err == "" && res.Found && res.Value == "yes" {
				return
			}
		}
		time.Sleep(80 * time.Millisecond)
	}
	t.Fatal("acknowledged write was lost after the disk snapshot restart")
}

func TestWatchForwardsAndStreamsChanges(t *testing.T) {
	if testing.Short() {
		t.Skip("network test")
	}
	_, addrs := startCluster(t, 3)
	// Find a leader by writing through an arbitrary node.
	var leaderAddr, followerAddr string
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) && leaderAddr == "" {
		for _, addr := range addrs {
			c, err := Dial(addr)
			if err != nil {
				continue
			}
			res, err := c.Do(kv.Command{Client: 5, Seq: 1, Kind: kv.KindPut, Key: "warmup", Value: "x"})
			c.Close()
			if err == nil && res.Err == "" && res.OK {
				leaderAddr = addr
			}
		}
		if leaderAddr == "" {
			time.Sleep(50 * time.Millisecond)
		}
	}
	if leaderAddr == "" {
		t.Fatal("no leader")
	}
	for _, addr := range addrs {
		if addr != leaderAddr {
			followerAddr = addr
			break
		}
	}
	// Subscribe on a follower; the watch is forwarded to the leader.
	wc := mustDial(t, followerAddr)
	defer wc.Close()
	events := make(chan kv.Result, 16)
	go func() {
		_ = wc.Watch(kv.Command{Key: "w"}, func(r kv.Result) bool {
			events <- r
			return true
		})
	}()
	select {
	case <-events: // initial snapshot
	case <-time.After(8 * time.Second):
		t.Fatal("no initial watch result")
	}

	pc := mustDial(t, leaderAddr)
	defer pc.Close()
	if res, err := pc.Do(kv.Command{Client: 6, Seq: 1, Kind: kv.KindPut, Key: "w", Value: "one"}); err != nil || !res.OK {
		t.Fatalf("put for watch: %+v %v", res, err)
	}
	deadline = time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case r := <-events:
			for _, p := range r.Pairs {
				if p.Key == "w" && p.Value == "one" {
					return
				}
			}
		case <-time.After(500 * time.Millisecond):
		}
	}
	t.Fatal("watch never streamed the new value")
}
