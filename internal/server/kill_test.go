package server

import (
	"errors"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/VideoGameOutlaw/quorumcraft/internal/kv"
	"github.com/VideoGameOutlaw/quorumcraft/internal/raft"
)

// TestMain lets the test binary act as one server of a cluster, so that the test
// can kill a real process.
func TestMain(m *testing.M) {
	if os.Getenv("QUORUM_NODE_ID") == "" {
		os.Exit(m.Run())
	}
	id, _ := strconv.Atoi(os.Getenv("QUORUM_NODE_ID"))
	peers, err := PeerMap(strings.Split(os.Getenv("QUORUM_PEERS"), ","))
	if err != nil {
		panic(err)
	}
	n, err := New(Config{
		ID: raft.NodeID(id), Addr: peers[raft.NodeID(id)], Peers: peers, DataDir: os.Getenv("QUORUM_DATA"),
		SnapThreshold: 30, ElectionTick: 10, HeartbeatTick: 2, Logger: quietLogger(),
	})
	if err == nil {
		err = n.Start()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "node:", err)
		os.Exit(3)
	}
	select {}
}

// TestKillNineLosesNoAcknowledgedWrite runs three processes over TCP and kills
// them with SIGKILL, one at a time and all at once, while clients write. Every
// acknowledged write must be readable at the end, and a counter that is advanced
// by compare-and-swap must show each acknowledged step exactly once.
func TestKillNineLosesNoAcknowledgedWrite(t *testing.T) {
	if testing.Short() {
		t.Skip("network test")
	}
	addrs := map[int]string{}
	var peerArgs []string
	for id := 1; id <= 3; id++ {
		addrs[id] = freeAddr(t)
		peerArgs = append(peerArgs, fmt.Sprintf("%d=%s", id, addrs[id]))
	}
	dirs := map[int]string{1: t.TempDir(), 2: t.TempDir(), 3: t.TempDir()}
	procs := map[int]*exec.Cmd{}
	start := func(id int) {
		cmd := exec.Command(os.Args[0])
		cmd.Env = append(os.Environ(),
			"QUORUM_NODE_ID="+strconv.Itoa(id), "QUORUM_PEERS="+strings.Join(peerArgs, ","), "QUORUM_DATA="+dirs[id])
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		procs[id] = cmd
	}
	kill := func(id int) {
		procs[id].Process.Signal(syscall.SIGKILL)
		procs[id].Wait()
	}
	for id := 1; id <= 3; id++ {
		start(id)
	}
	defer func() {
		for id := range procs {
			kill(id)
		}
	}()

	// do retries one command, under one session and sequence, until it is
	// answered.
	do := func(cmd kv.Command, deadline time.Time) (kv.Result, error) {
		for i := 0; time.Now().Before(deadline); i++ {
			c, err := Dial(addrs[1+(int(cmd.Client)+i)%3])
			if err == nil {
				res, err := c.Do(cmd)
				c.Close()
				if err == nil && res.Err == "" {
					return res, nil
				}
			}
			time.Sleep(20 * time.Millisecond)
		}
		return kv.Result{}, errors.New("no answer")
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	const writers = 4
	acked := make([]int, writers)
	errs := make(chan error, writers)
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			key := fmt.Sprintf("counter-%d", w)
			old := ""
			for i := 1; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				cmd := kv.Command{Client: uint64(1000 + w), Seq: uint64(i), Kind: kv.KindCAS, Key: key, Old: old, Value: strconv.Itoa(i)}
				if i == 1 {
					cmd.Kind = kv.KindPut
				}
				res, err := do(cmd, time.Now().Add(40*time.Second))
				if err != nil || !res.OK {
					errs <- fmt.Errorf("writer %d step %d: %+v %v", w, i, res, err)
					return
				}
				old = cmd.Value
				acked[w] = i
			}
		}()
	}
	rng := rand.New(rand.NewSource(1))
	kills := 0
	for round := 0; round < 8; round++ {
		time.Sleep(700 * time.Millisecond)
		ids := []int{1 + rng.Intn(3)}
		if round%4 == 3 {
			ids = []int{1, 2, 3}
		}
		for _, id := range ids {
			kill(id)
			kills++
		}
		time.Sleep(150 * time.Millisecond)
		for _, id := range ids {
			start(id)
		}
	}
	close(stop)
	wg.Wait()
	select {
	case err := <-errs:
		t.Fatal(err)
	default:
	}
	total := 0
	for w := 0; w < writers; w++ {
		res, err := do(kv.Command{Client: uint64(w), Kind: kv.KindGet, Key: fmt.Sprintf("counter-%d", w)}, time.Now().Add(20*time.Second))
		if err != nil || res.Value != strconv.Itoa(acked[w]) {
			t.Fatalf("writer %d acknowledged %d, cluster has %q (%v)", w, acked[w], res.Value, err)
		}
		total += acked[w]
	}
	if total < 20 {
		t.Fatalf("only %d writes were acknowledged", total)
	}
	t.Logf("%d acknowledged writes survived %d SIGKILLs", total, kills)
}

// A server whose disk fails must go silent, not keep acknowledging. The other
// two carry on.
func TestDiskFailureIsFailStop(t *testing.T) {
	if testing.Short() {
		t.Skip("network test")
	}
	nodes, addrs := startCluster(t, 3)
	waitLeader(t, addrs, 10*time.Second).Close()
	var victim *Node
	for _, n := range nodes {
		if n.isLeader.Load() {
			victim = n
		}
	}
	if victim == nil {
		t.Skip("leadership moved")
	}
	victim.wal.Close() // every later write fails
	var res kv.Result
	var err error
	ok := false
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline) && !ok; time.Sleep(50 * time.Millisecond) {
		for id, addr := range addrs {
			if id == victim.cfg.ID {
				continue
			}
			c, derr := Dial(addr)
			if derr != nil {
				continue
			}
			res, err = c.Do(kv.Command{Client: 3, Seq: 1, Kind: kv.KindPut, Key: "k", Value: "v"})
			c.Close()
			ok = ok || (err == nil && res.OK)
		}
	}
	if !ok {
		t.Fatalf("the healthy majority did not take over: %+v %v", res, err)
	}
	if !victim.stopped.Load() || victim.metrics.persistErrs.Load() == 0 {
		t.Fatal("the server with the failed disk is still running")
	}
}

// Requests without a session used to share one slot: the second was never
// proposed, and answered with the first one's result.
func TestWritesWithoutASessionAreAllExecuted(t *testing.T) {
	if testing.Short() {
		t.Skip("network test")
	}
	nodes, addrs := startCluster(t, 3)
	waitLeader(t, addrs, 10*time.Second).Close()
	var leader *Node
	for _, n := range nodes {
		if n.isLeader.Load() {
			leader = n
		}
	}
	if leader == nil {
		t.Skip("leadership moved")
	}
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := Dial(leader.Addr())
			if err != nil {
				t.Error(err)
				return
			}
			defer c.Close()
			if r, err := c.Do(kv.Command{Kind: kv.KindPut, Key: fmt.Sprintf("s%02d", i), Value: "v"}); err != nil || !r.OK {
				t.Errorf("put %d: %+v %v", i, r, err)
			}
		}()
	}
	wg.Wait()
	c := mustDial(t, leader.Addr())
	defer c.Close()
	r, err := c.Do(kv.Command{Kind: kv.KindScan, Key: "s"})
	if err != nil || len(r.Pairs) != 20 {
		t.Fatalf("%d of 20 writes exist: %v", len(r.Pairs), err)
	}
}

// A command that cannot be framed for the peers used to be accepted, and then
// nothing behind it ever replicated.
func TestOversizedCommandsAreRefusedAndLargeOnesReplicate(t *testing.T) {
	if testing.Short() {
		t.Skip("network test")
	}
	_, addrs := startCluster(t, 3)
	c := waitLeader(t, addrs, 10*time.Second)
	defer c.Close()
	if r, err := c.Do(kv.Command{Client: 1, Seq: 1, Kind: kv.KindPut, Key: "big", Value: strings.Repeat("x", MaxCommand+1)}); err != nil || r.Err != ErrTooLarge.Error() {
		t.Fatalf("%q %v", r.Err, err)
	}
	for i := 0; i < 12; i++ { // together more than one frame
		r, err := c.Do(kv.Command{Client: uint64(10 + i), Seq: 1, Kind: kv.KindPut, Key: fmt.Sprintf("k%d", i), Value: strings.Repeat("y", 900<<10)})
		if err != nil || !r.OK {
			t.Fatalf("put %d: %q %v", i, r.Err, err)
		}
	}
}
