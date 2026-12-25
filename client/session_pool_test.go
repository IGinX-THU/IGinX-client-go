package client

import (
	"errors"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/THUIGinX/IGinX-client-go/rpc"
)

func newTestPool(t *testing.T, size int, timeout time.Duration, servers ...*fakeServer) *SessionPool {
	t.Helper()
	config := SessionPoolConfig{MaxSize: size, WaitTimeout: timeout}
	for _, server := range servers {
		if server.handle == nil {
			server.handle = func(interface{}) (interface{}, error) { return replicaNum(1), nil }
		}
		host, port := server.address()
		config.Endpoints = append(config.Endpoints, Endpoint{Host: host, Port: port})
	}
	pool, err := NewSessionPoolWithConfig(config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pool.Close() })
	return pool
}

func getReplicaNum(session *Session) error {
	_, err := session.GetReplicaNum()
	return err
}

func TestPoolLimitsAndReusesSessions(t *testing.T) {
	server := startFakeServer(t, 1)
	var running, most int32
	server.handle = func(interface{}) (interface{}, error) {
		now := atomic.AddInt32(&running, 1)
		for old := atomic.LoadInt32(&most); now > old && !atomic.CompareAndSwapInt32(&most, old, now); old = atomic.LoadInt32(&most) {
		}
		time.Sleep(5 * time.Millisecond)
		atomic.AddInt32(&running, -1)
		return replicaNum(1), nil
	}
	pool := newTestPool(t, 3, time.Minute, server)

	var group sync.WaitGroup
	for i := 0; i < 30; i++ {
		group.Add(1)
		go func() {
			defer group.Done()
			if err := pool.Do(getReplicaNum); err != nil {
				t.Error(err)
			}
		}()
	}
	group.Wait()

	opened, _ := server.sessions()
	if most < 2 || most > 3 || len(opened) > 3 {
		t.Fatalf("%d requests at once on %d sessions", most, len(opened))
	}
	if pool.AvailableSize() != len(opened) || pool.OccupiedSize() != 0 || len(pool.GetSessionIDs()) != len(opened) {
		t.Fatalf("%d available, %d occupied, ids %v", pool.AvailableSize(), pool.OccupiedSize(), pool.GetSessionIDs())
	}
}

func TestPoolTimeoutAndClose(t *testing.T) {
	server := startFakeServer(t, 1)
	pool := newTestPool(t, 1, 20*time.Millisecond, server)

	session, err := pool.Get()
	if err != nil || pool.OccupiedSize() != 1 {
		t.Fatal(err)
	}
	if _, err = pool.Get(); !errors.Is(err, ErrPoolTimeout) {
		t.Fatalf("unexpected error: %v", err)
	}
	pool.Put(session)
	pool.Put(session) // must not free another slot, or make the session available twice
	pool.Put(NewSessionWithDefaultUser("127.0.0.1", "1"))
	if pool.AvailableSize() != 1 {
		t.Fatalf("%d available", pool.AvailableSize())
	}

	// closing wakes up who waits for a session
	pool = newTestPool(t, 1, time.Minute, server)
	if session, err = pool.Get(); err != nil {
		t.Fatal(err)
	}
	waiting := make(chan error)
	go func() {
		_, err := pool.Get()
		waiting <- err
	}()
	time.Sleep(20 * time.Millisecond)
	if err = pool.Close(); err != nil {
		t.Fatal(err)
	}
	if err = <-waiting; !errors.Is(err, ErrPoolClosed) {
		t.Fatalf("unexpected error: %v", err)
	}
	if !pool.IsClosed() || !session.IsClosed() {
		t.Fatal("the pool and its sessions should be closed")
	}
	pool.Put(session)
	if err = pool.Do(getReplicaNum); !errors.Is(err, ErrPoolClosed) || pool.AvailableSize() != 0 {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestPoolRetriesOnlyConnectionFailures(t *testing.T) {
	server := startFakeServer(t, 1)
	pool := newTestPool(t, 4, time.Minute, server)

	// leave 4 idle sessions behind, more than there are attempts, and break them all
	var sessions []*Session
	for i := 0; i < 4; i++ {
		session, err := pool.Get()
		if err != nil {
			t.Fatal(err)
		}
		sessions = append(sessions, session)
	}
	for _, session := range sessions {
		pool.Put(session)
	}
	server.dropConnections()

	calls := 0
	err := pool.Do(func(session *Session) error {
		calls++
		return getReplicaNum(session)
	})
	if err != nil || calls != 2 || pool.AvailableSize() != 1 {
		t.Fatalf("%d calls, %d available, %v", calls, pool.AvailableSize(), err)
	}

	// answers of the server and errors of the operation itself are final
	server.handle = func(interface{}) (interface{}, error) {
		return &rpc.GetReplicaNumResp{Status: failure(400, "no")}, nil
	}
	var statusErr *StatusError
	calls = 0
	err = pool.Do(func(session *Session) error {
		calls++
		return getReplicaNum(session)
	})
	if !errors.As(err, &statusErr) || calls != 1 || pool.AvailableSize() != 1 {
		t.Fatalf("%d calls, %d available, %v", calls, pool.AvailableSize(), err)
	}

	// a panic must not cost the pool a session
	func() {
		defer func() { _ = recover() }()
		_ = pool.Do(func(*Session) error { panic("oops") })
	}()
	if pool.AvailableSize() != 1 || pool.OccupiedSize() != 0 {
		t.Fatalf("%d available, %d occupied", pool.AvailableSize(), pool.OccupiedSize())
	}

	// give up in the end
	calls = 0
	err = pool.Do(func(session *Session) error {
		calls++
		server.dropConnections()
		return getReplicaNum(session)
	})
	if err == nil || calls != 3 || pool.AvailableSize() != 0 {
		t.Fatalf("%d calls, %d available, %v", calls, pool.AvailableSize(), err)
	}
}

func TestPoolEndpoints(t *testing.T) {
	first, second := startFakeServer(t, 1), startFakeServer(t, 100)
	pool := newTestPool(t, 4, time.Minute, first, second)
	var sessions []*Session
	for i := 0; i < 4; i++ {
		session, err := pool.Get()
		if err != nil {
			t.Fatal(err)
		}
		sessions = append(sessions, session)
	}
	if ids := pool.GetSessionIDs(); !reflect.DeepEqual(ids, []int64{1, 2, 100, 101}) {
		t.Fatalf("sessions are not balanced: %v", ids)
	}
	for _, session := range sessions {
		pool.Put(session)
	}

	// an endpoint that is down is skipped
	first.stop()
	pool = newTestPool(t, 2, time.Minute, first, second)
	for i := 0; i < 2; i++ {
		session, err := pool.Get()
		if err != nil {
			t.Fatal(err)
		}
		if _, port := second.address(); session.GetPort() != port {
			t.Fatal("not a session with the endpoint that is up")
		}
	}

	// limits of the endpoints
	host, port := second.address()
	pool, err := NewSessionPoolWithConfig(SessionPoolConfig{
		Endpoints:   []Endpoint{{Host: host, Port: port, MaxSessions: 1}},
		WaitTimeout: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if _, err = pool.Get(); err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Get(); !errors.Is(err, ErrPoolTimeout) {
		t.Fatalf("unexpected error: %v", err)
	}

	for _, config := range []SessionPoolConfig{
		{},
		{Endpoints: []Endpoint{{}}, MaxSize: -1},
		{Endpoints: []Endpoint{{MaxSessions: -1}}},
	} {
		if _, err := NewSessionPoolWithConfig(config); err == nil {
			t.Errorf("expected an error for %v", config)
		}
	}
}

// Connections that fail while many goroutines use the pool must neither lose nor mix up requests.
func TestPoolUnderLoadWhileConnectionsFail(t *testing.T) {
	server := startFakeServer(t, 1)
	server.handle = func(req interface{}) (interface{}, error) {
		num := int64(len(req.(*rpc.ExecuteSqlReq).Statement))
		return &rpc.ExecuteSqlResp{Status: ok(), Type: rpc.SqlType_CountPoints, PointsNum: &num}, nil
	}
	host, port := server.address()
	pool, err := NewSessionPool(host, port, "user", "secret")
	must(t, err)
	defer pool.Close()

	var done int32
	var group sync.WaitGroup
	for i := 1; i <= 2*DefaultPoolSize; i++ {
		group.Add(1)
		go func(length int) {
			defer group.Done()
			for j := 0; j < 50; j++ {
				err := pool.Do(func(session *Session) error {
					dataSet, err := session.ExecuteSQL(string(make([]byte, length)))
					if err == nil && dataSet.GetPointsNum() != int64(length) {
						t.Errorf("request %d got %d", length, dataSet.GetPointsNum())
					}
					return err
				})
				if err != nil {
					t.Error(err)
				}
				atomic.AddInt32(&done, 1)
			}
		}(i)
	}
	// twice, as a request is given up after 3 attempts
	for _, at := range []int32{200, 600} {
		for atomic.LoadInt32(&done) < at {
			time.Sleep(time.Millisecond)
		}
		server.dropConnections()
	}
	group.Wait()
	equal(t, done, int32(50*2*DefaultPoolSize))
	equal(t, pool.OccupiedSize(), 0)
	equal(t, server.login.GetUsername(), "user")
}

func TestPoolConfigInvalid(t *testing.T) {
	endpoint := []Endpoint{{Host: "h", Port: "1"}}
	for name, config := range map[string]SessionPoolConfig{
		"no endpoint":         {},
		"size":                {Endpoints: endpoint, MaxSize: -1},
		"timeout":             {Endpoints: endpoint, WaitTimeout: -1},
		"size of an endpoint": {Endpoints: []Endpoint{{Host: "h", Port: "1", MaxSessions: -1}}},
	} {
		if _, err := NewSessionPoolWithConfig(config); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}
