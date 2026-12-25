package client

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

const (
	DefaultPoolSize        = 10
	DefaultPoolWaitTimeout = time.Minute

	poolMaxAttempts = 3
)

// Endpoint is an IGinX that a SessionPool can connect to.
type Endpoint struct {
	Host     string
	Port     string
	Username string // DefaultUsername if empty
	Password string // DefaultPassword if both this and Username are empty

	// MaxSessions limits the sessions of the pool on this endpoint, 0 means no limit.
	MaxSessions int
}

type SessionPoolConfig struct {
	// Endpoints are the IGinXes the pool spreads its sessions over.
	Endpoints []Endpoint
	// MaxSize is the number of sessions that can be in use at the same time, DefaultPoolSize if 0.
	MaxSize int
	// WaitTimeout is how long to wait for a session if all are in use, DefaultPoolWaitTimeout if 0.
	WaitTimeout time.Duration
}

// SessionPool shares sessions between goroutines. Sessions are opened when they are needed, and
// kept open for later use.
type SessionPool struct {
	endpoints   []Endpoint
	waitTimeout time.Duration

	// slots holds a token for each session that is in use. It must not be waited for with mu held.
	slots chan struct{}
	done  chan struct{} // closed with the pool

	mu       sync.Mutex
	idle     []*Session
	occupied map[*Session]struct{}
	origins  map[*Session]int // the endpoint of every session, including the ones being opened
	closed   bool
}

// NewSessionPool returns a pool of at most DefaultPoolSize sessions with a single IGinX.
func NewSessionPool(host, port, username, password string) (*SessionPool, error) {
	return NewSessionPoolWithConfig(SessionPoolConfig{
		Endpoints: []Endpoint{{Host: host, Port: port, Username: username, Password: password}},
	})
}

func NewSessionPoolWithConfig(config SessionPoolConfig) (*SessionPool, error) {
	if len(config.Endpoints) == 0 {
		return nil, errors.New("a session pool needs at least one endpoint")
	}
	if config.MaxSize < 0 || config.WaitTimeout < 0 {
		return nil, errors.New("the size and the timeout of a session pool cannot be negative")
	}

	size := config.MaxSize
	if size == 0 {
		size = DefaultPoolSize
	}
	timeout := config.WaitTimeout
	if timeout == 0 {
		timeout = DefaultPoolWaitTimeout
	}

	endpoints := append([]Endpoint(nil), config.Endpoints...)
	capacity := 0
	for i := range endpoints {
		endpoint := &endpoints[i]
		if endpoint.Username == "" && endpoint.Password == "" {
			endpoint.Username, endpoint.Password = DefaultUsername, DefaultPassword
		}
		if endpoint.MaxSessions < 0 {
			return nil, errors.New("the number of sessions of an endpoint cannot be negative")
		}
		if endpoint.MaxSessions == 0 {
			capacity = size
		}
		capacity += endpoint.MaxSessions
	}
	if capacity < size {
		size = capacity
	}

	return &SessionPool{
		endpoints:   endpoints,
		waitTimeout: timeout,
		slots:       make(chan struct{}, size),
		done:        make(chan struct{}),
		occupied:    make(map[*Session]struct{}),
		origins:     make(map[*Session]int),
	}, nil
}

// Do runs an operation with a session of the pool. If the connection of the session fails, the
// operation is run again from the start with another session, up to 3 times in total: it may thus
// have been carried out more than once. A failure IGinX answers with is returned right away.
//
// The session, and any StreamDataSet obtained from it, must not be used after the operation.
func (p *SessionPool) Do(operation func(session *Session) error) error {
	var err error
	for i := 0; i < poolMaxAttempts; i++ {
		var retry bool
		if retry, err = p.try(operation); !retry {
			return err
		}
	}
	return fmt.Errorf("operation failed %d times: %w", poolMaxAttempts, err)
}

func (p *SessionPool) try(operation func(session *Session) error) (retry bool, err error) {
	session, err := p.Get()
	if err != nil {
		return false, err
	}
	defer p.Put(session) // even if the operation panics

	err = operation(session)
	return err != nil && !session.isUsable(), err
}

// Get takes a session out of the pool, waiting for one if all are in use. It has to be given back
// with Put. Prefer Do, unless the session is needed for longer than a function call.
func (p *SessionPool) Get() (*Session, error) {
	timer := time.NewTimer(p.waitTimeout)
	defer timer.Stop()
	select {
	case p.slots <- struct{}{}:
	case <-p.done:
		return nil, ErrPoolClosed
	case <-timer.C:
		return nil, ErrPoolTimeout
	}

	session, err := p.takeOrOpen()
	if err != nil {
		<-p.slots
		return nil, err
	}
	return session, nil
}

// Put gives a session back to the pool. The pool drops it if it was closed or its connection
// failed. In the latter case it also drops the idle sessions with the same endpoint: they do not
// survive a restart of IGinX either, and would make further attempts fail one by one.
func (p *SessionPool) Put(session *Session) {
	usable, broken := session.isUsable(), session.isBroken()

	p.mu.Lock()
	if _, ok := p.occupied[session]; !ok {
		p.mu.Unlock()
		return // not of this pool, or already given back
	}
	delete(p.occupied, session)
	var stale []*Session
	if broken {
		stale = p.removeIdle(p.origins[session])
	}
	keep := usable && !p.closed
	if keep {
		p.idle = append(p.idle, session)
	} else {
		delete(p.origins, session)
	}
	p.mu.Unlock()

	if !keep {
		_ = session.Close()
	}
	for _, idle := range stale {
		idle.abandon()
	}
	<-p.slots
}

// removeIdle takes the idle sessions with an endpoint out of the pool. mu has to be held.
func (p *SessionPool) removeIdle(endpoint int) []*Session {
	var kept, removed []*Session
	for _, session := range p.idle {
		if p.origins[session] == endpoint {
			removed = append(removed, session)
			delete(p.origins, session)
		} else {
			kept = append(kept, session)
		}
	}
	p.idle = kept
	return removed
}

func (p *SessionPool) takeOrOpen() (*Session, error) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, ErrPoolClosed
	}
	if last := len(p.idle) - 1; last >= 0 {
		session := p.idle[last]
		p.idle = p.idle[:last]
		p.occupied[session] = struct{}{}
		p.mu.Unlock()
		return session, nil
	}
	p.mu.Unlock()

	// try all endpoints before giving up, as one of them may be down
	err := errors.New("no endpoint can take another session")
	tried := make(map[int]bool)
	for {
		session, index := p.reserve(tried)
		if session == nil {
			return nil, err
		}
		tried[index] = true

		// this takes a while, so it is done without holding the lock
		if openErr := session.Open(); openErr != nil {
			err = fmt.Errorf("failed to open a session with %s:%s: %w", p.endpoints[index].Host, p.endpoints[index].Port, openErr)
			p.mu.Lock()
			delete(p.origins, session)
			p.mu.Unlock()
			continue
		}

		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			_ = session.Close()
			return nil, ErrPoolClosed
		}
		p.occupied[session] = struct{}{}
		p.mu.Unlock()
		return session, nil
	}
}

// reserve returns a session, not open yet, with the endpoint that has the fewest sessions among
// those not tried, or nil if there is none left.
func (p *SessionPool) reserve(tried map[int]bool) (*Session, int) {
	p.mu.Lock()
	defer p.mu.Unlock()

	load := make([]int, len(p.endpoints))
	for _, index := range p.origins {
		load[index]++
	}
	best := -1
	for i, endpoint := range p.endpoints {
		if tried[i] || (endpoint.MaxSessions > 0 && load[i] >= endpoint.MaxSessions) {
			continue
		}
		if best == -1 || load[i] < load[best] {
			best = i
		}
	}
	if best == -1 {
		return nil, -1
	}

	endpoint := p.endpoints[best]
	session := NewSession(endpoint.Host, endpoint.Port, endpoint.Username, endpoint.Password)
	p.origins[session] = best
	return session, best
}

// Close closes the pool and all of its sessions. It waits for the requests that are running.
func (p *SessionPool) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	close(p.done)
	sessions := p.idle
	for session := range p.occupied {
		sessions = append(sessions, session)
	}
	p.idle = nil
	p.mu.Unlock()

	var err error
	for _, session := range sessions {
		if closeErr := session.Close(); err == nil {
			err = closeErr
		}
	}
	return err
}

func (p *SessionPool) IsClosed() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.closed
}

// AvailableSize returns the number of sessions that are open and not in use.
func (p *SessionPool) AvailableSize() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.idle)
}

// OccupiedSize returns the number of sessions that are in use.
func (p *SessionPool) OccupiedSize() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.occupied)
}

// GetSessionIDs returns the ids of all sessions of the pool in ascending order.
func (p *SessionPool) GetSessionIDs() []int64 {
	p.mu.Lock()
	sessions := append([]*Session(nil), p.idle...)
	for session := range p.occupied {
		sessions = append(sessions, session)
	}
	p.mu.Unlock()

	// a session may be busy with a request, so the ids are read without holding the lock
	ids := make([]int64, 0, len(sessions))
	for _, session := range sessions {
		ids = append(ids, session.GetSessionId())
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}
