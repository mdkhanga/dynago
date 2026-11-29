// Package members tracks which nodes are in the cluster using a gossip-style
// heartbeat failure detector. It does no networking: the caller gossips
// Members() to peers and feeds what it receives into Merge().
package members

import (
	"fmt"
	"math/rand/v2"
	"sort"
	"sync"
	"time"
)

// State is a member's liveness as seen by this node.
type State int

const (
	Alive   State = iota // heartbeat increased recently
	Suspect              // no increase for SuspectAfter; still a member
	Dead                 // no increase for DeadAfter; kept as a tombstone, never gossiped
)

func (s State) String() string {
	switch s {
	case Alive:
		return "alive"
	case Suspect:
		return "suspect"
	case Dead:
		return "dead"
	}
	return fmt.Sprintf("State(%d)", int(s))
}

// Member is one node as seen by this node.
//
// ID, Addr and Heartbeat are facts about the node and are what gossip carries.
// State and the unexported times are this node's own opinion, measured with
// its local clock; they are never taken from gossip.
type Member struct {
	ID        string
	Addr      string // host:grpcPort
	Heartbeat uint64
	State     State

	updated time.Time // local time the heartbeat last increased
	diedAt  time.Time // local time the member was marked dead
}

// Timeouts control the failure detector. Idle time is measured with the
// local clock since a member's heartbeat last increased.
type Timeouts struct {
	SuspectAfter time.Duration
	DeadAfter    time.Duration
	ForgetAfter  time.Duration // how long a dead member is kept as a tombstone
}

var DefaultTimeouts = Timeouts{
	SuspectAfter: 5 * time.Second,
	DeadAfter:    15 * time.Second,
	ForgetAfter:  60 * time.Second,
}

// Changes reports members that joined or died during a Merge or Sweep.
type Changes struct {
	Joined []Member
	Died   []Member
}

// NewID returns an ID for a node started at now. The ID begins with the
// start time, so for one address the larger ID is the newer incarnation.
func NewID(now time.Time) string {
	return fmt.Sprintf("%016x-%08x", now.UnixNano(), rand.Uint32())
}

// Membership is this node's view of the cluster. It is safe for concurrent use.
type Membership struct {
	mu       sync.Mutex
	timeouts Timeouts
	selfID   string
	members  map[string]*Member // by ID: self, other members and tombstones
}

func NewMembership(id, addr string, timeouts Timeouts, now time.Time) *Membership {
	self := &Member{ID: id, Addr: addr, State: Alive, updated: now}
	return &Membership{timeouts: timeouts, selfID: id, members: map[string]*Member{id: self}}
}

// Self returns this node's own entry.
func (ms *Membership) Self() Member {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	return *ms.members[ms.selfID]
}

// Tick increments this node's own heartbeat. Call it once per gossip round.
func (ms *Membership) Tick(now time.Time) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	self := ms.members[ms.selfID]
	self.Heartbeat++
	self.updated = now
}

// Merge folds gossip received from a peer into the membership. Only ID, Addr
// and Heartbeat of the received members are used.
func (ms *Membership) Merge(received []Member, now time.Time) Changes {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	var ch Changes
	for _, r := range received {
		if r.ID == ms.selfID {
			continue // only this node advances its own heartbeat
		}
		if m, ok := ms.members[r.ID]; ok {
			// Known member: a higher heartbeat proves it is alive. Tombstones stay dead.
			if m.State != Dead && r.Heartbeat > m.Heartbeat {
				m.Heartbeat = r.Heartbeat
				m.updated = now
				m.State = Alive
			}
			continue
		}
		// Unknown ID. If another live incarnation uses the same address,
		// the newer one (larger ID) wins and the older one is dead.
		if other := ms.liveAt(r.Addr); other != nil {
			if other.ID > r.ID || other.ID == ms.selfID {
				ms.members[r.ID] = &Member{ID: r.ID, Addr: r.Addr, Heartbeat: r.Heartbeat, State: Dead, diedAt: now}
				continue
			}
			ms.markDead(other, now, &ch)
		}
		m := &Member{ID: r.ID, Addr: r.Addr, Heartbeat: r.Heartbeat, State: Alive, updated: now}
		ms.members[r.ID] = m
		ch.Joined = append(ch.Joined, *m)
	}
	return ch
}

// Sweep advances members through alive → suspect → dead → forgotten.
// Call it once per gossip round.
func (ms *Membership) Sweep(now time.Time) Changes {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	var ch Changes
	for id, m := range ms.members {
		if id == ms.selfID {
			continue
		}
		switch m.State {
		case Alive, Suspect:
			idle := now.Sub(m.updated)
			if idle >= ms.timeouts.DeadAfter {
				ms.markDead(m, now, &ch)
			} else if idle >= ms.timeouts.SuspectAfter {
				m.State = Suspect
			}
		case Dead:
			if now.Sub(m.diedAt) >= ms.timeouts.ForgetAfter {
				delete(ms.members, id)
			}
		}
	}
	return ch
}

// Members returns alive and suspect members, including self, sorted by
// address. This is what a node gossips and what /members reports.
func (ms *Membership) Members() []Member {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	var members []Member
	for _, m := range ms.members {
		if m.State != Dead {
			members = append(members, *m)
		}
	}
	sort.Slice(members, func(i, j int) bool { return members[i].Addr < members[j].Addr })
	return members
}

// liveAt returns the alive or suspect member at addr, or nil. Caller holds ms.mu.
func (ms *Membership) liveAt(addr string) *Member {
	for _, m := range ms.members {
		if m.Addr == addr && m.State != Dead {
			return m
		}
	}
	return nil
}

// markDead turns m into a tombstone and records it in ch. Caller holds ms.mu.
func (ms *Membership) markDead(m *Member, now time.Time, ch *Changes) {
	m.State = Dead
	m.diedAt = now
	ch.Died = append(ch.Died, *m)
}
