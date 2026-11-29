package members_test

import (
	"time"

	"github.com/mdkhanga/dynago/members"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

const (
	selfID   = "id-a"
	selfAddr = "localhost:8081"
	addrB    = "localhost:8082"
	addrC    = "localhost:8083"
)

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// peer is a member as it would arrive in gossip.
func peer(id, addr string, heartbeat uint64) members.Member {
	return members.Member{ID: id, Addr: addr, Heartbeat: heartbeat}
}

// ids returns the IDs reported by Members().
func ids(ms *members.Membership) []string {
	var out []string
	for _, m := range ms.Members() {
		out = append(out, m.ID)
	}
	return out
}

// stateOf returns the state of the member with id as reported by Members(),
// or Dead if it is not reported.
func stateOf(ms *members.Membership, id string) members.State {
	for _, m := range ms.Members() {
		if m.ID == id {
			return m.State
		}
	}
	return members.Dead
}

var _ = Describe("Membership", func() {
	var ms *members.Membership

	BeforeEach(func() {
		ms = members.NewMembership(selfID, selfAddr, members.DefaultTimeouts, t0)
	})

	Describe("a new membership", func() {
		It("contains only this node, alive with heartbeat 0", func() {
			Expect(ms.Members()).To(HaveLen(1))
			self := ms.Self()
			Expect(self.ID).To(Equal(selfID))
			Expect(self.Addr).To(Equal(selfAddr))
			Expect(self.Heartbeat).To(BeZero())
			Expect(self.State).To(Equal(members.Alive))
		})
	})

	Describe("Tick", func() {
		It("increments this node's heartbeat by one per call", func() {
			ms.Tick(t0) // the argument is the current time, not an amount
			ms.Tick(t0)
			ms.Tick(t0)
			Expect(ms.Self().Heartbeat).To(Equal(uint64(3)))
		})
	})

	Describe("Merge", func() {
		It("adds an unknown member as alive and reports it as joined", func() {
			ch := ms.Merge([]members.Member{peer("id-b", addrB, 3)}, t0)

			Expect(ch.Joined).To(HaveLen(1))
			Expect(ch.Joined[0].ID).To(Equal("id-b"))
			Expect(ch.Died).To(BeEmpty())
			Expect(ids(ms)).To(ConsistOf(selfID, "id-b"))
			Expect(stateOf(ms, "id-b")).To(Equal(members.Alive))
		})

		It("takes a higher heartbeat and ignores an equal or lower one", func() {
			ms.Merge([]members.Member{peer("id-b", addrB, 5)}, t0)

			ms.Merge([]members.Member{peer("id-b", addrB, 7)}, t0)
			ms.Merge([]members.Member{peer("id-b", addrB, 7)}, t0)
			ch := ms.Merge([]members.Member{peer("id-b", addrB, 4)}, t0)

			Expect(ch.Joined).To(BeEmpty())
			Expect(ms.Members()[1].Heartbeat).To(Equal(uint64(7)))
		})

		It("ignores entries carrying this node's own ID", func() {
			ms.Merge([]members.Member{peer(selfID, selfAddr, 100)}, t0)
			Expect(ms.Self().Heartbeat).To(BeZero())
		})

		It("ignores the sender's opinion of a member's state", func() {
			dead := peer("id-b", addrB, 1)
			dead.State = members.Dead
			ms.Merge([]members.Member{dead}, t0)
			Expect(stateOf(ms, "id-b")).To(Equal(members.Alive))
		})
	})

	Describe("failure detection", func() {
		BeforeEach(func() {
			ms.Merge([]members.Member{peer("id-b", addrB, 1)}, t0)
		})

		It("marks a member suspect after 5s without a heartbeat increase, but keeps it", func() {
			ms.Sweep(t0.Add(4 * time.Second))
			Expect(stateOf(ms, "id-b")).To(Equal(members.Alive))

			ch := ms.Sweep(t0.Add(5 * time.Second))
			Expect(ch.Died).To(BeEmpty())
			Expect(stateOf(ms, "id-b")).To(Equal(members.Suspect))
			Expect(ids(ms)).To(ContainElement("id-b"))
		})

		It("makes a suspect member alive again when its heartbeat increases", func() {
			ms.Sweep(t0.Add(6 * time.Second))
			Expect(stateOf(ms, "id-b")).To(Equal(members.Suspect))

			ms.Merge([]members.Member{peer("id-b", addrB, 2)}, t0.Add(7*time.Second))
			Expect(stateOf(ms, "id-b")).To(Equal(members.Alive))

			// The idle time restarts from the increase.
			ms.Sweep(t0.Add(11 * time.Second))
			Expect(stateOf(ms, "id-b")).To(Equal(members.Alive))
		})

		It("marks a member dead after 15s and stops reporting it", func() {
			ch := ms.Sweep(t0.Add(15 * time.Second))

			Expect(ch.Died).To(HaveLen(1))
			Expect(ch.Died[0].ID).To(Equal("id-b"))
			Expect(ids(ms)).To(ConsistOf(selfID))
		})

		It("never marks this node suspect or dead", func() {
			ms.Sweep(t0.Add(time.Hour))
			Expect(ms.Self().State).To(Equal(members.Alive))
			Expect(ids(ms)).To(ContainElement(selfID))
		})
	})

	Describe("tombstones", func() {
		BeforeEach(func() {
			ms.Merge([]members.Member{peer("id-b", addrB, 1)}, t0)
			ms.Sweep(t0.Add(15 * time.Second)) // id-b dies
		})

		It("does not revive a dead member from later gossip, even with a higher heartbeat", func() {
			ch := ms.Merge([]members.Member{peer("id-b", addrB, 99)}, t0.Add(20*time.Second))

			Expect(ch.Joined).To(BeEmpty())
			Expect(ids(ms)).To(ConsistOf(selfID))
		})

		It("forgets a dead member 60s after it died, so its ID can be learned again", func() {
			ms.Sweep(t0.Add(74 * time.Second))
			Expect(ms.Merge([]members.Member{peer("id-b", addrB, 99)}, t0.Add(74*time.Second)).Joined).To(BeEmpty())

			ms.Sweep(t0.Add(75 * time.Second))
			ch := ms.Merge([]members.Member{peer("id-b", addrB, 99)}, t0.Add(75*time.Second))
			Expect(ch.Joined).To(HaveLen(1))
		})
	})

	Describe("restarts at the same address", func() {
		var oldB, newB string

		BeforeEach(func() {
			oldB = members.NewID(t0)
			newB = members.NewID(t0.Add(time.Minute))
		})

		It("marks the old incarnation dead when a newer one appears", func() {
			ms.Merge([]members.Member{peer(oldB, addrB, 50)}, t0)

			ch := ms.Merge([]members.Member{peer(newB, addrB, 1)}, t0.Add(time.Minute))

			Expect(ch.Died).To(HaveLen(1))
			Expect(ch.Died[0].ID).To(Equal(oldB))
			Expect(ch.Joined).To(HaveLen(1))
			Expect(ch.Joined[0].ID).To(Equal(newB))
			Expect(ids(ms)).To(ConsistOf(selfID, newB))
		})

		It("stores an older incarnation that arrives late as a tombstone", func() {
			ms.Merge([]members.Member{peer(newB, addrB, 1)}, t0)

			ch := ms.Merge([]members.Member{peer(oldB, addrB, 50)}, t0)
			Expect(ch.Joined).To(BeEmpty())
			Expect(ch.Died).To(BeEmpty())

			// Still a tombstone: later gossip about it is ignored too.
			ms.Merge([]members.Member{peer(oldB, addrB, 51)}, t0.Add(time.Second))
			Expect(ids(ms)).To(ConsistOf(selfID, newB))
		})

		It("treats another ID at this node's own address as a previous incarnation", func() {
			ch := ms.Merge([]members.Member{peer("id-0", selfAddr, 50)}, t0)

			Expect(ch.Joined).To(BeEmpty())
			Expect(ids(ms)).To(ConsistOf(selfID))
		})
	})

	Describe("Members", func() {
		It("is sorted by address", func() {
			ms.Merge([]members.Member{peer("id-c", addrC, 1), peer("id-b", addrB, 1)}, t0)

			var addrs []string
			for _, m := range ms.Members() {
				addrs = append(addrs, m.Addr)
			}
			Expect(addrs).To(Equal([]string{selfAddr, addrB, addrC}))
		})
	})

	Describe("NewID", func() {
		It("sorts IDs by start time", func() {
			earlier := members.NewID(t0)
			later := members.NewID(t0.Add(time.Nanosecond))
			Expect(later > earlier).To(BeTrue())
		})
	})
})
