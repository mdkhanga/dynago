package cluster_test

import (
	"time"

	"github.com/mdkhanga/dynago/cluster"
	pb "github.com/mdkhanga/dynago/kvmessages"
	"github.com/mdkhanga/dynago/members"
	"github.com/mdkhanga/dynago/storage"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("ClusterService", func() {
	var (
		clusterService cluster.IClusterService
		host1          string
		host2          string
		host3          string
		port1          int32
		port2          int32
		port3          int32
	)

	BeforeEach(func() {
		selfHost := "localhost"
		selfPort := int32(9999)
		self := &cluster.Peer{Host: &selfHost, Port: &selfPort}
		clusterService = cluster.New(self, storage.NewMemoryStore())
		host1 = "192.168.1.10"
		host2 = "192.168.1.11"
		host3 = "192.168.1.12"
		port1 = int32(8081)
		port2 = int32(8082)
		port3 = int32(8083)
	})

	Describe("AddToCluster", func() {
		Context("when adding a new peer", func() {
			It("should successfully add the peer to the cluster", func() {
				peer := &cluster.Peer{Host: &host1, Port: &port1}

				err := clusterService.AddToCluster(peer)
				Expect(err).ToNot(HaveOccurred())

				exists, err := clusterService.Exists(host1, port1)
				Expect(err).ToNot(HaveOccurred())
				Expect(exists).To(BeTrue())
			})
		})

		Context("when adding multiple peers", func() {
			It("should add all peers successfully", func() {
				peer1 := &cluster.Peer{Host: &host1, Port: &port1}
				peer2 := &cluster.Peer{Host: &host2, Port: &port2}
				peer3 := &cluster.Peer{Host: &host3, Port: &port3}

				clusterService.AddToCluster(peer1)
				clusterService.AddToCluster(peer2)
				clusterService.AddToCluster(peer3)

				peers, err := clusterService.ListCluster()
				Expect(err).ToNot(HaveOccurred())
				Expect(peers).To(HaveLen(4)) // 3 peers + this node
			})
		})
	})

	Describe("ListCluster", func() {
		Context("when no other peers have joined", func() {
			It("should return only this node", func() {
				peers, err := clusterService.ListCluster()
				Expect(err).ToNot(HaveOccurred())
				Expect(peers).To(HaveLen(1))
			})
		})

		Context("when cluster has multiple peers", func() {
			It("should return all peers", func() {
				peer1 := &cluster.Peer{Host: &host1, Port: &port1}
				peer2 := &cluster.Peer{Host: &host2, Port: &port2}

				clusterService.AddToCluster(peer1)
				clusterService.AddToCluster(peer2)

				peers, err := clusterService.ListCluster()
				Expect(err).ToNot(HaveOccurred())
				Expect(peers).To(HaveLen(3)) // 2 peers + this node
			})
		})
	})

	Describe("Exists", func() {
		Context("when checking for an existing peer", func() {
			It("should return true", func() {
				peer := &cluster.Peer{Host: &host1, Port: &port1}

				clusterService.AddToCluster(peer)

				exists, err := clusterService.Exists(host1, port1)
				Expect(err).ToNot(HaveOccurred())
				Expect(exists).To(BeTrue())
			})
		})

		Context("when checking for a non-existent peer", func() {
			It("should return false", func() {
				exists, err := clusterService.Exists("192.168.1.99", 9999)
				Expect(err).ToNot(HaveOccurred())
				Expect(exists).To(BeFalse())
			})
		})
	})

	Describe("MergePeerLists", func() {
		Context("when a member restarts at the same address", func() {
			It("keeps the connection to that address", func() {
				peer := &cluster.Peer{Host: &host1, Port: &port1}
				clusterService.AddToCluster(peer)

				oldID := members.NewID(time.Now())
				newID := members.NewID(time.Now().Add(time.Minute))

				// Already connected: the peer is not replaced by a new dial.
				clusterService.MergePeerLists([]*pb.Member{{Id: oldID, Hostname: host1, Port: port1, Heartbeat: 1}}, false)
				Expect(clusterService.ListCluster()).To(ContainElement(peer))

				// The newer incarnation replaces the old one, which dies, but the
				// connection to the address stays open.
				clusterService.MergePeerLists([]*pb.Member{{Id: newID, Hostname: host1, Port: port1, Heartbeat: 1}}, false)
				Expect(clusterService.ListCluster()).To(ContainElement(peer))
				Expect(peer.Closed()).To(BeFalse())

				var ids []string
				for _, m := range clusterService.Members() {
					ids = append(ids, m.ID)
				}
				Expect(ids).To(ContainElement(newID))
				Expect(ids).ToNot(ContainElement(oldID))
			})
		})
	})
})
