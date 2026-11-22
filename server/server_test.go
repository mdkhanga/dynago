// Excluded under -race: running nodes have known data races on Peer fields
// (see Known Issues in CLAUDE.md). Remove this tag once Phase 1 replaces Peer.

//go:build !race

package server_test

import (
	"fmt"
	"net"
	"time"

	"github.com/mdkhanga/dynago/server"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// node is a dynago server running inside the test process.
type node struct {
	srv      server.IServer
	addr     string // host:grpcPort, the node's cluster identity
	grpcPort int32
	httpPort int32
}

// startNode starts a node on free ports, joining through seed if it is not
// empty. The node is stopped when the spec ends.
func startNode(seed string) *node {
	GinkgoHelper()

	n := &node{grpcPort: freePort(), httpPort: freePort()}
	n.addr = fmt.Sprintf("localhost:%d", n.grpcPort)
	n.srv = server.New("localhost", n.grpcPort, n.httpPort, seed)
	Expect(n.srv.Start()).To(Succeed())
	DeferCleanup(n.srv.Stop)
	return n
}

// freePort asks the OS for an unused TCP port.
func freePort() int32 {
	GinkgoHelper()

	l, err := net.Listen("tcp", "localhost:0")
	Expect(err).NotTo(HaveOccurred())
	defer l.Close()
	return int32(l.Addr().(*net.TCPAddr).Port)
}

var _ = Describe("Nodes in one process", func() {

	It("form a cluster", func() {
		a := startNode("")
		b := startNode(a.addr)
		c := startNode(a.addr)

		for _, n := range []*node{a, b, c} {
			Eventually(n.srv.GetPeerList).WithTimeout(30*time.Second).WithPolling(200*time.Millisecond).
				Should(ConsistOf(a.addr, b.addr, c.addr), "members seen by %s", n.addr)
		}
	})

	It("releases its ports on Stop", func() {
		n := startNode("")
		n.srv.Stop()

		// Both ports can be opened again, so nothing is still listening.
		for _, port := range []int32{n.grpcPort, n.httpPort} {
			l, err := net.Listen("tcp", fmt.Sprintf("localhost:%d", port))
			Expect(err).NotTo(HaveOccurred())
			l.Close()
		}
	})
})
