package cluster

import (
	"fmt"
	// "strings"
	"sync"

	"time"

	"github.com/mdkhanga/dynago/consistenthash"
	pb "github.com/mdkhanga/dynago/kvmessages"
	"github.com/mdkhanga/dynago/logger"
	"github.com/mdkhanga/dynago/members"
	"github.com/mdkhanga/dynago/models"
	"github.com/mdkhanga/dynago/storage"
	"github.com/mdkhanga/dynago/utils"
)

var (
	Log = logger.WithComponent("cluster").Log
)

type cluster struct {
	mu         sync.Mutex
	clusterMap map[string]*Peer
	ring       *consistenthash.HashRing
	store      *storage.MemoryStore
	self       *Peer // this node's own entry in clusterMap
	members    *members.Membership
	stopGossip chan struct{}
	stopOnce   sync.Once
}

type IClusterService interface {
	AddToCluster(m *Peer) error
	RemoveFromCluster(Hostname string, port int32) error
	ListCluster() ([]*Peer, error)
	Exists(Hostnanme string, port int32) (bool, error)
	ClusterInfoGossip()
	MergePeerLists(received []*pb.Member, response bool) []*pb.Member
	Replicate(kv *models.KeyValue)
	GetNodeForKey(key string) (string, bool)
	ForwardGet(nodeID string, key string) (*models.KeyValue, error)
	ForwardSet(nodeID string, key string, value string) error
	Stop()
	Start()
	Store() *storage.MemoryStore
	Self() *Peer
	Members() []members.Member
}

func (c *cluster) Start() {

	go c.ClusterInfoGossip()
}

func (c *cluster) Close() {
	c.stopOnce.Do(func() {
		Log.Info().Msg("c close called")
		close(c.stopGossip)
	})

}

func (c *cluster) Stop() {

	c.mu.Lock()
	for _, p := range c.clusterMap {
		p.Stop()
	}
	c.mu.Unlock()

	c.Close()

}

func (c *cluster) AddToCluster(m *Peer) error {

	c.mu.Lock()
	defer c.mu.Unlock()

	key := fmt.Sprintf("%s:%d", *m.Host, *m.Port)

	// Never replace this node's own entry: "is this me?" checks compare against c.self
	if c.self != nil && m != c.self && key == fmt.Sprintf("%s:%d", *c.self.Host, *c.self.Port) {
		return nil
	}

	// Check if this is a new node or just an update
	_, existsInCluster := c.clusterMap[key]

	m.Status = 0
	c.clusterMap[key] = m

	// Only add node to hash ring if it's new
	if !existsInCluster {
		c.ring.AddNode(key)
	}

	return nil
}

func (c *cluster) RemoveFromCluster(Hostname string, port int32) error {

	c.mu.Lock()
	defer c.mu.Unlock()

	key := fmt.Sprintf("%s:%d", Hostname, port)
	if _, exists := c.clusterMap[key]; !exists {
		return fmt.Errorf("member %s does not exist in the cluster", key)
	}

	c.clusterMap[key].Status = 1

	// Remove node from hash ring
	c.ring.RemoveNode(key)

	return nil
}

func (c *cluster) ListCluster() ([]*Peer, error) {

	c.mu.Lock()
	defer c.mu.Unlock()

	members := make([]*Peer, 0, len(c.clusterMap))
	for _, member := range c.clusterMap {
		members = append(members, member)
	}
	return members, nil
}

func (c *cluster) Exists(hostname string, port int32) (bool, error) {

	c.mu.Lock()
	defer c.mu.Unlock()

	key := fmt.Sprintf("%s:%d", hostname, port)
	if _, exists := c.clusterMap[key]; !exists {
		return false, nil
	}
	return true, nil
}

func New(self *Peer, store *storage.MemoryStore) IClusterService {

	now := time.Now()
	selfAddr := fmt.Sprintf("%s:%d", *self.Host, *self.Port)
	c := &cluster{
		mu:         sync.Mutex{},
		clusterMap: make(map[string]*Peer),
		ring:       consistenthash.NewHashRing(consistenthash.DefaultVirtualNodes),
		store:      store,
		stopGossip: make(chan struct{}),
		self:       self,
		members:    members.NewMembership(members.NewID(now), selfAddr, members.DefaultTimeouts, now),
	}
	c.AddToCluster(self)
	return c
}

// Self returns this node's own entry in the cluster.
func (c *cluster) Self() *Peer {
	return c.self
}

// Members returns the alive and suspect members, including this node, sorted by address.
func (c *cluster) Members() []members.Member {
	return c.members.Members()
}

// Store returns the node's local key-value store.
func (c *cluster) Store() *storage.MemoryStore {
	return c.store
}

func (c *cluster) ClusterInfoGossip() {

	for {

		select {
		case <-c.stopGossip:
			return
		case <-time.After(1 * time.Second):

			now := time.Now()
			c.members.Tick(now)
			c.closeDead(c.members.Sweep(now).Died)

			msg := &pb.ServerMessage{
				Type: pb.MessageType_CLUSTER_INFO_REQUEST,
				Content: &pb.ServerMessage_ClusterInfoRequest{ClusterInfoRequest: &pb.ClusterInfoRequest{
					Cluster: &pb.Cluster{Members: toProto(c.members.Members())},
				}},
			}

			c.mu.Lock()
			for _, pr := range c.clusterMap {
				if pr == c.self || !pr.Clientend || pr.Status == 1 {
					continue
				}
				pr.OutMessagesChan <- msg
			}
			c.mu.Unlock()

		}

	}

}

func (c *cluster) Replicate(kv *models.KeyValue) {

	kvmsg := pb.KeyValueMessage{Key: kv.Key, Value: kv.Value}
	servermsg := pb.ServerMessage{
		Type:    pb.MessageType_KEY_VALUE,
		Content: &pb.ServerMessage_KeyValue{KeyValue: &kvmsg},
	}

	c.mu.Lock()

	for key, pr := range c.clusterMap {

		Log.Info().Str("Replicating to ", key).Send()

		if pr == c.self {
			continue
		}

		pr.OutMessagesChan <- &servermsg

	}
	c.mu.Unlock()

}

func (c *cluster) MergePeerLists(received []*pb.Member, response bool) []*pb.Member {

	ch := c.members.Merge(fromProto(received), time.Now())
	c.closeDead(ch.Died)

	// Dial members we have no working connection to.
	c.mu.Lock()
	for _, m := range ch.Joined {
		if p, ok := c.clusterMap[m.Addr]; ok && p.Status != 1 {
			continue
		}
		host, port, err := utils.ParseHostPort(m.Addr)
		if err != nil {
			Log.Error().Err(err).Str("addr", m.Addr).Msg("Bad member address")
			continue
		}
		p := NewPeerWithoutStream(c, &host, &port, time.Now().UnixMilli(), 0)
		c.clusterMap[m.Addr] = p
		go p.Init()
	}
	c.mu.Unlock()

	// Reply with the full list: it carries this node's own heartbeat back to the sender.
	if !response {
		return nil
	}
	return toProto(c.members.Members())

}

// closeDead stops the connection to each member that died, unless another
// member is now alive at the same address: the node restarted, and that
// connection may already belong to the new incarnation.
func (c *cluster) closeDead(died []members.Member) {

	if len(died) == 0 {
		return
	}
	live := make(map[string]bool)
	for _, m := range c.members.Members() {
		live[m.Addr] = true
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	for _, m := range died {
		if live[m.Addr] {
			continue
		}
		if p, ok := c.clusterMap[m.Addr]; ok && p != c.self {
			p.Status = 1
			p.Stop()
		}
	}
}

// toProto converts members to their gossip form.
func toProto(ms []members.Member) []*pb.Member {
	out := make([]*pb.Member, 0, len(ms))
	for _, m := range ms {
		host, port, err := utils.ParseHostPort(m.Addr)
		if err != nil {
			continue
		}
		out = append(out, &pb.Member{Id: m.ID, Hostname: host, Port: port, Heartbeat: m.Heartbeat})
	}
	return out
}

// fromProto converts gossiped members, skipping entries without an ID.
func fromProto(received []*pb.Member) []members.Member {
	out := make([]members.Member, 0, len(received))
	for _, m := range received {
		if m.Id == "" {
			continue
		}
		out = append(out, members.Member{ID: m.Id, Addr: fmt.Sprintf("%s:%d", m.Hostname, m.Port), Heartbeat: m.Heartbeat})
	}
	return out
}

// GetNodeForKey returns the node ID (host:port) responsible for storing the given key
func (c *cluster) GetNodeForKey(key string) (string, bool) {
	return c.ring.GetNode(key)
}

// ForwardGet forwards a GET request to the specified node and waits for response
func (c *cluster) ForwardGet(nodeID string, key string) (*models.KeyValue, error) {
	c.mu.Lock()

	// Find a connected peer for this node
	var peer *Peer
	for _, pr := range c.clusterMap {
		peerID := fmt.Sprintf("%s:%d", *pr.Host, *pr.Port)
		if peerID == nodeID && pr.Status == 0 {
			// Prefer client-side peers (Clientend=false) as they initiated the connection
			if peer == nil || pr.Clientend == false {
				peer = pr
			}
		}
	}
	c.mu.Unlock()

	if peer == nil {
		return nil, fmt.Errorf("no active connection to node %s", nodeID)
	}

	Log.Info().
		Str("node", nodeID).
		Str("key", key).
		Bool("clientend", peer.Clientend).
		Msg("Forwarding GET request")

	// Send GET request
	request := &pb.ServerMessage{
		Type: pb.MessageType_FORWARD_GET_REQUEST,
		Content: &pb.ServerMessage_ForwardGetRequest{
			ForwardGetRequest: &pb.ForwardGetRequest{
				Key: key,
			},
		},
	}

	peer.OutMessagesChan <- request

	// Wait for response with timeout
	select {
	case <-time.After(5 * time.Second):
		return nil, fmt.Errorf("timeout waiting for GET response from %s", nodeID)
	case resp := <-peer.getResponseChan:
		if !resp.Found {
			return &models.KeyValue{Key: key, Value: ""}, nil
		}
		return &models.KeyValue{Key: resp.Key, Value: resp.Value}, nil
	}
}

// ForwardSet forwards a SET request to the specified node and waits for response
func (c *cluster) ForwardSet(nodeID string, key string, value string) error {
	c.mu.Lock()

	// Find a connected peer for this node
	var peer *Peer
	for _, pr := range c.clusterMap {
		peerID := fmt.Sprintf("%s:%d", *pr.Host, *pr.Port)
		if peerID == nodeID && pr.Status == 0 {
			// Prefer client-side peers (Clientend=false) as they initiated the connection
			if peer == nil || pr.Clientend == false {
				peer = pr
			}
		}
	}
	c.mu.Unlock()

	if peer == nil {
		return fmt.Errorf("no active connection to node %s", nodeID)
	}

	Log.Info().
		Str("node", nodeID).
		Str("key", key).
		Str("value", value).
		Bool("clientend", peer.Clientend).
		Msg("Forwarding SET request")

	// Send SET request
	request := &pb.ServerMessage{
		Type: pb.MessageType_FORWARD_SET_REQUEST,
		Content: &pb.ServerMessage_ForwardSetRequest{
			ForwardSetRequest: &pb.ForwardSetRequest{
				Key:   key,
				Value: value,
			},
		},
	}

	peer.OutMessagesChan <- request

	// Wait for response with timeout
	select {
	case <-time.After(5 * time.Second):
		return fmt.Errorf("timeout waiting for SET response from %s", nodeID)
	case resp := <-peer.setResponseChan:
		if !resp.Success {
			return fmt.Errorf("SET failed: %s", resp.Error)
		}
		return nil
	}
}
