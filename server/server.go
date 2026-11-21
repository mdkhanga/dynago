package server

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/mdkhanga/dynago/cluster"
	client "github.com/mdkhanga/dynago/grpcclient"
	"github.com/mdkhanga/dynago/storage"

	"github.com/mdkhanga/dynago/grpcserver"
	pb "github.com/mdkhanga/dynago/kvmessages"
	"github.com/mdkhanga/dynago/logger"
	m "github.com/mdkhanga/dynago/models"
	"google.golang.org/grpc"
)

var (
	Log = logger.WithComponent("server").Log
)

type server struct {
	Host       string
	HttpPort   int32
	GrpcPort   int32
	Seed       string
	httpServer *http.Server
	grpcServer *grpc.Server
	cancelSeed context.CancelFunc
	store      *storage.MemoryStore
	cluster    cluster.IClusterService
}

type IServer interface {
	Start() error // returns once both listeners are open
	Stop()
	GetPeerList() []string
	CopyReplica(replica *m.KeyValue)
}

func New(host string, grpcport int32, httpPort int32, seed string) IServer {

	store := storage.NewMemoryStore()
	self := &cluster.Peer{Host: &host, Port: &grpcport, Timestamp: time.Now().UnixMilli(), Status: 0, Mine: true, Clientend: false}
	return &server{Host: host, HttpPort: httpPort, GrpcPort: grpcport, Seed: seed,
		store: store, cluster: cluster.New(self, store)}
}

func (s *server) Start() error {

	Log.Info().Msg("Starting Dynago server ")

	// Open both ports before serving anything, so a port conflict is
	// returned as an error and nothing is left half-started.
	grpcAddr := fmt.Sprintf("%s:%d", s.Host, s.GrpcPort)
	grpcLis, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		return fmt.Errorf("grpc listen on %s: %w", grpcAddr, err)
	}
	httpAddr := fmt.Sprintf("%s:%d", s.Host, s.HttpPort)
	httpLis, err := net.Listen("tcp", httpAddr)
	if err != nil {
		grpcLis.Close()
		return fmt.Errorf("http listen on %s: %w", httpAddr, err)
	}

	s.grpcServer = grpc.NewServer()
	pb.RegisterKVSeviceServer(s.grpcServer, &grpcserver.Server{Cluster: s.cluster})
	go func() {
		if err := s.grpcServer.Serve(grpcLis); err != nil {
			Log.Error().Err(err).Msg("gRPC server stopped with error")
		}
	}()
	Log.Info().Str("addr", grpcAddr).Msg("gRPC server listening")

	s.httpServer = &http.Server{Handler: s.router()}
	go func() {
		if err := s.httpServer.Serve(httpLis); err != nil && err != http.ErrServerClosed {
			Log.Error().Err(err).Msg("HTTP server stopped with error")
		}
	}()
	Log.Info().Str("addr", httpAddr).Msg("HTTP server listening")

	s.cluster.Start()

	ctx, cancel := context.WithCancel(context.Background())
	s.cancelSeed = cancel
	if s.Seed != "" {
		go client.CallGrpcServer(ctx, s.cluster, &s.Host, &s.GrpcPort, &s.Seed)
	}

	return nil
}

// Stop shuts the node down. It must only be called after a successful Start.
func (s *server) Stop() {

	Log.Info().Msg("Stopping Dynago server")

	s.cancelSeed()   // stop redialing the seed
	s.cluster.Stop() // stop gossip and close peer connections

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := s.httpServer.Shutdown(ctx); err != nil {
		Log.Error().Err(err).Msg("HTTP server shutdown")
	}

	// Stop, not GracefulStop: the long-lived Communicate streams may never end.
	s.grpcServer.Stop()

	Log.Info().Msg("Dynago server stopped")
}

// router builds the HTTP routes.
func (s *server) router() http.Handler {
	router := gin.Default()

	router.GET("/ping", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"message": "pong"})
	})
	router.GET("/kvstore", getInfo)
	router.GET("/kvstore/:key", s.getValue)
	router.POST("/kvstore", s.setValue)
	router.GET("/members", s.getMembers)

	return router
}

func getInfo(c *gin.Context) {
	c.JSON(http.StatusOK, "Welcome to keystore")
}

func (s *server) getValue(c *gin.Context) {
	key := c.Param("key")

	// Determine which node should have this key
	nodeID, found := s.cluster.GetNodeForKey(key)
	if !found {
		Log.Error().Str("key", key).Msg("No node found in hash ring")
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "No nodes available"})
		return
	}

	localNodeID := fmt.Sprintf("%s:%d", s.Host, s.GrpcPort)

	Log.Info().
		Str("key", key).
		Str("target_node", nodeID).
		Str("local_node", localNodeID).
		Msg("Getting key")

	var kv *m.KeyValue
	var err error

	// Check if this is the correct node
	if nodeID == localNodeID {
		// Get locally
		kv = s.store.Get(key)
		Log.Info().Str("key", key).Str("value", kv.Value).Msg("Retrieved key locally")
	} else {
		// Forward to the correct node
		Log.Info().Str("key", key).Str("node", nodeID).Msg("Forwarding GET request to owner node")
		kv, err = s.cluster.ForwardGet(nodeID, key)
		if err != nil {
			Log.Error().Err(err).Str("key", key).Str("node", nodeID).Msg("Failed to forward GET request")
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
	}

	c.JSON(http.StatusOK, gin.H{
		"key":   key,
		"value": kv.Value,
		"node":  nodeID,
	})
}

func (s *server) setValue(c *gin.Context) {
	var input m.KeyValue
	c.BindJSON(&input)

	// Determine which node should store this key
	nodeID, found := s.cluster.GetNodeForKey(input.Key)
	if !found {
		Log.Error().Str("key", input.Key).Msg("No node found in hash ring")
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "No nodes available"})
		return
	}

	localNodeID := fmt.Sprintf("%s:%d", s.Host, s.GrpcPort)

	Log.Info().
		Str("key", input.Key).
		Str("value", input.Value).
		Str("target_node", nodeID).
		Str("local_node", localNodeID).
		Msg("Setting key")

	// Check if this is the correct node
	if nodeID == localNodeID {
		// Store locally
		s.store.Set(&input)
		Log.Info().Str("key", input.Key).Msg("Stored key locally")
		c.JSON(http.StatusOK, gin.H{"message": "Stored the key value", "node": nodeID})
	} else {
		// Forward to the correct node
		Log.Info().Str("key", input.Key).Str("node", nodeID).Msg("Forwarding SET request to owner node")
		err := s.cluster.ForwardSet(nodeID, input.Key, input.Value)
		if err != nil {
			Log.Error().Err(err).Str("key", input.Key).Str("node", nodeID).Msg("Failed to forward SET request")
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, gin.H{"message": "Stored the key value", "node": nodeID})
	}
}

func (s *server) CopyReplica(replica *m.KeyValue) {
	s.store.Set(replica)
}

func (s *server) getMembers(c *gin.Context) {

	peers := s.GetPeerList()

	c.JSON(http.StatusOK, peers)
}

func (s *server) GetPeerList() []string {

	peers, _ := s.cluster.ListCluster()

	var peerhostports []string

	for _, p := range peers {

		if p.Status == 1 {
			continue
		}

		ph := fmt.Sprintf("%s:%d", *p.Host, *p.Port)
		peerhostports = append(peerhostports, ph)

	}

	return peerhostports

}
