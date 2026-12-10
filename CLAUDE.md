# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

Dynago is a distributed key-value store inspired by Amazon's Dynamo paper, implementing a leaderless peer-to-peer cluster architecture with consistent hashing. Written in Go, it uses gRPC for server-to-server communication and HTTP/REST for client operations.

## Building and Running

### Prerequisites
- Go 1.24+ (`go.mod` pins toolchain `go1.24.4`; older Go downloads it automatically). Go 1.22 test binaries crash on current macOS with "missing LC_UUID".
- `protoc`, `protoc-gen-go`, `protoc-gen-go-grpc` (current generated code: protoc 27.3, protoc-gen-go v1.34.2, protoc-gen-go-grpc v1.5.1)

### Build
```bash
make
```

This runs `make proto` to generate protobuf code from `kvmessages/messages.proto`, then builds the `dynago` binary. `go build .` builds without regenerating.

### Regenerate Protocol Buffers
```bash
make proto
```

Generates Go code and gRPC stubs from `kvmessages/messages.proto`. Required after modifying the proto file.

### Run Tests
```bash
make test              # unit tests: ginkgo -r --skip-package=e2e
go test -race ./...    # same unit tests, with the race detector
make e2e               # end-to-end tests (~3 min)
```

Unit tests use Ginkgo v2 and Gomega and live next to the code (`cluster/`, `members/`, `storage/`, `server/`). `server/server_test.go` starts several nodes in one process; it is built with `//go:build !race` because of the known `Peer` data races, so it runs under `make test` and plain `go test ./...` but not `go test -race`.

End-to-end tests live in `e2e/` behind the `e2e` build tag. They build the `dynago` binary, start real nodes as subprocesses on free localhost ports, and drive them over HTTP, polling with `Eventually` until gossip converges. Specs that cover known bugs are marked pending (`PIt`) until the fix lands. `.vscode/settings.json` sets `-tags=e2e` so gopls can navigate these files.

### Running Servers

First server (seed node):
```bash
./dynago -i <ip_address>
```

Additional servers:
```bash
./dynago -i <ip_address> -p 8085 -h 8086 -seed <seed_ip>:8081
```

Flags:
- `-i`: IP address to bind to (default: `localhost`)
- `-p`: gRPC port for peer-to-peer communication (default: 8081)
- `-h`: HTTP port for client API (default: 8080)
- `-seed`: Address of existing cluster member to join (format: `host:port`)

## Architecture

### Core Components

**Server Layer** (`server/server.go`):
- Entry point that coordinates HTTP and gRPC servers
- Manages lifecycle of cluster service, HTTP API (Gin), and gRPC server
- HTTP endpoints: `/ping`, `/kvstore`, `/kvstore/:key`, `/members`
- Routes each GET/POST to the key's owner node via the hash ring

**Cluster Management** (`cluster/`):
- `cluster.New(self, store)` returns an `IClusterService`; the server creates one per node and passes it to the gRPC server, the gRPC client and every `Peer`
- The cluster owns the hash ring and holds `self`, a pointer to this node's own entry in the cluster map; "is this me?" checks compare against it, and `AddToCluster` never replaces it
- Owns a `members.Membership` (see below) and gossips it every second; `Members()` returns the alive and suspect members, which `/members` reports
- When a member dies, closes the connection to its address, unless another member is now alive there (the node restarted)
- `ForwardGet` / `ForwardSet`: send a request to the owner node's peer and wait (5s timeout) for the response
- `Peer`: Represents a connection to another node with bidirectional streaming
- Each peer runs goroutines: receiveLoop, sendLoop, processMessageLoop, and (dialing side only) pingLoop

**Peer Communication Pattern**:
- One bidirectional gRPC stream (`Communicate`) carries all peer-to-peer messages
- Two peer instances per connection: the dialing side (`Clientend=false`, runs the ping loop) and the accepting side (`Clientend=true`, created in `grpcserver`). Note: the field comment in `peer.go` describes this backwards.
- Messages flow through buffered channels: `InMessagesChan` and `OutMessagesChan` (capacity: 100)
- Forwarded responses are delivered through per-peer `getResponseChan` / `setResponseChan` (capacity 1, no request IDs)

**Membership** (`members/membership.go`):
- `members.Membership`: a gossip-style heartbeat failure detector with no networking of its own
- Each node has an ID from `members.NewID(startTime)`; a restarted node gets a new, larger ID, and the newer incarnation at an address wins
- `Tick` increments this node's heartbeat; `Merge` takes a higher heartbeat from gossip as proof a member is alive; `Sweep` moves members alive → suspect (5s without an increase) → dead (15s) → forgotten (60s later)
- Idle time is measured with the local clock only; clocks are never compared across machines
- Dead members are kept as tombstones and never revived by later gossip

**Stream Abstraction** (`cluster/streams.go`):
- `IStream` interface unifies client and server gRPC streams
- `ClientStream` wraps `grpc.BidiStreamingClient`
- `ServerStream` wraps `pb.KVSevice_CommunicateServer`

**Message Protocol** (`kvmessages/messages.proto`):
- Protobuf-based communication
- Message types: `PING`, `PING_RESPONSE`, `KEY_VALUE`, `CLUSTER_INFO_REQUEST`, `CLUSTER_INFO_RESPONSE`, `FORWARD_GET_REQUEST`, `FORWARD_GET_RESPONSE`, `FORWARD_SET_REQUEST`, `FORWARD_SET_RESPONSE`
- All peer messages use `ServerMessage` wrapper with oneof content

**Storage** (`storage/memerystore.go`):
- `storage.NewMemoryStore()` creates the store; the server creates one per node and passes it to the cluster (peers reach it via `cluster.Store()`)
- In-memory map
- Thread-safe via mutex locking
- Simple Get/Set operations for KeyValue pairs (a missing key returns an empty value)

**Consistent Hashing** (`consistenthash/hashring.go`):
- Virtual node-based ring (150 virtual nodes per node, SHA-256 truncated to 32 bits)
- Each cluster owns its ring; nodes are added in `AddToCluster` and removed in `RemoveFromCluster`
- Used to pick the single owner node for each key

### Request Flow

**Write Operation**:
1. Client POSTs to `/kvstore` with JSON `{"Key": "...", "Value": "..."}`
2. Server looks up the owner node with `cluster.GetNodeForKey()`
3. If this node is the owner, it stores in its local store
4. Otherwise it calls `ForwardSet()`, which sends `FORWARD_SET_REQUEST` to the owner and waits for `FORWARD_SET_RESPONSE`
5. Each key is stored on exactly one node (no replication). `Replicate()` exists but is not called.

**Read Operation**:
1. Client GETs from `/kvstore/:key`
2. Server looks up the owner node; reads locally if it is the owner
3. Otherwise `ForwardGet()` sends `FORWARD_GET_REQUEST` and waits for `FORWARD_GET_RESPONSE`
4. Returns 200 with `{"key", "value", "node"}`; a missing key returns an empty value, not 404

**Cluster Join**:
1. New node connects to seed via gRPC `Communicate()` stream
2. Seed creates the accepting-side peer, new node creates the dialing-side peer
3. Dialing side sends periodic `PING` messages with hostname/port
4. Accepting side responds with `PING_RESPONSE` and adds the peer to the cluster
5. Gossip spreads membership; nodes learned via gossip are dialed with `Peer.Init()`

**Gossip Protocol**:
1. Every second, each node calls `Tick` and `Sweep` on its membership, then sends `CLUSTER_INFO_REQUEST` to the active peers on connections it accepted (`Clientend=true`)
2. The message carries the alive and suspect members: ID, host, port and heartbeat
3. Recipients `Merge` the list; members that joined and have no working connection are dialed with `Peer.Init()`
4. The recipient responds with `CLUSTER_INFO_RESPONSE` carrying its full member list, which is how the dialing side's own heartbeat reaches the other node
5. A member whose heartbeat has not increased for 15 seconds is dead, and its connection is closed

### Key Packages

- `main.go`: Parses flags, initializes server
- `server/`: HTTP and gRPC server management, request routing
- `cluster/`: Peer-to-peer connections, gossip, request forwarding
- `members/`: Membership and the heartbeat failure detector
- `grpcserver/`: gRPC service implementation (accepting side of streams)
- `grpcclient/`: gRPC client for connecting to the seed node
- `storage/`: In-memory key-value storage
- `kvmessages/`: Protobuf definition and generated code
- `consistenthash/`: Consistent hash ring
- `logger/`: Zerolog-based structured logging
- `models/`: Data models (KeyValue struct)
- `utils/`: Helper functions (string parsing)

## Development Notes

### Current State
- Cluster formation and membership gossip: **Working**
- Key routing via consistent hashing: **Working**, but see the ring-drift issue below
- Local key-value storage (in memory): **Working**
- Replication: Not implemented (one copy per key)
- Read/write quorums: Not implemented
- Versioning/conflict resolution: Not implemented
- Read repair, hinted handoff, anti-entropy, durable storage, deletes: Not implemented

### Known Issues
- **Hash rings drift between nodes**: peers learned via gossip (`MergePeerLists`) are added to the cluster map but never to the hash ring, and peers marked inactive by gossip are not removed from it. Different nodes can therefore route the same key to different owners.
- **Data races** on `Peer` fields (`Status`, `Timestamp`, `Host`, `Port`) between peer goroutines and the cluster; `go run -race` reports several per node, which is why the in-process `server` tests are excluded under `-race`.
- **Forwarded responses can be mismatched**: each peer has a single response channel with no request IDs, so concurrent forwards to the same node can receive each other's responses.
- **Blocking under lock**: `ClusterInfoGossip` and `Replicate` send to `OutMessagesChan` while holding the cluster mutex; a stuck peer with a full channel blocks the cluster.
- `Peer.Timestamp`, `Peer.Status`, `Peer.Mine` and the proto `Member.timestamp`/`status` fields are leftovers from the old timestamp-based liveness; they no longer decide liveness and are removed in step 1.2d.
- HTTP API: missing keys return 200 with an empty value; `BindJSON` errors are ignored; no DELETE; Gin runs in debug mode.

### Direction
Phase 1 of the roadmap replaces the bidirectional stream with unary gRPC RPCs (Get/Put/Delete/Gossip; server-streaming only for bulk transfers), separates membership (heartbeat counters, alive/suspect/dead) from connections, derives the ring purely from alive members, and adds versioned last-write-wins (HLC timestamp + node ID). Step 1.1 removed the global singletons (only the package-level loggers remain). Step 1.2 has put liveness on heartbeat counters (`members` package); the old `Peer` liveness fields are still to be removed. Avoid building new features on the current stream/`Peer` code.

### Logging
Uses `rs/zerolog` with component-based loggers. Each package creates its own logger via `logger.WithComponent()`.

### Concurrency Patterns
- Heavy use of channels for message passing between goroutines
- Mutex locking for shared state (cluster map, peer state, storage)
- Each peer spawns multiple goroutines that must be properly cleaned up via `stopChan`
- `sync.Once` used to ensure single cleanup of resources

### Protocol Buffer Changes
After modifying `kvmessages/messages.proto`:
1. Run `make proto` to regenerate Go code
2. Update message handlers in `cluster/peer.go` `processMessageLoop()`
3. Update message senders where needed
