# raftsync

`raftsync` is a production-oriented Go implementation of the Raft consensus
algorithm focused on pluggable storage backends, transport abstraction, and
observability. It provides a reusable library for embedding replicated state
machines as well as a reference key/value example that can be launched as a
small cluster.

## Features

- **Complete Raft workflow**: leader election, log replication, and automatic
  leader re-election.
- **Cluster membership changes**: replicated commands for adding and removing
  peers.
- **Snapshotting and compaction**: configurable snapshot threshold with log
  truncation and InstallSnapshot support for lagging followers.
- **Storage backends**: pluggable in-memory, BoltDB, and BadgerDB implementations
  behind a shared interface.
- **Transport abstraction**: interchangeable transports with an HTTP/JSON
  implementation and an in-memory transport used by tests.
- **Observability**: Prometheus metrics covering Raft role, current term, commit
  index, and applied index.
- **Extensive tests**: unit tests validating elections, log replication,
  re-election, and snapshot restoration semantics.

## Package layout

```text
raftsync/
├── node/        # Core Raft state machine and public API
├── log/         # In-memory log abstraction with compaction helpers
├── storage/     # Pluggable KV + stable state backends (memory, Bolt, Badger)
├── transport/   # HTTP and in-memory transports plus shared RPC types
├── examples/
│   └── raft-kv/ # Reference CLI showcasing a replicated key/value store
└── README.md
```

## Getting started

```bash
cd raftsync
GOCACHE=$(pwd)/.gocache GOMODCACHE=$(pwd)/.gomodcache go test ./...
```

The repository uses local module and build caches in the commands above to make
sandbox execution deterministic, but any standard Go toolchain _>= 1.22_ with
network access can build the project.

### Running the example cluster

The `examples/raft-kv` command exposes a simple HTTP API for reads, writes, and
peer management alongside the Raft RPC endpoints and the Prometheus metrics
handler.

```bash
# Terminal 1
GOCACHE=$(pwd)/.gocache GOMODCACHE=$(pwd)/.gomodcache \
go run ./examples/raft-kv --id node1 --http :8081 --peers node2=:8082,node3=:8083 --verbose

# Terminal 2
GOCACHE=$(pwd)/.gocache GOMODCACHE=$(pwd)/.gomodcache \
go run ./examples/raft-kv --id node2 --http :8082 --peers node1=:8081,node3=:8083 --verbose

# Terminal 3
GOCACHE=$(pwd)/.gocache GOMODCACHE=$(pwd)/.gomodcache \
go run ./examples/raft-kv --id node3 --http :8083 --peers node1=:8081,node2=:8082 --verbose
```

Each instance listens on the provided `--http` address for both the Raft RPCs
(`/raft/append`, `/raft/vote`, `/raft/snapshot`) and the public API:

- `PUT /kv/<key>` with `{"value": "..."}` JSON payload replicates a value.
- `GET /kv/<key>` returns the stored value from the leader (linearizable read).
- `DELETE /kv/<key>` removes the entry via the replicated log.
- `POST /peers` with `{"id": "node4", "addr": ":8084"}` adds peers.
- `DELETE /peers/<id>` removes a peer through a configuration change.
- `GET /raft/status` returns the node id, term, leader, and log positions.
- `GET /metrics` exposes Prometheus metrics.

Try issuing writes against the elected leader and observe the replication across
other nodes.

### Storage backends

Backends implement two facets:

- A key/value API (`Set`, `Get`, `Delete`, `Snapshot`, `Restore`)
- Stable state persistence for Raft metadata (`currentTerm`, `votedFor`)

Use the memory backend for testing (`storage.NewMemoryBackend()`), or initialize
persistent stores via `storage.NewBoltBackend(path)` or `storage.NewBadgerBackend(path)`.

### Metrics

Nodes register gauges in the `raftsync_node_*` namespace:

- `raftsync_node_state{node="nodeID"}` - role indicator (`0=follower`, `1=candidate`, `2=leader`)
- `raftsync_node_term{node="nodeID"}` - current term
- `raftsync_node_commit_index{node="nodeID"}` - replicated commit index
- `raftsync_node_applied_index{node="nodeID"}` - last applied log index

Scrape the `/metrics` endpoint from the example CLI or register the collectors in
your embedding application.

## Testing

```shell
go test ./...
```

Key tests include:

- `TestLeaderElection` - verifies leader emergence from a three node cluster.
- `TestLogReplication` - ensures committed entries propagate to every backend.
- `TestLeaderReelection` - validates automatic leader replacement on failure.
- `TestSnapshotRestore` - exercises snapshot installation on a follower.

## Extending

- Implement additional transports by satisfying the `transport.Transport`
  interface and wiring `SetPeer` to react to cluster membership commands.
- Embed the Raft node in your service by configuring storage, transport, and
  peer metadata via `node.NewNode(opts...)` and controlling lifecycle with
  `Start`/`Stop`.
- Issue arbitrary replicated commands by encoding your data into the
  `node.Command` payloads.

## License

This project is distributed under the MIT license. See `LICENSE` for details.
