# KV Raft

[![Tests](https://github.com/anac-borba/kv-raft/actions/workflows/testes.yml/badge.svg)](https://github.com/anac-borba/kv-raft/actions/workflows/testes.yml)
![Coverage 90%](https://img.shields.io/badge/coverage-90%25-2ea44f)
![Go](https://img.shields.io/badge/Go-00ADD8)

How it was built, step by step: [article on my portfolio](https://anac-borba.github.io/artigos/kv-raft/) (in Portuguese).

*Leia em português: [README.md](README.md)*

A distributed key-value database with the **Raft** consensus algorithm implemented from scratch in Go. The nodes elect a leader, replicate a log and keep working when a minority crashes or gets cut off from the network, without losing any confirmed write.

**[Open the demo](https://anac-borba.github.io/kv-raft/)** (interface in Portuguese): the same Go code, compiled to WebAssembly, runs a 5-node cluster in the browser. You can take nodes down, split the network and watch every message travel.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/demo-escuro.gif">
  <img alt="KV Raft demo" src="docs/demo.gif">
</picture>


## Architecture

```mermaid
flowchart LR
  client["Client<br/>HTTP or demo"] -->|"put, del, get"| leader
  subgraph cluster["5-node cluster"]
    leader["Leader"] -->|"append entries, heartbeats,<br/>snapshot"| f1["Follower"]
    leader --> f2["Follower"]
    leader --> f3["Follower"]
    leader --> f4["Follower"]
  end
  leader --> store["kv.Loja<br/>applies the committed log"]
  leader --> disk["Storage<br/>term, vote, log and snapshot<br/>written atomically"]
```

Each node has its own store and storage. Nodes talk through the same transport interface: HTTP in `cmd/kvnode` or the simulated network in `sim`, used by the tests and the demo.
## What is implemented

- **Leader election** with randomized election timeouts and the voting rule that only accepts candidates with an up-to-date log (section 5.4.1 of the paper).
- **Log replication** with fast backtracking on conflicts and majority commit only for entries from the current term (section 5.4.2), including the no-op entry every leader writes when it takes over.
- **Pre-vote**: a node that was cut off asks whether it would win before raising the term, so rejoining does not depose the leader. A leader that loses contact with the majority steps down.
- **Persistence** of the term, vote and log in an append-only file with a checksum and `fsync` on every change. A crash halfway through a write returns to the last complete state; corruption in the middle stops the node from starting. If the disk fails, the node stops without confirming anything.
- **Linearizable reads with ReadIndex**: the leader confirms it is still leader with a round of heartbeats and answers from the applied state, without writing the read to the log.
- **Log compaction with snapshots**: every so many entries, the state becomes a snapshot and the log shrinks. A node that fell behind receives the whole snapshot.
- **Membership changes while running**: nodes join and leave one at a time (the single-server change from section 4.1 of the Raft dissertation). The configuration is a log entry and takes effect as soon as it reaches each node's log; a new node starts empty, gets everything from the leader and only votes once it is in the configuration; a removed leader keeps going until its own removal is committed, then steps down. The tests replace the whole cluster (1, 2, 3 → 3, 4, 5) while writing, including removing the leader, and the linearizability checker verifies about 900 operations made during the changes. In the HTTP server, each node's address travels in the log entry, so a new node joins without any list and a restarted node forgets no one.
- **No duplicate requests**: each request carries a client id and a sequence number. If the client retries after a timeout and the request was already in the log, the copy is ignored. The request table is saved in the snapshot.
- **Sharding**: each group is a whole Raft cluster, and a range of keys moves from one to another while the database is running, without losing a write, even if whoever moves it crashes halfway ([decision 12](docs/decisoes/0012-divisao-em-grupos.md), in Portuguese).
- **Change data capture**: other systems follow every confirmed write, in order, and carry on from the same point when the leader changes ([decision 13](docs/decisoes/0013-publicar-mudancas.md), in Portuguese).
- **Transactions across groups**: writes to different clusters all at once, or not at all. If the coordinator crashes, the next client finishes the job ([decision 14, in Portuguese](docs/decisoes/0014-transacoes.md)).
- **Metrics and a health page**: `/metrics` in Prometheus format and `/painel` for the whole cluster, with no dependencies.
- **TLA+ models** of Raft and of the transactions in [`tla/`](tla), checked on every push. The script also removes four rules, one at a time, and requires the checker to find the resulting error.
- **Expiring keys and range scans**: `?vence=30s` makes a key disappear on every node at the same point of the log, and `?prefixo=` lists keys in order, page by page, even across groups.
- **HTTP server** (`cmd/kvnode`): each node is a process, and writes sent to a follower are redirected to the leader.

## Tests

The tests in [`sim/`](sim) build clusters with a simulated network, random delays, crashes and partitions, and check Raft's guarantees:

| Test | Guarantee |
| --- | --- |
| `TestUmLiderPorTermo` | There are never two leaders in the same term |
| `TestReplicaEmTodos` | Every confirmed write reaches all nodes |
| `TestQuedaDoLider` | A new leader takes over and nothing confirmed is lost; the returning node receives what it missed |
| `TestParticaoMinoria` | An isolated minority confirms nothing, and discards what was not confirmed when it returns |
| `TestLogsIguais` | All logs are identical up to the committed index, even with crashes along the way |

CI runs everything three times with Go's race detector (`-race`).

### Consistency check

The tests above check specific cases. To check the whole guarantee, [`lin/`](lin) has a **linearizability** checker, using the Wing and Gong algorithm with Lowe's state cache, the same approach as Porcupine and Knossos.

`TestLinearizavelComFalhas` runs 5 concurrent clients for 6 seconds while a "nemesis" isolates the leader in a partition, crashes nodes and heals the network. Each client records when it asked, when it got an answer and what it got. At the end, the checker looks for a single order of the roughly 3,000 operations that explains every answer. If there is none, the test fails and names the key.

To make sure the test catches real bugs, I broke the code on purpose: with reads that skip the leadership check, the test failed in every run. With the correct code, it passes.

`TestLinearizavelMudandoFaixasComFalhas` does the same with three groups while key ranges move and whoever moves them crashes on purpose at any step. A copy built only from the published changes must match the database at the end.

### Jepsen

Every week, [Jepsen](https://jepsen.io) tests the real binaries on five machines while it kills nodes, freezes processes and cuts the network. It is then given a build with a bug added on purpose, and must reject it. To repeat, with Docker and Go: `./jepsen/rodar.sh`.

## Performance

![Throughput and latency](docs/bench.png)

On the simulated cluster, with 1 to 5 ms of delay per message, 3 nodes reach about **5,300 writes and 10,400 reads per second** with 64 clients. Reads scale better because ReadIndex writes nothing to the log. Writes slow down with 5 nodes, because each one waits for 3 nodes instead of 2. To reproduce: `go run ./cmd/bench`.

Sharding raises write throughput: 976 writes per second with one group of 3 nodes, 1,848 with two and 3,298 with four (256 clients, 5 to 15 ms of delay, at most 16 entries per message). To reproduce: `go run ./cmd/bench grupos`.

## Run

```bash
go test -race ./...

# 3-process cluster (the secret stops other machines on the network from posing as a node)
export KVRAFT_SEGREDO=change-me
go run ./cmd/kvnode -id 1 -addr :8001 -pares 2=http://localhost:8002,3=http://localhost:8003
go run ./cmd/kvnode -id 2 -addr :8002 -pares 1=http://localhost:8001,3=http://localhost:8003
go run ./cmd/kvnode -id 3 -addr :8003 -pares 1=http://localhost:8001,2=http://localhost:8002

curl -L -X PUT -d "Kubrick" localhost:8001/kv/diretor
curl -L localhost:8002/kv/diretor
```

To replace nodes without stopping the cluster, start the new one with `-entrar` (join) and ask any node for the change:

```bash
go run ./cmd/kvnode -id 4 -addr :8004 -entrar

curl -L -X POST -H "X-Cluster-Segredo: $KVRAFT_SEGREDO" -d '{"id":4,"url":"http://localhost:8004"}' localhost:8001/membros
curl -L -X DELETE -H "X-Cluster-Segredo: $KVRAFT_SEGREDO" localhost:8001/membros/1
curl localhost:8002/membros
```

If the nodes run on different machines, use `-url` to set the address the others can reach. After removing a node, stop its process: if it does not know it left, it keeps asking for votes and can trigger needless elections.

## Structure

- `raft/`: the algorithm (election, replication, persistence)
- `kv/`: the key-value state machine
- `jepsen/`: the Jepsen test
- `lin/`: the linearizability checker
- `cmd/bench/`: the throughput and latency benchmark
- `sim/`: in-memory cluster with a simulated network, used by the tests and the demo
- `cmd/kvnode/`: HTTP server for one node
- `grupos/` and `cmd/roteador/`: sharding and the router
- `cmd/espelho/`: follows the changes and writes them to a file
- `cmd/wasm/` and `web/`: browser demo

## Technical decisions

The main design choices, with the alternatives and trade-offs, are recorded (in Portuguese) in [docs/decisoes](docs/decisoes/README.md).

## License

MIT
