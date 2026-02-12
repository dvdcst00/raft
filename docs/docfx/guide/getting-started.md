# Getting started

## Run a cluster

```bash
git clone https://github.com/dvdcst00/raft
cd raft
docker compose up --build
```

Five servers on ports 8081 to 8085, each with its own volume. That is not tidiness: the term, vote
and log on it are what let a restarted server rejoin without breaking safety, so sharing one would
be the same as corrupting it.

The console lands on `http://localhost:8090`.

## Write something

Only the leader accepts writes. Any other server answers `307` and points at the one it last heard
from, rather than proxying the request and hiding a partition behind a timeout:

```bash
curl -X PUT http://localhost:8081/kv/colour \
  -H 'content-type: application/json' \
  -d '{ "value": "green" }'
```

```json
{ "message": "This server is not the leader. n2 is.", "leaderId": "n2", "leaderAddress": "http://localhost:8082/kv/colour" }
```

```bash
curl -X PUT http://localhost:8082/kv/colour \
  -H 'content-type: application/json' \
  -d '{ "value": "green" }'
```

```json
{ "key": "colour", "value": "green", "index": 2, "linearizable": true }
```

The call does not return until the entry is committed on a majority and applied, so a `200` means
the write survives the loss of any minority of the cluster. The rest of the surface is in the
[HTTP API](api.md).

## Break it

The console's controls partition, stall and slow individual servers. Splitting two off a five server
cluster shows what the algorithm actually promises:

- the majority side keeps committing, and its term does not move
- the minority side elects candidate after candidate that can never win; its term climbs into the
  hundreds while its commit index does not move at all
- healing the split makes the stale side adopt the newer log, and nothing committed is lost

Everything the console does is also available over HTTP, under
[`/admin/faults`](api.md#fault-injection).

## Embed it instead

The consensus core is a library and the hosts are thin. To run a server inside your own process:

```csharp
builder.Services.AddRaft(
    cluster => builder.Configuration.GetSection(ClusterOptions.SectionName).Bind(cluster),
    raft => builder.Configuration.GetSection(RaftOptions.SectionName).Bind(raft));

builder.Services.AddRaftNode();
```

`AddRaft` registers the storage, the state machine, the transport and the host. `AddRaftNode`
starts the clock, which is what turns a registered server into a running one, so a process can hold
the pieces without leading anything.

Replacing the key value store with your own state machine means implementing
<xref:Raft.Consensus.Abstractions.IStateMachine>. The only thing Raft asks of it is determinism:
the same commands in the same order must reach the same state and return the same results.
