# HTTP API

Every server exposes three surfaces on the same port: the key value store for clients, the peer to
peer routes Raft itself uses, and fault injection for demos.

Interactive Swagger UI lives at `http://localhost:8081/swagger` once a node is running.

## Key value store

Only the leader serves these. Any other server answers `307 Temporary Redirect` with a `Location`
header pointing at the leader, or `503` when an election is in progress and nobody knows who leads.
`307` rather than `302` is deliberate: the method has to survive the redirect, or a client would
turn a `PUT` into a `GET` and silently drop the write.

### Write a key

```bash
curl -X PUT http://localhost:8081/kv/colour \
  -H 'content-type: application/json' \
  -d '{ "value": "green" }'
```

```json
{ "key": "colour", "value": "green", "index": 2, "linearizable": true }
```

`index` is the log index the write was committed at. The call does not return until the entry is
committed on a majority and applied, so a `200` means the write survives the loss of any minority of
the cluster.

### Read a key

```bash
curl http://localhost:8081/kv/colour
```

```json
{ "key": "colour", "value": "green", "index": 0, "linearizable": false }
```

The leader answers from its own state machine. That is one round trip cheaper and it can be stale: a
leader deposed by a partition it has not noticed yet keeps answering from state that is no longer
current. `index` is `0` because nothing was written to the log.

For a read that cannot be stale, order it through the log:

```bash
curl 'http://localhost:8081/kv/colour?linearizable=true'
```

```json
{ "key": "colour", "value": "green", "index": 3, "linearizable": true }
```

This costs a full round of replication and can only be answered by a leader that can still commit,
which is exactly what makes it safe. See [design.md](design.md#reads) for why the cheaper strict read
from section 8 of the paper is not implemented.

### Delete a key

```bash
curl -X DELETE http://localhost:8081/kv/colour
```

```json
{ "key": "colour", "value": null, "index": 4, "linearizable": true }
```

### When this server is not the leader

```json
{
  "message": "This server is not the leader. n2 is.",
  "leaderId": "n2",
  "leaderAddress": "http://localhost:8082/kv/colour"
}
```

Status is `307` with the same address in `Location`. During an election the status is `503` and
`leaderId` is `null`, because the honest answer is that nobody knows yet.

## Cluster state

### `GET /raft/status`

What this server believes, with no attempt to reconcile it against anyone else. During a partition
two servers genuinely disagree, and that disagreement is the useful part.

```json
{
  "nodeId": "n2",
  "role": "Leader",
  "term": 4,
  "leaderId": "n2",
  "votedFor": "n2",
  "commitIndex": 12,
  "lastApplied": 12,
  "lastLogIndex": 12,
  "lastLogTerm": 4,
  "snapshotIndex": 0,
  "followers": [
    { "nodeId": "n1", "nextIndex": 13, "matchIndex": 12, "sendingSnapshot": false }
  ]
}
```

`followers` is empty unless this server is the leader, because only a leader tracks replication
progress. `sendingSnapshot` is true while a follower is too far behind to be caught up from the log
and is being sent the state machine instead.

### `GET /raft/log?from=1&count=50`

A window of this server's log. Entries a snapshot has already replaced are gone, so a window that
starts below `snapshotIndex` begins at the first entry that still exists.

```json
[
  { "index": 1, "term": 4, "kind": "NoOp", "command": "" },
  { "index": 2, "term": 4, "kind": "Command", "command": "{\"operation\":\"Set\",\"key\":\"colour\",\"value\":\"green\"}" }
]
```

`NoOp` is the blank entry a leader appends when it takes office, section 8 of the paper.

## Peer to peer

These carry the algorithm itself, and clients have no reason to call them. Each message type gets
its own route, so the payloads stay plain records with no type discriminator to keep in sync.

| Route | Message |
| ----- | ------- |
| `POST /raft/request-vote` | A candidate asking for a vote. |
| `POST /raft/request-vote-reply` | The voter's answer. |
| `POST /raft/append-entries` | Entries to replicate, or a heartbeat when there are none. |
| `POST /raft/append-entries-reply` | The follower's answer. |
| `POST /raft/install-snapshot` | One chunk of a snapshot. |
| `POST /raft/install-snapshot-reply` | The follower's progress restoring it. |

Every one answers `202` and nothing else. Replies are separate posts travelling the other way, which
mirrors how the consensus core sees the world and means a lost response is indistinguishable from a
lost request. Raft handles both the same way, by sending again.

## Fault injection

Unauthenticated, and meant for a laptop or a demo cluster. Do not map these routes anywhere that
faces an untrusted network.

### `GET /admin/faults`

```json
{ "frozen": false, "blocked": [], "addedLatencyMs": 0 }
```

### `POST /admin/faults`

Fields left out keep their current value.

```bash
# cut this server off from two peers, in both directions
curl -X POST http://localhost:8081/admin/faults \
  -H 'content-type: application/json' \
  -d '{ "blocked": ["n2", "n3"] }'

# stall it: it stops ticking and ignores its inbox, keeping everything it holds
curl -X POST http://localhost:8081/admin/faults \
  -H 'content-type: application/json' \
  -d '{ "frozen": true }'

# slow every message it sends
curl -X POST http://localhost:8081/admin/faults \
  -H 'content-type: application/json' \
  -d '{ "addedLatencyMs": 250 }'
```

Blocking is applied on both send and receive, so naming a peer produces a symmetric partition rather
than a one way link.

Stalling is not a crash: nothing volatile is lost, which models a long garbage collection pause or a
hung thread rather than a dead process. For a real crash, stop the container; the simulator covers
crash and restart properly.

### `DELETE /admin/faults`

Removes every injected fault from this server.

The dashboard drives all of this from one place, including cluster wide splits, at
`http://localhost:8090`.
