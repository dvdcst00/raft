# The consensus core

<xref:Raft.Consensus.Node.RaftNode> is the whole algorithm and nothing else. Three ways in, one
way out:

```csharp
public RaftOutput Tick();                        // one unit of logical time has passed
public RaftOutput Receive(RaftMessage message);  // a peer said something
public ProposeResult Propose(string command);    // a client wants something committed
```

<xref:Raft.Consensus.Node.RaftOutput> carries the messages the node would like sent and the
entries it applied. It never sends anything itself, which is what lets the same class run behind an
HTTP transport in production and inside a seeded scheduler in the tests.

Timeouts are counted in ticks rather than wall clock time, so the core holds no clock at all. A host
multiplies ticks by <xref:Raft.Consensus.Configuration.RaftOptions.TickInterval>; the simulator
just calls `Tick` in a loop and gets the same behaviour with no real time passing.

## Election

Section 5.2, with the randomized timeout that makes split votes rare and self correcting: a server
draws a fresh timeout in `[ElectionTimeoutMinTicks, ElectionTimeoutMaxTicks)` every time it resets
its election timer, including at the start of each attempt.

The subtlety worth pointing at is the vote restriction from section 5.4.1. A voter grants its vote
only to a candidate whose log is at least as up to date as its own: the later last term wins, and on
a tie the longer log wins. Without it a candidate missing committed entries could take office and
overwrite them.

A new leader appends a blank <xref:Raft.Domain.LogEntryKind> entry for its own term. It
looks like a curiosity until you read the commit rule below: without an entry of its own, a leader
cannot commit anything at all, and so cannot learn which of its predecessors' entries are safe.

## Replication

<xref:Raft.Consensus.Messages.AppendEntriesRequest> carries `PrevLogIndex` and `PrevLogTerm`. A
follower stores the new entries only if it holds a matching entry there, which by induction means
the two logs agree on everything before it: the Log Matching Property.

Two details that are easy to get wrong, and are tested directly:

**Truncation is conditional.** A follower deletes entries only where they genuinely conflict, that
is where the same index holds a different term. Truncating on every append would let a delayed
retransmission of an older request silently delete entries the follower had since accepted.

**Rejections carry a hint.** A follower that rejects reports
<xref:Raft.Consensus.Messages.AppendEntriesReply.ConflictTerm> and the first index of that term,
so the leader skips a whole term per round trip instead of walking back one index at a time. Every
follower log in Figure 7 of the paper is repaired in at most one rejection per distinct term in it,
and the test suite asserts that bound.

### The commit rule

A leader advances its commit index to the highest `N` such that a majority of match indexes reach
`N` **and** `log[N].term == currentTerm`.

That second clause is the whole of section 5.4.2, and Figure 8 is the counterexample it exists to
prevent: an entry from an earlier term can sit on a majority and still be overwritten by a future
leader. Committing an entry from the current term commits everything before it in one step, which is
why the blank entry matters.

### Batching

A leader keeps at most one AppendEntries carrying entries outstanding per follower. While one is in
flight, new proposals accumulate in the log and ride along with the next send.

This is not a micro optimisation. Without it a leader under load sends one message per proposal per
follower and spends its round trips re-sending overlapping batches; the benchmark measured 381
messages per commit on a three server cluster where the floor is four. With it, one AppendEntries
carries twenty odd entries and the message count falls to the floor.

## Compaction

Section 7. A server takes a snapshot once it has applied
<xref:Raft.Consensus.Configuration.RaftOptions.SnapshotThreshold> entries past its last one, and
discards the entries it replaces. The snapshot keeps the index and term of its last entry alive so
the consistency check for the first entry after it still has something to match against.

A leader that has discarded the next entry a follower needs sends
<xref:Raft.Consensus.Messages.InstallSnapshotRequest> instead. Snapshots are split into chunks,
which is not an optimisation either: each chunk is a sign of life from the leader, so restoring a
large snapshot does not cost the follower an election timeout.

Figure 13, step 6 is implemented as written. A follower that already holds the entry the snapshot
ends at keeps everything after it; a follower whose log contradicts the snapshot throws all of it
away.

## Storage

<xref:Raft.Consensus.Abstractions.IRaftStorage> is synchronous on purpose. The paper requires
persistent state to reach stable storage before the server replies to the RPC that changed it, so
there is no useful concurrency to win: a server that forgot the vote it cast could vote twice in one
term and elect two leaders.

Two implementations ship: an in memory one for tests and the simulator, and a file backed one that
frames each log record with a checksum so a torn write at the tail of the file is discarded on
recovery rather than replayed. See the [design notes](design.md#storage-and-durability) for the
format.
