# .NET API

Generated from the XML doc comments on the three libraries that carry the algorithm. The build
treats those comments as mandatory: all three compile with `TreatWarningsAsErrors`, so an
undocumented public member fails CI rather than reaching this page empty.

| Assembly | What lives there |
| --- | --- |
| `Raft.Domain` | <xref:Raft.Domain.LogEntry>, <xref:Raft.Domain.HardState>, <xref:Raft.Domain.Snapshot>, <xref:Raft.Domain.RaftRole>. No dependencies. |
| `Raft.Consensus` | <xref:Raft.Consensus.Node.RaftNode>, the storage and state machine contracts, the RPC records, and an in memory log. |
| `Raft.Simulation` | <xref:Raft.Simulation.SimulatedCluster>, <xref:Raft.Simulation.SafetyMonitor> and the fault injection around them. |

The hosts, `Raft.Infrastructure` and `Raft.Node`, are deliberately absent: they hold the clock, the
sockets and the files, and none of that is interesting enough to document type by type.
