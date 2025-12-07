namespace Raft.Domain;

/// <summary>
/// The three states a Raft server can be in. In normal operation exactly one server in the
/// cluster is a leader and every other server is a follower.
/// </summary>
public enum RaftRole
{
    /// <summary>Passive. Answers RPCs from leaders and candidates but issues none of its own.</summary>
    Follower = 0,

    /// <summary>Standing for election after its election timeout elapsed with no viable leader.</summary>
    Candidate = 1,

    /// <summary>Handles every client request and drives replication to the followers.</summary>
    Leader = 2,
}
