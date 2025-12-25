using Raft.Consensus.StateMachines;

namespace Raft.Tests.Unit;

public sealed class KeyValueStateMachineTests
{
    [Fact]
    public void Set_StoresTheValueAndEchoesIt()
    {
        var machine = new KeyValueStateMachine();

        var result = machine.Apply(1, KeyValueCommand.Set("a", "1").Serialize());

        Assert.Equal("1", result);
        Assert.Equal("1", machine.Read("a"));
    }

    [Fact]
    public void Get_ReturnsNullForAMissingKey()
    {
        var machine = new KeyValueStateMachine();

        Assert.Null(machine.Apply(1, KeyValueCommand.Get("missing").Serialize()));
    }

    [Fact]
    public void Delete_RemovesTheKey()
    {
        var machine = new KeyValueStateMachine();
        machine.Apply(1, KeyValueCommand.Set("a", "1").Serialize());

        machine.Apply(2, KeyValueCommand.Delete("a").Serialize());

        Assert.Null(machine.Read("a"));
        Assert.Equal(0, machine.Count);
    }

    [Fact]
    public void TheSameCommandsInTheSameOrder_ProduceTheSameState()
    {
        // Determinism is the entire contract a state machine owes Raft.
        var commands = new[]
        {
            KeyValueCommand.Set("b", "2").Serialize(),
            KeyValueCommand.Set("a", "1").Serialize(),
            KeyValueCommand.Delete("b").Serialize(),
            KeyValueCommand.Set("c", "3").Serialize(),
        };

        var first = new KeyValueStateMachine();
        var second = new KeyValueStateMachine();
        for (var i = 0; i < commands.Length; i++)
        {
            first.Apply(i + 1, commands[i]);
            second.Apply(i + 1, commands[i]);
        }

        Assert.Equal(first.Snapshot(), second.Snapshot());
        Assert.Equal(first.Capture(), second.Capture());
    }

    [Fact]
    public void Capture_DoesNotDependOnInsertionOrder()
    {
        // Two servers that applied the same writes in the same order must produce byte identical
        // snapshots, otherwise a snapshot transfer would look like a divergence.
        var forward = new KeyValueStateMachine();
        forward.Apply(1, KeyValueCommand.Set("a", "1").Serialize());
        forward.Apply(2, KeyValueCommand.Set("z", "26").Serialize());

        var backward = new KeyValueStateMachine();
        backward.Apply(1, KeyValueCommand.Set("z", "26").Serialize());
        backward.Apply(2, KeyValueCommand.Set("a", "1").Serialize());

        Assert.Equal(forward.Capture(), backward.Capture());
    }

    [Fact]
    public void Restore_ReplacesTheWholeState()
    {
        var source = new KeyValueStateMachine();
        source.Apply(1, KeyValueCommand.Set("a", "1").Serialize());
        source.Apply(2, KeyValueCommand.Set("b", "2").Serialize());

        var target = new KeyValueStateMachine();
        target.Apply(1, KeyValueCommand.Set("stale", "x").Serialize());
        target.Restore(source.Capture());

        Assert.Equal(source.Snapshot(), target.Snapshot());
        Assert.Null(target.Read("stale"));
    }

    [Fact]
    public void ACommandRoundTripsThroughItsPayload()
    {
        var command = KeyValueCommand.Set("k", "v");

        Assert.Equal(command, KeyValueCommand.Deserialize(command.Serialize()));
    }
}
