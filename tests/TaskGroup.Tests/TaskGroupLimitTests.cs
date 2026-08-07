using static TaskGroups.Tests.TestInfrastructure;

namespace TaskGroups.Tests;

public class TaskGroupLimitTests
{
    [Fact]
    public async Task SetLimit_AfterAnySpawn_ThrowsInvalidOperation()
    {
        await using var group = new TaskGroup();
        group.Run(ct => Task.CompletedTask);
        Assert.Throws<InvalidOperationException>(() => group.SetLimit(4));
        await group.WaitAsync().Guarded();
    }

    [Fact]
    public async Task SetLimit_AfterARejectedTryRun_ThrowsInvalidOperation()
    {
        await using var group = new TaskGroup();
        group.SetLimit(0);
        Assert.False(group.TryRun(ct => Task.CompletedTask));
        Assert.Throws<InvalidOperationException>(() => group.SetLimit(4));
        await group.WaitAsync().Guarded();
    }

    [Fact]
    public async Task SetLimit_MayBeAdjusted_BeforeTheFirstSpawn()
    {
        await using var group = new TaskGroup();
        group.SetLimit(1);
        group.SetLimit(-1);
        int completed = 0;
        for (int i = 0; i < 10; i++)
        {
            Assert.True(group.TryRun(async ct =>
            {
                await Task.Yield();
                Interlocked.Increment(ref completed);
            }));
        }

        await group.WaitAsync().Guarded();
        Assert.Equal(10, completed);
    }

    [Fact]
    public async Task ActiveTasks_NeverExceedTheLimit()
    {
        const int Limit = 10;
        const int Total = 200;
        await using var group = new TaskGroup();
        group.SetLimit(Limit);
        int active = 0;
        int maxActive = 0;
        for (int i = 0; i < Total; i++)
        {
            group.Run(async ct =>
            {
                int now = Interlocked.Increment(ref active);
                InterlockedMax(ref maxActive, now);
                await Task.Yield();
                Interlocked.Decrement(ref active);
            });
        }

        await group.WaitAsync().Guarded();
        Assert.InRange(maxActive, 1, Limit);
    }

    [Fact]
    public async Task Run_AtSaturation_BlocksUntilASlotFrees()
    {
        var group = new TaskGroup();
        group.SetLimit(1);
        var holderStarted = Signal();
        var releaseHolder = Signal();
        group.Run(async ct =>
        {
            holderStarted.TrySetResult();
            await releaseHolder.Done();
        });
        await holderStarted.Done();

        bool secondRan = false;
        Task blockedSpawn = Task.Run(() => group.Run(async ct =>
        {
            await Task.Yield();
            secondRan = true;
        }));

        Task winner = await Task.WhenAny(blockedSpawn, Task.Delay(TimeSpan.FromMilliseconds(200)));
        Assert.NotSame(blockedSpawn, winner);
        releaseHolder.TrySetResult();
        await blockedSpawn.Guarded();
        await group.WaitAsync().Guarded();
        await group.DisposeAsync();
        Assert.True(secondRan);
    }

    [Fact]
    public async Task TryRun_AtSaturation_ReturnsFalseWithoutSpawning()
    {
        await using var group = new TaskGroup();
        group.SetLimit(1);
        var holderStarted = Signal();
        var releaseHolder = Signal();
        group.Run(async ct =>
        {
            holderStarted.TrySetResult();
            await releaseHolder.Done();
        });
        await holderStarted.Done();

        bool rejectedRan = false;
        Assert.False(group.TryRun(ct =>
        {
            rejectedRan = true;
            return Task.CompletedTask;
        }));

        releaseHolder.TrySetResult();
        await group.WaitAsync().Guarded();
        Assert.False(rejectedRan);
    }

    [Fact]
    public async Task TryRun_AfterASlotFrees_SucceedsAgain()
    {
        await using var group = new TaskGroup();
        group.SetLimit(1);
        var holderStarted = Signal();
        var releaseHolder = Signal();
        group.Run(async ct =>
        {
            holderStarted.TrySetResult();
            await releaseHolder.Done();
        });
        await holderStarted.Done();
        Assert.False(group.TryRun(ct => Task.CompletedTask));

        releaseHolder.TrySetResult();
        await group.WaitAsync().Guarded();

        await using var second = new TaskGroup();
        second.SetLimit(1);
        Assert.True(second.TryRun(ct => Task.CompletedTask));
        await second.WaitAsync().Guarded();
    }

    [Fact]
    public async Task TryRun_FromInsideAGroupTaskAtSaturation_IsTheSafeAlternative()
    {
        await using var group = new TaskGroup();
        group.SetLimit(1);
        bool? innerAccepted = null;
        group.Run(async ct =>
        {
            innerAccepted = group.TryRun(async inner => await Task.Yield());
            await Task.Yield();
        });

        await group.WaitAsync().Guarded();
        Assert.False(innerAccepted);
    }

    [Fact]
    public async Task Run_FromInsideAGroupTask_UnblocksWhenASiblingFreesASlot()
    {
        await using var group = new TaskGroup();
        group.SetLimit(2);
        var holderStarted = Signal();
        var releaseHolder = Signal();
        var spawnerStarted = Signal();
        bool innerRan = false;
        group.Run(async ct =>
        {
            holderStarted.TrySetResult();
            await releaseHolder.Done();
        });
        await holderStarted.Done();
        group.Run(async ct =>
        {
            spawnerStarted.TrySetResult();
            group.Run(async inner =>
            {
                await Task.Yield();
                innerRan = true;
            });
            await Task.Yield();
        });

        await spawnerStarted.Done();
        releaseHolder.TrySetResult();
        await group.WaitAsync().Guarded();
        Assert.True(innerRan);
    }

    [Fact]
    public async Task Run_FromInsideTheOnlySlotHolder_DeadlocksAsDocumented()
    {
        // The documented trap, mirrored from Go: a group task that calls Run while it
        // holds the only slot blocks forever, because the slot it is waiting for is its
        // own. This test intentionally leaks one blocked thread pool thread and the
        // group; TryRun is the safe alternative proven above.
        var group = new TaskGroup();
        group.SetLimit(1);
        var reachedRun = Signal();
        group.Run(ct =>
        {
            reachedRun.TrySetResult();
            group.Run(inner => Task.CompletedTask);
            return Task.CompletedTask;
        });

        await reachedRun.Done();
        Task wait = group.WaitAsync();
        Task winner = await Task.WhenAny(wait, Task.Delay(TimeSpan.FromMilliseconds(300)));
        Assert.NotSame(wait, winner);
    }

    [Fact]
    public async Task LimitZero_RejectsEveryTryRun()
    {
        await using var group = new TaskGroup();
        group.SetLimit(0);
        Assert.False(group.TryRun(ct => Task.CompletedTask));
        Assert.False(group.TryRun(ct => Task.CompletedTask));
        await group.WaitAsync().Guarded();
    }

    [Fact]
    public async Task WithoutALimit_TryRunAlwaysSucceeds()
    {
        await using var group = new TaskGroup();
        int completed = 0;
        for (int i = 0; i < 100; i++)
        {
            Assert.True(group.TryRun(async ct =>
            {
                await Task.Yield();
                Interlocked.Increment(ref completed);
            }));
        }

        await group.WaitAsync().Guarded();
        Assert.Equal(100, completed);
    }

    [Fact]
    public async Task LimitZero_BlockingRun_BlocksForever()
    {
        // A zero limit means no slot ever frees, so the blocking Run never returns. This
        // documents the behaviour and intentionally leaks one blocked thread pool thread
        // and the group; TryRun (proven above) is the non-blocking alternative, and
        // RunAsync awaits the (never-arriving) slot without pinning a thread.
        var group = new TaskGroup();
        group.SetLimit(0);
        Task blockedSpawn = Task.Run(() => group.Run(ct => Task.CompletedTask));

        Task winner = await Task.WhenAny(blockedSpawn, Task.Delay(TimeSpan.FromMilliseconds(300)));
        Assert.NotSame(blockedSpawn, winner);
    }

    [Fact]
    public async Task DisposeAsync_HangsOnABlockedRun_DocumentedTrap()
    {
        // Disposal waits for in-flight tasks, so a Run still blocked on a saturated limit
        // keeps DisposeAsync from completing: cancelling the group token does not unblock
        // the blocking Run. This is the trap RunAsync makes unreachable. Here it is proven
        // bounded, then unwound cleanly by freeing the slot so nothing leaks.
        var group = new TaskGroup();
        group.SetLimit(1);
        var holderStarted = Signal();
        var releaseHolder = Signal();
        group.Run(async ct =>
        {
            holderStarted.TrySetResult();
            await releaseHolder.Done();
        });
        await holderStarted.Done();

        // Spawn a second Run that blocks on the saturated limiter, and confirm it is
        // genuinely blocked (past the disposed check, now inside limiter.Wait) before
        // disposing, so the test exercises the hang rather than racing disposal against
        // the spawn's rejection path.
        Task blockedSpawn = Task.Run(() => group.Run(ct => Task.CompletedTask));
        Task blockedWinner = await Task.WhenAny(blockedSpawn, Task.Delay(TimeSpan.FromMilliseconds(200)));
        Assert.NotSame(blockedSpawn, blockedWinner);

        ValueTask dispose = group.DisposeAsync();
        Task disposeTask = dispose.AsTask();
        Task disposeWinner = await Task.WhenAny(disposeTask, Task.Delay(TimeSpan.FromMilliseconds(300)));
        Assert.NotSame(disposeTask, disposeWinner);

        // Free the slot: the holder completes, the blocked Run is admitted and finishes,
        // pending drains to zero, and the already-cancelled disposal now completes.
        releaseHolder.TrySetResult();
        await blockedSpawn.Guarded();
        await disposeTask.Guarded();
    }
}
