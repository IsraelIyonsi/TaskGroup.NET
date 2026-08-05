using static TaskGroups.Tests.TestInfrastructure;

namespace TaskGroups.Tests;

/// <summary>
/// Ports of the semantics exercised by Go's golang.org/x/sync/errgroup tests
/// (errgroup_test.go): zero groups, first-error-wins, WithContext cancellation,
/// TryGo, and GoLimit.
/// </summary>
public class ErrgroupParityTests
{
    public static TheoryData<int> TaskCounts => new() { 0, 1, 2, 8 };

    [Theory]
    [MemberData(nameof(TaskCounts))]
    public async Task ZeroGroup_AllTasksSucceed_WaitReturnsNormally(int count)
    {
        await using var group = new TaskGroup();
        for (int i = 0; i < count; i++)
        {
            group.Run(async ct => await Task.Yield());
        }

        await group.WaitAsync().Guarded();
        Assert.Empty(group.Exceptions);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    public async Task FirstError_IsTheOneWaitReports_RegardlessOfHowManyFollow(int extraErrors)
    {
        var first = new InvalidOperationException("first");
        await using var group = new TaskGroup();
        group.Run(ct => Task.FromException(first));
        for (int i = 0; i < extraErrors; i++)
        {
            group.Run(async ct =>
            {
                var cancelled = Signal();
                await using var registration = ct.Register(() => cancelled.TrySetResult());
                await cancelled.Done();
                throw new ArgumentException("later");
            });
        }

        var thrown = await Assert.ThrowsAsync<InvalidOperationException>(() => group.WaitAsync().Guarded());
        Assert.Same(first, thrown);
        Assert.Equal(extraErrors + 1, group.Exceptions.Count);
    }

    [Fact]
    public async Task WithContext_AnErrorCancelsTheSharedToken()
    {
        // Go: g, ctx := errgroup.WithContext(...); a goroutine's error cancels ctx.
        await using var group = new TaskGroup();
        var tokenCancelled = Signal();
        await using var registration = group.Token.Register(() => tokenCancelled.TrySetResult());
        group.Run(ct => Task.FromException(new InvalidOperationException("boom")));

        await Assert.ThrowsAsync<InvalidOperationException>(() => group.WaitAsync().Guarded());
        await tokenCancelled.Done();
    }

    [Fact]
    public async Task WithContext_NoError_TokenNotCancelledByWait()
    {
        // Deliberate divergence from Go, documented in the README: Go's Wait cancels the
        // context even on success to release it; here the token stays uncancelled and
        // DisposeAsync releases the resources instead.
        await using var group = new TaskGroup();
        group.Run(async ct => await Task.Yield());
        await group.WaitAsync().Guarded();
        Assert.False(group.Token.IsCancellationRequested);
    }

    [Fact]
    public async Task WithContext_ParentCancellation_FlowsIntoTheGroupToken()
    {
        using var parent = new CancellationTokenSource();
        await using var group = new TaskGroup(parent.Token);
        var started = Signal();
        group.Run(async ct =>
        {
            started.TrySetResult();
            await AwaitCancellation(ct);
        });

        await started.Done();
        parent.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => group.WaitAsync().Guarded());
    }

    [Fact]
    public async Task TryGoParity_UnlimitedGroupsAlwaysAccept()
    {
        await using var group = new TaskGroup();
        var release = Signal();
        for (int i = 0; i < 32; i++)
        {
            Assert.True(group.TryRun(async ct => await release.Done()));
        }

        release.TrySetResult();
        await group.WaitAsync().Guarded();
    }

    [Fact]
    public async Task TryGoParity_LimitedGroupAcceptsExactlyLimit_WhileSaturated()
    {
        const int Limit = 4;
        await using var group = new TaskGroup();
        group.SetLimit(Limit);
        var release = Signal();
        int accepted = 0;
        for (int i = 0; i < 32; i++)
        {
            if (group.TryRun(async ct => await release.Done()))
            {
                accepted++;
            }
        }

        Assert.Equal(Limit, accepted);
        release.TrySetResult();
        await group.WaitAsync().Guarded();
    }

    [Fact]
    public async Task GoLimitParity_ConcurrencyStaysWithinTheLimit_UnderChurn()
    {
        const int Limit = 10;
        await using var group = new TaskGroup();
        group.SetLimit(Limit);
        int active = 0;
        int maxActive = 0;
        for (int i = 0; i < 300; i++)
        {
            group.Run(async ct =>
            {
                int now = Interlocked.Increment(ref active);
                InterlockedMax(ref maxActive, now);
                await Task.Yield();
                await Task.Yield();
                Interlocked.Decrement(ref active);
            });
        }

        await group.WaitAsync().Guarded();
        Assert.InRange(maxActive, 1, Limit);
    }
}
