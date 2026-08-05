using static TaskGroups.Tests.TestInfrastructure;

namespace TaskGroups.Tests;

public class TaskGroupBasicTests
{
    [Fact]
    public async Task WaitAsync_WithNoTasks_CompletesImmediately()
    {
        await using var group = new TaskGroup();
        await group.WaitAsync().Guarded();
    }

    [Fact]
    public async Task Run_SpawnsWork_AndWaitAsyncWaitsForAll()
    {
        await using var group = new TaskGroup();
        int completed = 0;
        for (int i = 0; i < 50; i++)
        {
            group.Run(async ct =>
            {
                await Task.Yield();
                Interlocked.Increment(ref completed);
            });
        }

        await group.WaitAsync().Guarded();
        Assert.Equal(50, completed);
    }

    [Fact]
    public async Task Run_ResultsFlowThroughCapturedVariables()
    {
        await using var group = new TaskGroup();
        int left = 0;
        int right = 0;
        group.Run(async ct =>
        {
            await Task.Yield();
            left = 2;
        });
        group.Run(async ct =>
        {
            await Task.Yield();
            right = 3;
        });

        await group.WaitAsync().Guarded();
        Assert.Equal(5, left + right);
    }

    [Fact]
    public async Task Run_NeverRunsInline_OnTheCallingThread()
    {
        await using var group = new TaskGroup();
        int callingThreadId = Environment.CurrentManagedThreadId;
        var blocker = Signal();
        int observedThreadId = -1;
        group.Run(ct =>
        {
            observedThreadId = Environment.CurrentManagedThreadId;
            blocker.TrySetResult();
            return Task.CompletedTask;
        });

        await blocker.Done();
        await group.WaitAsync().Guarded();
        Assert.NotEqual(callingThreadId, observedThreadId);
    }

    [Fact]
    public async Task WaitAsync_FirstFaultWins_AndIsRethrownAsTheSameInstance()
    {
        var boom = new InvalidOperationException("boom");
        var siblingStarted = Signal();
        await using var group = new TaskGroup();
        group.Run(async ct =>
        {
            siblingStarted.TrySetResult();
            await AwaitCancellation(ct);
        });
        group.Run(async ct =>
        {
            await siblingStarted.Done();
            throw boom;
        });

        var thrown = await Assert.ThrowsAsync<InvalidOperationException>(() => group.WaitAsync().Guarded());
        Assert.Same(boom, thrown);
    }

    [Fact]
    public async Task FirstFault_CancelsSiblings_ThroughTheGroupToken()
    {
        var siblingStarted = Signal();
        var siblingSawCancellation = Signal();
        await using var group = new TaskGroup();
        group.Run(async ct =>
        {
            siblingStarted.TrySetResult();
            try
            {
                await AwaitCancellation(ct);
            }
            catch (OperationCanceledException)
            {
                siblingSawCancellation.TrySetResult();
                throw;
            }
        });
        group.Run(async ct =>
        {
            await siblingStarted.Done();
            throw new InvalidOperationException("boom");
        });

        await Assert.ThrowsAsync<InvalidOperationException>(() => group.WaitAsync().Guarded());
        await siblingSawCancellation.Done();
        Assert.True(group.Token.IsCancellationRequested);
    }

    [Fact]
    public async Task CooperativeCancellation_IsNotRecordedAsAFault()
    {
        var boom = new InvalidOperationException("boom");
        var siblingStarted = Signal();
        await using var group = new TaskGroup();
        group.Run(async ct =>
        {
            siblingStarted.TrySetResult();
            await AwaitCancellation(ct);
        });
        group.Run(async ct =>
        {
            await siblingStarted.Done();
            throw boom;
        });

        await Assert.ThrowsAsync<InvalidOperationException>(() => group.WaitAsync().Guarded());
        Exception fault = Assert.Single(group.Exceptions);
        Assert.Same(boom, fault);
    }

    [Fact]
    public async Task Exceptions_RecordsLaterRealFaults_InOrder()
    {
        var first = new InvalidOperationException("first");
        var second = new ArgumentException("second");
        await using var group = new TaskGroup();
        group.Run(async ct =>
        {
            var cancelled = Signal();
            await using var registration = ct.Register(() => cancelled.TrySetResult());
            await cancelled.Done();
            throw second;
        });
        group.Run(ct => Task.FromException(first));

        var thrown = await Assert.ThrowsAsync<InvalidOperationException>(() => group.WaitAsync().Guarded());
        Assert.Same(first, thrown);
        Assert.Equal(new Exception[] { first, second }, group.Exceptions);
    }

    [Fact]
    public async Task OperationCanceledException_WhileGroupNotCancelled_IsARealFault()
    {
        using var unrelated = new CancellationTokenSource();
        unrelated.Cancel();
        await using var group = new TaskGroup();
        group.Run(ct => Task.FromCanceled(unrelated.Token));

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => group.WaitAsync().Guarded());
        Assert.Single(group.Exceptions);
        Assert.True(group.Token.IsCancellationRequested);
    }

    [Fact]
    public async Task ExternalCancellation_CancelsTheGroupToken_AndWaitAsyncThrowsOperationCanceled()
    {
        using var external = new CancellationTokenSource();
        var started = Signal();
        await using var group = new TaskGroup(external.Token);
        group.Run(async ct =>
        {
            started.TrySetResult();
            await AwaitCancellation(ct);
        });

        await started.Done();
        external.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => group.WaitAsync().Guarded());
        Assert.Empty(group.Exceptions);
    }

    [Fact]
    public async Task ExternalCancellation_AfterAllWorkSucceeded_StillSurfacesAsOperationCanceled()
    {
        using var external = new CancellationTokenSource();
        await using var group = new TaskGroup(external.Token);
        int result = 0;
        group.Run(async ct =>
        {
            await Task.Yield();
            result = 41;
        });

        external.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => group.WaitAsync().Guarded());
        Assert.Equal(41, result);
    }

    [Fact]
    public async Task WaitAsync_OnSuccess_LeavesTheTokenUncancelled()
    {
        await using var group = new TaskGroup();
        group.Run(async ct =>
        {
            await Task.Yield();
        });

        await group.WaitAsync().Guarded();
        Assert.False(group.Token.IsCancellationRequested);
    }

    [Fact]
    public async Task WaitAsync_CalledTwice_ReturnsTheSameOutcome()
    {
        var boom = new InvalidOperationException("boom");
        await using var group = new TaskGroup();
        group.Run(ct => Task.FromException(boom));

        var first = await Assert.ThrowsAsync<InvalidOperationException>(() => group.WaitAsync().Guarded());
        var second = await Assert.ThrowsAsync<InvalidOperationException>(() => group.WaitAsync().Guarded());
        Assert.Same(boom, first);
        Assert.Same(first, second);
    }

    [Fact]
    public async Task ConcurrentWaiters_AllObserveTheFirstFault()
    {
        var boom = new InvalidOperationException("boom");
        var release = Signal();
        await using var group = new TaskGroup();
        group.Run(async ct =>
        {
            await release.Done();
            throw boom;
        });

        Task[] waiters = [group.WaitAsync(), group.WaitAsync(), group.WaitAsync()];
        release.TrySetResult();
        foreach (Task waiter in waiters)
        {
            Assert.Same(boom, await Assert.ThrowsAsync<InvalidOperationException>(() => waiter.Guarded()));
        }
    }

    [Fact]
    public async Task Run_WithNullWork_ThrowsArgumentNull()
    {
        await using var group = new TaskGroup();
        Assert.Throws<ArgumentNullException>(() => group.Run(null!));
        Assert.Throws<ArgumentNullException>(() => group.TryRun(null!));
    }

    [Fact]
    public async Task Token_IsPassedToEveryWorkDelegate()
    {
        await using var group = new TaskGroup();
        CancellationToken observed = default;
        group.Run(ct =>
        {
            observed = ct;
            return Task.CompletedTask;
        });

        await group.WaitAsync().Guarded();
        Assert.Equal(group.Token, observed);
    }

    [Fact]
    public async Task FaultRethrow_PreservesTheOriginalStackTrace()
    {
        await using var group = new TaskGroup();
        group.Run(async ct =>
        {
            await Task.Yield();
            ThrowDeep();
        });

        var thrown = await Assert.ThrowsAsync<InvalidOperationException>(() => group.WaitAsync().Guarded());
        Assert.Contains(nameof(ThrowDeep), thrown.StackTrace);
    }

    private static void ThrowDeep() => throw new InvalidOperationException("deep");
}
