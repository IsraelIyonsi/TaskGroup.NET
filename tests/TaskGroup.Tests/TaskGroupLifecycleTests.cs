using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using static TaskGroups.Tests.TestInfrastructure;

namespace TaskGroups.Tests;

public class TaskGroupLifecycleTests
{
    [Fact]
    public async Task Run_AfterWaitAsyncCompleted_ThrowsInvalidOperation()
    {
        await using var group = new TaskGroup();
        group.Run(ct => Task.CompletedTask);
        await group.WaitAsync().Guarded();
        Assert.Throws<InvalidOperationException>(() => group.Run(ct => Task.CompletedTask));
        Assert.Throws<InvalidOperationException>(() => group.TryRun(ct => Task.CompletedTask));
    }

    [Fact]
    public async Task Run_AfterAnEmptyWaitAsync_ThrowsInvalidOperation()
    {
        await using var group = new TaskGroup();
        await group.WaitAsync().Guarded();
        Assert.Throws<InvalidOperationException>(() => group.Run(ct => Task.CompletedTask));
    }

    [Fact]
    public async Task Run_WhileWaitAsyncIsPending_FromInsideAGroupTask_IsSupported()
    {
        await using var group = new TaskGroup();
        int completed = 0;
        var releaseOuter = Signal();
        group.Run(async ct =>
        {
            await releaseOuter.Done();
            group.Run(async inner =>
            {
                await Task.Yield();
                Interlocked.Increment(ref completed);
            });
            Interlocked.Increment(ref completed);
        });

        Task wait = group.WaitAsync();
        releaseOuter.TrySetResult();
        await wait.Guarded();
        Assert.Equal(2, completed);
    }

    [Fact]
    public async Task DynamicSpawn_TasksSpawningTasks_AllComplete()
    {
        await using var group = new TaskGroup();
        int completed = 0;
        void SpawnChain(int depth)
        {
            group.Run(async ct =>
            {
                Interlocked.Increment(ref completed);
                await Task.Yield();
                if (depth > 0)
                {
                    SpawnChain(depth - 1);
                }
            });
        }

        SpawnChain(99);
        await group.WaitAsync().Guarded();
        Assert.Equal(100, completed);
    }

    [Fact]
    public async Task AsyncEnumerableConsumption_SpawningPerItem_AllItemsProcessed()
    {
        static async IAsyncEnumerable<int> ProduceAsync([EnumeratorCancellation] CancellationToken ct = default)
        {
            for (int i = 0; i < 25; i++)
            {
                await Task.Yield();
                yield return i;
            }
        }

        await using var group = new TaskGroup();
        var doubled = new ConcurrentBag<int>();
        await foreach (int item in ProduceAsync(group.Token))
        {
            group.Run(async ct =>
            {
                await Task.Yield();
                doubled.Add(item * 2);
            });
        }

        await group.WaitAsync().Guarded();
        Assert.Equal(25, doubled.Count);
        Assert.Equal(Enumerable.Range(0, 25).Select(i => i * 2), doubled.OrderBy(i => i));
    }

    [Fact]
    public async Task DisposeAsync_WithoutWait_CancelsRunningWork_AndDoesNotThrow()
    {
        var group = new TaskGroup();
        var started = Signal();
        var sawCancellation = Signal();
        group.Run(async ct =>
        {
            started.TrySetResult();
            try
            {
                await AwaitCancellation(ct);
            }
            catch (OperationCanceledException)
            {
                sawCancellation.TrySetResult();
                throw;
            }
        });

        await started.Done();
        await group.DisposeAsync();
        await sawCancellation.Done();
    }

    [Fact]
    public async Task DisposeAsync_WithoutWait_SwallowsFaults_ButStillRecordsThem()
    {
        var group = new TaskGroup();
        var boom = new InvalidOperationException("boom");
        var faulted = Signal();
        group.Run(async ct =>
        {
            await Task.Yield();
            faulted.TrySetResult();
            throw boom;
        });

        await faulted.Done();
        await group.DisposeAsync();
        Assert.Same(boom, Assert.Single(group.Exceptions));
    }

    [Fact]
    public async Task DisposeAsync_AfterASuccessfulWait_DoesNotCancelAnything()
    {
        var group = new TaskGroup();
        bool sawCancellation = false;
        group.Run(async ct =>
        {
            await Task.Yield();
            sawCancellation = ct.IsCancellationRequested;
        });

        await group.WaitAsync().Guarded();
        await group.DisposeAsync();
        Assert.False(sawCancellation);
        Assert.False(group.Token.IsCancellationRequested);
    }

    [Fact]
    public async Task DisposeAsync_IsIdempotent()
    {
        var group = new TaskGroup();
        group.Run(ct => Task.CompletedTask);
        await group.DisposeAsync();
        await group.DisposeAsync();
        await group.DisposeAsync();
    }

    [Fact]
    public async Task Run_AfterDispose_ThrowsObjectDisposed()
    {
        var group = new TaskGroup();
        await group.DisposeAsync();
        Assert.Throws<ObjectDisposedException>(() => group.Run(ct => Task.CompletedTask));
        Assert.Throws<ObjectDisposedException>(() => group.TryRun(ct => Task.CompletedTask));
        Assert.Throws<ObjectDisposedException>(() => group.SetLimit(1));
    }

    [Fact]
    public async Task WaitAsync_AfterDispose_ThrowsObjectDisposed()
    {
        var group = new TaskGroup();
        await group.DisposeAsync();
        await Assert.ThrowsAsync<ObjectDisposedException>(() => group.WaitAsync());
    }

    [Fact]
    public async Task WaitAsync_ObtainedBeforeDispose_SurfacesCancellationWhenDisposeInterrupts()
    {
        var group = new TaskGroup();
        var started = Signal();
        group.Run(async ct =>
        {
            started.TrySetResult();
            await AwaitCancellation(ct);
        });

        await started.Done();
        Task wait = group.WaitAsync();
        await group.DisposeAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => wait.Guarded());
    }

    [Fact]
    public async Task AwaitUsingPattern_RunWaitDispose_FlowsNaturally()
    {
        int result = 0;
        await using (var group = new TaskGroup())
        {
            group.Run(async ct =>
            {
                await Task.Yield();
                result = 21;
            });
            await group.WaitAsync().Guarded();
        }

        Assert.Equal(21, result);
    }

    [Fact]
    public async Task GroupIsNotReusable_AfterQuiescing()
    {
        await using var group = new TaskGroup();
        group.Run(ct => Task.CompletedTask);
        await group.WaitAsync().Guarded();
        Assert.Throws<InvalidOperationException>(() => group.Run(ct => Task.CompletedTask));

        await using var fresh = new TaskGroup();
        fresh.Run(ct => Task.CompletedTask);
        await fresh.WaitAsync().Guarded();
    }

    [Fact]
    public async Task DisposeAsync_ReleasesTheLinkedTokenRegistration_OnAnExternalToken()
    {
        // A group linked to an external token registers on that token; completing with
        // WaitAsync alone leaves the linked source (and its registration) alive for the
        // external token's lifetime, while DisposeAsync releases it. This probes the leak
        // by churning many groups against one long-lived external token and comparing the
        // memory retained on the leak path against the disposal path. Bounds are generous
        // so the assertion turns only on the structural difference, not on GC noise.
        const int Groups = 30_000;

        static async Task<long> RetainedAfterAsync(int groups, bool dispose)
        {
            using var external = new CancellationTokenSource();
            for (int i = 0; i < 4; i++)
            {
                GC.Collect();
                GC.WaitForPendingFinalizers();
            }

            long before = GC.GetTotalMemory(forceFullCollection: true);
            for (int i = 0; i < groups; i++)
            {
                var group = new TaskGroup(external.Token);
                await group.WaitAsync();
                if (dispose)
                {
                    await group.DisposeAsync();
                }
            }

            long after = GC.GetTotalMemory(forceFullCollection: true);

            // Keep the external source rooted past the measurement so leaked registrations
            // are genuinely retained on the leak path.
            GC.KeepAlive(external);
            return after - before;
        }

        long leaked = await RetainedAfterAsync(Groups, dispose: false);
        long disposed = await RetainedAfterAsync(Groups, dispose: true);

        Assert.True(
            leaked - disposed > 1_000_000,
            $"expected the undisposed path to retain far more; leaked={leaked}, disposed={disposed}");
    }
}
