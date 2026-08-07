using System.Collections.Concurrent;
using static TaskGroups.Tests.TestInfrastructure;

namespace TaskGroups.Tests;

/// <summary>
/// Every code sample in README.md, compiled and executed exactly as pasted there,
/// with only the fake I/O helpers supplied around them.
/// </summary>
public class ReadmeSamplesTests
{
    [Fact]
    public async Task LeadSample_FetchThreeApis_AllSucceed()
    {
        static async Task<string> FetchAsync(string path, CancellationToken ct)
        {
            await Task.Yield();
            ct.ThrowIfCancellationRequested();
            return $"data:{path}";
        }

        // README lead sample, verbatim.
        string? profile = null;
        string? orders = null;
        string? recommendations = null;

        await using var group = new TaskGroup();

        group.Run(async ct => profile = await FetchAsync("/profile", ct));
        group.Run(async ct => orders = await FetchAsync("/orders", ct));
        group.Run(async ct => recommendations = await FetchAsync("/recommendations", ct));

        await group.WaitAsync();
        // End of README lead sample.

        Assert.Equal("data:/profile", profile);
        Assert.Equal("data:/orders", orders);
        Assert.Equal("data:/recommendations", recommendations);
    }

    [Fact]
    public async Task LeadSample_FirstFailureCancelsTheOtherTwo_AndIsRethrown()
    {
        var outage = new HttpRequestException("orders backend is down");
        var slowStarted = Signal();
        var slowCancelled = Signal();

        async Task<string> FetchAsync(string path, CancellationToken ct)
        {
            if (path == "/orders")
            {
                await slowStarted.Done();
                throw outage;
            }

            slowStarted.TrySetResult();
            try
            {
                await AwaitCancellation(ct);
            }
            catch (OperationCanceledException)
            {
                slowCancelled.TrySetResult();
                throw;
            }

            return "unreachable";
        }

        string? profile = null;
        string? orders = null;

        await using var group = new TaskGroup();
        group.Run(async ct => profile = await FetchAsync("/profile", ct));
        group.Run(async ct => orders = await FetchAsync("/orders", ct));

        var thrown = await Assert.ThrowsAsync<HttpRequestException>(() => group.WaitAsync().Guarded());
        Assert.Same(outage, thrown);
        await slowCancelled.Done();
        Assert.Null(profile);
        Assert.Null(orders);
    }

    [Fact]
    public async Task BoundedFanOutSample_ProcessesEverythingWithinTheLimit()
    {
        string[] customerIds = Enumerable.Range(1, 40).Select(i => $"cus_{i}").ToArray();
        var processed = new ConcurrentBag<string>();
        int active = 0;
        int maxActive = 0;

        async Task ProcessAsync(string id, CancellationToken ct)
        {
            int now = Interlocked.Increment(ref active);
            InterlockedMax(ref maxActive, now);
            await Task.Yield();
            processed.Add(id);
            Interlocked.Decrement(ref active);
        }

        // README bounded fan-out sample, verbatim.
        await using var group = new TaskGroup();
        group.SetLimit(4);

        foreach (string id in customerIds)
        {
            group.Run(ct => ProcessAsync(id, ct)); // blocks here, never inside a group task
        }

        await group.WaitAsync();
        // End of README bounded fan-out sample.

        Assert.Equal(customerIds.OrderBy(i => i), processed.OrderBy(i => i));
        Assert.InRange(maxActive, 1, 4);
    }

    [Fact]
    public async Task RunAsyncSample_BoundedFanOut_WithoutBlockingAThread()
    {
        string[] customerIds = Enumerable.Range(1, 40).Select(i => $"cus_{i}").ToArray();
        var processed = new ConcurrentBag<string>();
        int active = 0;
        int maxActive = 0;

        async Task ProcessAsync(string id, CancellationToken ct)
        {
            int now = Interlocked.Increment(ref active);
            InterlockedMax(ref maxActive, now);
            await Task.Yield();
            processed.Add(id);
            Interlocked.Decrement(ref active);
        }

        // README RunAsync bounded fan-out sample, verbatim.
        await using var group = new TaskGroup();
        group.SetLimit(4);

        foreach (string id in customerIds)
        {
            await group.RunAsync(ct => ProcessAsync(id, ct)); // awaits a slot, never blocks a thread
        }

        await group.WaitAsync();
        // End of README RunAsync bounded fan-out sample.

        Assert.Equal(customerIds.OrderBy(i => i), processed.OrderBy(i => i));
        Assert.InRange(maxActive, 1, 4);
    }

    [Fact]
    public async Task SingleFlightSample_CacheStampede_OneDatabaseLoadForAHundredCallers()
    {
        int databaseLoads = 0;
        var release = Signal();

        async Task<string> LoadProfileAsync(string userId, CancellationToken ct)
        {
            Interlocked.Increment(ref databaseLoads);
            await release.Done(); // a slow lookup: every request piles up behind it
            return $"profile-of-{userId}";
        }

        // README SingleFlight sample, verbatim.
        var flights = new SingleFlight<string, string>();

        Task<string> GetProfileAsync(string userId, CancellationToken ct) =>
            flights.RunAsync(userId, token => LoadProfileAsync(userId, token), ct);
        // End of README SingleFlight sample.

        var stampede = new Task<string>[100];
        Parallel.For(0, stampede.Length, i => stampede[i] = GetProfileAsync("user-7", CancellationToken.None));
        release.TrySetResult();

        string[] results = await Task.WhenAll(stampede).Guarded();
        Assert.Equal(1, databaseLoads);
        Assert.All(results, result => Assert.Equal("profile-of-user-7", result));
    }

    [Fact]
    public async Task DeadlockTrapSection_TryRunAlternative_CompilesAndBehavesAsDocumented()
    {
        await using var group = new TaskGroup();
        group.SetLimit(1);
        bool spawnedMore = true;

        // README deadlock-trap alternative, verbatim.
        group.Run(async ct =>
        {
            // At the limit, from inside a group task: never call Run here.
            spawnedMore = group.TryRun(async inner => await Task.Yield());
            await Task.Yield();
        });
        // End of README deadlock-trap alternative.

        await group.WaitAsync().Guarded();
        Assert.False(spawnedMore);
    }

    [Fact]
    public void PoolStarvationTrapSketch_CompilesAsPasted_ButIsNeverExecuted()
    {
        // The README's pool-starvation sketch deadlocks by design, which is exactly what
        // it warns about, so the suite verifies it compiles without ever invoking it.
        Action<TaskGroup, Func<CancellationToken, Task>> sketch = PoolStarvationDeadlockShape;
        Assert.NotNull(sketch);
    }

    private static void PoolStarvationDeadlockShape(TaskGroup group, Func<CancellationToken, Task> work)
    {
        // README pool-starvation sketch, verbatim.
        group.SetLimit(2);                          // both slots held by tasks awaiting a signal
        for (int i = 0; i < 8; i++)
            _ = Task.Run(() => group.Run(work));    // eight pool threads now block inside Run
        // the slot-holders' continuations have no pool thread left to resume on: deadlock
        // End of README pool-starvation sketch.
    }
}
