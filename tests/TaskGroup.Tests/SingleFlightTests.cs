using static TaskGroups.Tests.TestInfrastructure;

namespace TaskGroups.Tests;

public class SingleFlightTests
{
    [Fact]
    public async Task ConcurrentCallers_ShareOneExecution_AndAllGetTheResult()
    {
        var flights = new SingleFlight<string, int>();
        int executions = 0;
        var release = Signal();

        async Task<int> Factory(CancellationToken ct)
        {
            Interlocked.Increment(ref executions);
            await release.Done();
            return 42;
        }

        Task<int> first = flights.RunAsync("key", Factory);
        Task<int> second = flights.RunAsync("key", Factory);
        Task<int> third = flights.RunAsync("key", Factory);
        release.TrySetResult();

        Assert.Equal(new[] { 42, 42, 42 }, await Task.WhenAll(first, second, third).Guarded());
        Assert.Equal(1, executions);
    }

    [Fact]
    public async Task NothingIsCached_TheNextCallAfterCompletionStartsFresh()
    {
        var flights = new SingleFlight<string, int>();
        int executions = 0;

        async Task<int> Factory(CancellationToken ct)
        {
            await Task.Yield();
            return Interlocked.Increment(ref executions);
        }

        Assert.Equal(1, await flights.RunAsync("key", Factory).Guarded());
        Assert.Equal(2, await flights.RunAsync("key", Factory).Guarded());
        Assert.Equal(3, await flights.RunAsync("key", Factory).Guarded());
    }

    [Fact]
    public async Task DifferentKeys_RunIndependentFlights()
    {
        var flights = new SingleFlight<string, string>();
        var release = Signal();
        int executions = 0;

        Func<string, Func<CancellationToken, Task<string>>> factoryFor = value => async ct =>
        {
            Interlocked.Increment(ref executions);
            await release.Done();
            return value;
        };

        Task<string> left = flights.RunAsync("left", factoryFor("L"));
        Task<string> right = flights.RunAsync("right", factoryFor("R"));
        release.TrySetResult();

        Assert.Equal("L", await left.Guarded());
        Assert.Equal("R", await right.Guarded());
        Assert.Equal(2, executions);
    }

    [Fact]
    public async Task FactoryException_FansOutTheSameInstance_ToEveryWaiter()
    {
        var flights = new SingleFlight<string, int>();
        var boom = new InvalidOperationException("boom");
        var release = Signal();

        async Task<int> Factory(CancellationToken ct)
        {
            await release.Done();
            throw boom;
        }

        Task<int> first = flights.RunAsync("key", Factory);
        Task<int> second = flights.RunAsync("key", Factory);
        release.TrySetResult();

        var firstThrown = await Assert.ThrowsAsync<InvalidOperationException>(() => first.Guarded());
        var secondThrown = await Assert.ThrowsAsync<InvalidOperationException>(() => second.Guarded());
        Assert.Same(boom, firstThrown);
        Assert.Same(boom, secondThrown);
    }

    [Fact]
    public async Task FactoryException_FansOutTheSameInstance_ThroughCancellableWaits()
    {
        var flights = new SingleFlight<string, int>();
        var boom = new InvalidOperationException("boom");
        var release = Signal();
        using var cts1 = new CancellationTokenSource();
        using var cts2 = new CancellationTokenSource();

        async Task<int> Factory(CancellationToken ct)
        {
            await release.Done();
            throw boom;
        }

        Task<int> first = flights.RunAsync("key", Factory, cts1.Token);
        Task<int> second = flights.RunAsync("key", Factory, cts2.Token);
        release.TrySetResult();

        Assert.Same(boom, await Assert.ThrowsAsync<InvalidOperationException>(() => first.Guarded()));
        Assert.Same(boom, await Assert.ThrowsAsync<InvalidOperationException>(() => second.Guarded()));
    }

    [Fact]
    public async Task ExceptionsAreNotCached_TheNextCallRetries()
    {
        var flights = new SingleFlight<string, int>();
        int executions = 0;

        async Task<int> Factory(CancellationToken ct)
        {
            await Task.Yield();
            if (Interlocked.Increment(ref executions) == 1)
            {
                throw new InvalidOperationException("first attempt fails");
            }

            return 7;
        }

        await Assert.ThrowsAsync<InvalidOperationException>(() => flights.RunAsync("key", Factory).Guarded());
        Assert.Equal(7, await flights.RunAsync("key", Factory).Guarded());
        Assert.Equal(2, executions);
    }

    [Fact]
    public async Task CallerCancellation_CancelsOnlyThatCallersWait_TheFlightContinues()
    {
        var flights = new SingleFlight<string, int>();
        var factoryTokenFired = Signal();
        var factoryRegistered = Signal();
        var release = Signal();
        int executions = 0;

        async Task<int> Factory(CancellationToken ct)
        {
            Interlocked.Increment(ref executions);
            await using var registration = ct.Register(() => factoryTokenFired.TrySetResult());
            factoryRegistered.TrySetResult();
            await release.Done();
            return 99;
        }

        using var cts1 = new CancellationTokenSource();
        using var cts2 = new CancellationTokenSource();
        using var cts3 = new CancellationTokenSource();
        Task<int> first = flights.RunAsync("key", Factory, cts1.Token);
        Task<int> second = flights.RunAsync("key", Factory, cts2.Token);
        Task<int> third = flights.RunAsync("key", Factory, cts3.Token);

        // Wait until the factory's registration exists, so the negative assertion below
        // is checking the real invariant rather than a factory that has not started yet.
        await factoryRegistered.Done();
        cts1.Cancel();
        cts2.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => first.Guarded());
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => second.Guarded());
        Assert.False(factoryTokenFired.Task.IsCompleted);

        release.TrySetResult();
        Assert.Equal(99, await third.Guarded());
        Assert.Equal(1, executions);
    }

    [Fact]
    public async Task WhenEveryWaiterCancels_TheFlightTokenFires()
    {
        var flights = new SingleFlight<string, int>();
        var factoryTokenFired = Signal();
        int executions = 0;

        async Task<int> Factory(CancellationToken ct)
        {
            Interlocked.Increment(ref executions);
            try
            {
                await AwaitCancellation(ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                // Observe the firing from the factory's own cancellation unwind. A token
                // registration is the wrong observer here: the unwind disposes it, and a
                // disposed registration can be unregistered before it ever runs.
                factoryTokenFired.TrySetResult();
                throw;
            }

            return 0;
        }

        using var cts1 = new CancellationTokenSource();
        using var cts2 = new CancellationTokenSource();
        using var cts3 = new CancellationTokenSource();
        Task<int> first = flights.RunAsync("key", Factory, cts1.Token);
        Task<int> second = flights.RunAsync("key", Factory, cts2.Token);
        Task<int> third = flights.RunAsync("key", Factory, cts3.Token);

        cts1.Cancel();
        cts2.Cancel();
        cts3.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => first.Guarded());
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => second.Guarded());
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => third.Guarded());

        // The invariant is that the flight token fires once the last waiter is gone; the
        // proving signal is raised by the factory on its own schedule, so await it
        // instead of asserting it already happened.
        await factoryTokenFired.Done();

        async Task<int> Fresh(CancellationToken ct)
        {
            await Task.Yield();
            return Interlocked.Increment(ref executions);
        }

        Assert.Equal(2, await flights.RunAsync("key", Fresh).Guarded());
    }

    [Fact]
    public async Task ANonCancellableWaiter_KeepsTheFlightAlive_WhenOthersCancel()
    {
        var flights = new SingleFlight<string, int>();
        var factoryTokenFired = Signal();
        var factoryRegistered = Signal();
        var release = Signal();

        async Task<int> Factory(CancellationToken ct)
        {
            await using var registration = ct.Register(() => factoryTokenFired.TrySetResult());
            factoryRegistered.TrySetResult();
            await release.Done();
            return 5;
        }

        using var cts = new CancellationTokenSource();
        Task<int> cancellable = flights.RunAsync("key", Factory, cts.Token);
        Task<int> permanent = flights.RunAsync("key", Factory);

        await factoryRegistered.Done();
        cts.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => cancellable.Guarded());
        Assert.False(factoryTokenFired.Task.IsCompleted);

        release.TrySetResult();
        Assert.Equal(5, await permanent.Guarded());
    }

    [Fact]
    public async Task APreCancelledToken_NeverJoinsOrStartsAFlight()
    {
        var flights = new SingleFlight<string, int>();
        int executions = 0;
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        Task<int> call = flights.RunAsync("key", ct =>
        {
            Interlocked.Increment(ref executions);
            return Task.FromResult(1);
        }, cts.Token);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => call.Guarded());
        Assert.Equal(0, executions);
    }

    [Fact]
    public async Task Forget_DetachesTheCurrentFlight_OldWaitersStillComplete()
    {
        var flights = new SingleFlight<string, string>();
        var releaseOld = Signal();
        var releaseNew = Signal();

        Task<string> oldCall = flights.RunAsync("key", async ct =>
        {
            await releaseOld.Done();
            return "old";
        });

        flights.Forget("key");

        Task<string> newCall = flights.RunAsync("key", async ct =>
        {
            await releaseNew.Done();
            return "new";
        });

        releaseNew.TrySetResult();
        Assert.Equal("new", await newCall.Guarded());

        releaseOld.TrySetResult();
        Assert.Equal("old", await oldCall.Guarded());
    }

    [Fact]
    public async Task Forget_DoesNotDisturbAFlightStartedAfterIt()
    {
        var flights = new SingleFlight<string, int>();
        var release = Signal();
        int executions = 0;

        async Task<int> Factory(CancellationToken ct)
        {
            Interlocked.Increment(ref executions);
            await release.Done();
            return 1;
        }

        flights.Forget("key");
        Task<int> first = flights.RunAsync("key", Factory);
        Task<int> second = flights.RunAsync("key", Factory);
        release.TrySetResult();

        Assert.Equal(new[] { 1, 1 }, await Task.WhenAll(first, second).Guarded());
        Assert.Equal(1, executions);
    }

    [Fact]
    public async Task SynchronouslyCompletingFactory_FansOutWithoutHanging()
    {
        var flights = new SingleFlight<string, int>();
        Assert.Equal(13, await flights.RunAsync("key", ct => Task.FromResult(13)).Guarded());
    }

    [Fact]
    public async Task CustomComparer_DeduplicatesEquivalentKeys()
    {
        var flights = new SingleFlight<string, int>(StringComparer.OrdinalIgnoreCase);
        int executions = 0;
        var release = Signal();

        async Task<int> Factory(CancellationToken ct)
        {
            Interlocked.Increment(ref executions);
            await release.Done();
            return 8;
        }

        Task<int> lower = flights.RunAsync("key", Factory);
        Task<int> upper = flights.RunAsync("KEY", Factory);
        release.TrySetResult();

        Assert.Equal(new[] { 8, 8 }, await Task.WhenAll(lower, upper).Guarded());
        Assert.Equal(1, executions);
    }

    [Fact]
    public async Task NullArguments_Throw()
    {
        var flights = new SingleFlight<string, int>();
        await Assert.ThrowsAsync<ArgumentNullException>(() => flights.RunAsync(null!, ct => Task.FromResult(1)));
        await Assert.ThrowsAsync<ArgumentNullException>(() => flights.RunAsync("key", null!));
        Assert.Throws<ArgumentNullException>(() => flights.Forget(null!));
    }

    [Fact]
    public async Task InsideATaskGroup_SingleFlightDeduplicatesAcrossGroupTasks()
    {
        var flights = new SingleFlight<string, int>();
        int executions = 0;
        var release = Signal();
        int total = 0;

        async Task<int> Factory(CancellationToken ct)
        {
            Interlocked.Increment(ref executions);
            await release.Done();
            return 10;
        }

        await using var group = new TaskGroup();
        using var allJoined = new CountdownEvent(4);
        for (int i = 0; i < 4; i++)
        {
            group.Run(async ct =>
            {
                Task<int> call = flights.RunAsync("shared", Factory, ct);
                allJoined.Signal();
                Interlocked.Add(ref total, await call);
            });
        }

        Assert.True(await Task.Run(() => allJoined.Wait(TestTimeout)));
        release.TrySetResult();
        await group.WaitAsync().Guarded();
        Assert.Equal(40, total);
        Assert.Equal(1, executions);
    }
}
