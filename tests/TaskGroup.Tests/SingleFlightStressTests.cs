using static TaskGroups.Tests.TestInfrastructure;

namespace TaskGroups.Tests;

public class SingleFlightStressTests
{
    [Fact]
    public async Task SameKeyStorm_OneThousandConcurrentCallers_ExactlyOneExecution()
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

        var calls = new Task<int>[1_000];
        Parallel.For(0, calls.Length, i => calls[i] = flights.RunAsync("key", Factory));
        release.TrySetResult();

        int[] results = await Task.WhenAll(calls).Guarded();
        Assert.Equal(1, executions);
        Assert.All(results, result => Assert.Equal(42, result));
    }

    [Fact]
    public async Task SequentialFlightStorm_NoCachingEver_EveryRoundExecutesOnce()
    {
        var flights = new SingleFlight<string, int>();
        int executions = 0;

        for (int round = 1; round <= 200; round++)
        {
            async Task<int> Factory(CancellationToken ct)
            {
                await Task.Yield();
                return Interlocked.Increment(ref executions);
            }

            Assert.Equal(round, await flights.RunAsync("key", Factory).Guarded());
        }
    }

    [Fact]
    public async Task CancellationStorm_RandomSubsetsCancel_InvariantsHoldEveryTime()
    {
        const int Waiters = 20;
        const int Seeds = 100;
        for (int seed = 0; seed < Seeds; seed++)
        {
            var random = new Random(seed);
            var flights = new SingleFlight<int, int>();
            var factoryTokenFired = Signal();
            var factoryRegistered = Signal();
            var release = Signal();
            int executions = 0;

            async Task<int> Factory(CancellationToken ct)
            {
                Interlocked.Increment(ref executions);
                await using var registration = ct.Register(() => factoryTokenFired.TrySetResult());
                factoryRegistered.TrySetResult();
                await Task.WhenAny(release.Task, factoryTokenFired.Task).Guarded();
                ct.ThrowIfCancellationRequested();
                return 42;
            }

            var sources = new CancellationTokenSource[Waiters];
            var calls = new Task<int>[Waiters];
            for (int i = 0; i < Waiters; i++)
            {
                sources[i] = new CancellationTokenSource();
                calls[i] = flights.RunAsync(seed, Factory, sources[i].Token);
            }

            // The invariants below observe a signal set by the factory's own token
            // registration; make sure that registration exists before any cancellation.
            await factoryRegistered.Done();

            bool[] cancelPlan = new bool[Waiters];
            for (int i = 0; i < Waiters; i++)
            {
                cancelPlan[i] = random.Next(2) == 0;
            }

            if (!cancelPlan.Any(static c => c))
            {
                cancelPlan[random.Next(Waiters)] = true;
            }

            bool allCancelled = cancelPlan.All(static c => c);
            Parallel.For(0, Waiters, i =>
            {
                if (cancelPlan[i])
                {
                    sources[i].Cancel();
                }
            });

            for (int i = 0; i < Waiters; i++)
            {
                if (cancelPlan[i])
                {
                    await Assert.ThrowsAnyAsync<OperationCanceledException>(() => calls[i].Guarded());
                }
            }

            if (allCancelled)
            {
                // The token is cancelled by the last leaving waiter; the signal proving
                // it is raised by the factory, so await it rather than asserting it
                // already happened.
                await factoryTokenFired.Done();
            }
            else
            {
                Assert.False(factoryTokenFired.Task.IsCompleted);
                release.TrySetResult();
                for (int i = 0; i < Waiters; i++)
                {
                    if (!cancelPlan[i])
                    {
                        Assert.Equal(42, await calls[i].Guarded());
                    }
                }
            }

            Assert.Equal(1, executions);
            foreach (CancellationTokenSource source in sources)
            {
                source.Dispose();
            }
        }
    }

    [Fact]
    public async Task ForgetStorm_ForgettingMidFlight_OldWaitersCompleteAndNewFlightsStart()
    {
        const int Iterations = 100;
        var flights = new SingleFlight<string, int>();
        for (int iteration = 0; iteration < Iterations; iteration++)
        {
            int oldExecutions = 0;
            int newExecutions = 0;
            var releaseOld = Signal();
            var releaseNew = Signal();

            Task<int> oldCall = flights.RunAsync("key", async ct =>
            {
                Interlocked.Increment(ref oldExecutions);
                await releaseOld.Done();
                return 1;
            });

            flights.Forget("key");

            Task<int> newCall = flights.RunAsync("key", async ct =>
            {
                Interlocked.Increment(ref newExecutions);
                await releaseNew.Done();
                return 2;
            });

            releaseOld.TrySetResult();
            releaseNew.TrySetResult();
            Assert.Equal(1, await oldCall.Guarded());
            Assert.Equal(2, await newCall.Guarded());
            Assert.Equal(1, oldExecutions);
            Assert.Equal(1, newExecutions);
        }
    }

    [Fact]
    public async Task CancelVsCompletePhotoFinish_EitherOutcome_NeverLeaksOrHangs()
    {
        // The caller's cancellation races the factory's completion at the same instant,
        // exercising the seal-versus-remove-last-waiter window. Awaiting both the caller
        // and the factory each round guarantees the flight has fully settled before the
        // next round, so exactly one execution per round is the invariant that proves no
        // flight leaks and none is double-run.
        const int Rounds = 3_000;
        var flights = new SingleFlight<string, int>();
        int executions = 0;
        for (int round = 0; round < Rounds; round++)
        {
            using var cts = new CancellationTokenSource();
            var release = Signal();
            var factoryDone = Signal();
            Task<int> call = flights.RunAsync("key", async ct =>
            {
                Interlocked.Increment(ref executions);
                try
                {
                    await release.Done();
                    return 1;
                }
                finally
                {
                    factoryDone.TrySetResult();
                }
            }, cts.Token);

            Parallel.Invoke(() => release.TrySetResult(), () => cts.Cancel());

            try
            {
                Assert.Equal(1, await call.Guarded());
            }
            catch (OperationCanceledException)
            {
                // The caller cancelling first is an equally valid outcome.
            }

            await factoryDone.Done();
        }

        Assert.Equal(Rounds, executions);

        // A clean call after the storm still starts a fresh flight: nothing was left behind.
        Assert.Equal(Rounds + 1, await flights.RunAsync("key", async ct =>
        {
            await Task.Yield();
            return Interlocked.Increment(ref executions);
        }).Guarded());
    }

    [Fact]
    public async Task InstantFactoryChurn_SealRemoveThenTryAddWaiter_AllCallersGetTheResult()
    {
        // A synchronously completing factory seals its flight almost immediately, so
        // concurrent callers on the same key routinely find a sealed flight and must retry
        // GetOrAdd. Across many rounds every caller must still receive the correct result
        // with no hang and no exception, proving the seal->remove->TryAddWaiter retry path.
        const int Rounds = 2_000;
        const int CallersPerRound = 4;
        var flights = new SingleFlight<int, int>();
        for (int round = 0; round < Rounds; round++)
        {
            int expected = round * 10;
            var calls = new Task<int>[CallersPerRound];
            Parallel.For(0, CallersPerRound, j => calls[j] = flights.RunAsync(round, ct => Task.FromResult(expected)));
            int[] results = await Task.WhenAll(calls).Guarded();
            Assert.All(results, value => Assert.Equal(expected, value));
        }
    }

    [Fact]
    public async Task ManyKeysStorm_FlightsStayIsolatedPerKey()
    {
        const int Keys = 100;
        const int CallersPerKey = 10;
        var flights = new SingleFlight<int, int>();
        int[] executionsPerKey = new int[Keys];
        var release = Signal();
        var calls = new Task<int>[Keys * CallersPerKey];
        Parallel.For(0, calls.Length, i =>
        {
            int key = i % Keys;
            calls[i] = flights.RunAsync(key, async ct =>
            {
                Interlocked.Increment(ref executionsPerKey[key]);
                await release.Done();
                return key;
            });
        });

        release.TrySetResult();
        int[] results = await Task.WhenAll(calls).Guarded();
        Assert.All(executionsPerKey, count => Assert.Equal(1, count));
        for (int i = 0; i < calls.Length; i++)
        {
            Assert.Equal(i % Keys, results[i]);
        }
    }
}
