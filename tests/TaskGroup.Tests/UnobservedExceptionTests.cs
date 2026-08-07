using System.Runtime.CompilerServices;
using static TaskGroups.Tests.TestInfrastructure;

namespace TaskGroups.Tests;

/// <summary>
/// Proves the library's headline safety guarantee: no usage pattern, however
/// pathological, produces a <see cref="TaskScheduler.UnobservedTaskException"/>.
/// Parallel test execution is disabled assembly-wide, so every event observed
/// during this test is attributable.
/// </summary>
public class UnobservedExceptionTests
{
    [Fact]
    public async Task PathologicalUsagePatterns_ProduceZeroUnobservedTaskExceptions()
    {
        int unobservedCount = 0;
        EventHandler<UnobservedTaskExceptionEventArgs> handler = (_, args) =>
        {
            Interlocked.Increment(ref unobservedCount);
            args.SetObserved();
        };

        // Drain unobserved exceptions left behind by unrelated earlier work (the test
        // host itself can produce them) before arming the counter.
        for (int i = 0; i < 2; i++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
        }

        TaskScheduler.UnobservedTaskException += handler;
        try
        {
            await RunPathologicalPatternsAsync();

            for (int i = 0; i < 3; i++)
            {
                GC.Collect();
                GC.WaitForPendingFinalizers();
            }

            Assert.Equal(0, unobservedCount);
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= handler;
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async Task RunPathologicalPatternsAsync()
    {
        await FaultWithoutWaitThenDisposeAsync();
        await FaultThenAbandonEntirelyAsync();
        await FaultAfterExternalCancelThenAbandonAsync();
        await TryRunRejectionRacesAsync();
        await DisposeWithoutWaitDuringFaultStormAsync();
        await RunAsyncFaultStormThenDisposeAsync();
        await RunAsyncAdmissionCancelledByDisposeAsync();
        await SingleFlightAbandonedFaultingFlightAsync();
        await SingleFlightAllWaitersCancelThenFactoryFaultsAsync();
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async Task RunAsyncFaultStormThenDisposeAsync()
    {
        var group = new TaskGroup();
        var admissions = new Task[32];
        for (int i = 0; i < admissions.Length; i++)
        {
            admissions[i] = group.RunAsync(async ct =>
            {
                await Task.Yield();
                throw new InvalidOperationException("run-async storm fault");
            });
        }

        await Task.WhenAll(admissions);
        await group.DisposeAsync();
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async Task RunAsyncAdmissionCancelledByDisposeAsync()
    {
        // Admissions blocked on a saturated limit are cancelled when disposal cancels the
        // group token. The resulting tasks are Canceled, never Faulted, so even abandoning
        // them raises no unobserved exception; disposal completes without hanging.
        var group = new TaskGroup();
        group.SetLimit(1);
        var holderStarted = Signal();
        group.Run(async ct =>
        {
            holderStarted.TrySetResult();
            await AwaitCancellation(ct);
        });

        await holderStarted.Done();
        _ = group.RunAsync(ct => Task.CompletedTask);
        _ = group.RunAsync(ct => Task.CompletedTask);
        await group.DisposeAsync();
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async Task FaultWithoutWaitThenDisposeAsync()
    {
        var group = new TaskGroup();
        var faulted = Signal();
        group.Run(async ct =>
        {
            await Task.Yield();
            faulted.TrySetResult();
            throw new InvalidOperationException("never waited on");
        });

        await faulted.Done();
        await group.DisposeAsync();
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async Task FaultThenAbandonEntirelyAsync()
    {
        // No WaitAsync, no DisposeAsync: the group is simply dropped.
        var group = new TaskGroup();
        var faulted = Signal();
        group.Run(async ct =>
        {
            await Task.Yield();
            faulted.TrySetResult();
            throw new InvalidOperationException("abandoned");
        });

        await faulted.Done();
        while (group.Exceptions.Count == 0)
        {
            await Task.Yield();
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async Task FaultAfterExternalCancelThenAbandonAsync()
    {
        using var external = new CancellationTokenSource();
        var group = new TaskGroup(external.Token);
        var started = Signal();
        var faulted = Signal();
        group.Run(async ct =>
        {
            started.TrySetResult();
            var cancelled = Signal();
            await using var registration = ct.Register(() => cancelled.TrySetResult());
            await cancelled.Done();
            faulted.TrySetResult();
            throw new InvalidOperationException("real fault after external cancel");
        });

        await started.Done();
        external.Cancel();
        await faulted.Done();
        while (group.Exceptions.Count == 0)
        {
            await Task.Yield();
        }

        await group.DisposeAsync();
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async Task TryRunRejectionRacesAsync()
    {
        var group = new TaskGroup();
        group.SetLimit(1);
        var release = Signal();
        group.Run(async ct => await release.Done());
        var rejectors = new Task[4];
        for (int t = 0; t < rejectors.Length; t++)
        {
            rejectors[t] = Task.Run(() =>
            {
                for (int i = 0; i < 200; i++)
                {
                    group.TryRun(ct => Task.FromException(new InvalidOperationException("rejected racer")));
                }
            });
        }

        await Task.WhenAll(rejectors).Guarded();
        release.TrySetResult();
        while (!group.TryRun(ct => Task.FromException(new InvalidOperationException("accepted after the race"))))
        {
            await Task.Yield();
        }

        await group.DisposeAsync();
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async Task DisposeWithoutWaitDuringFaultStormAsync()
    {
        var group = new TaskGroup();
        for (int i = 0; i < 32; i++)
        {
            group.Run(async ct =>
            {
                await Task.Yield();
                throw new InvalidOperationException("storm fault");
            });
        }

        await group.DisposeAsync();
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async Task SingleFlightAbandonedFaultingFlightAsync()
    {
        var flights = new SingleFlight<string, int>();
        using var cts = new CancellationTokenSource();
        var factoryRunning = Signal();
        var factoryDone = Signal();

        Task<int> call = flights.RunAsync("key", async ct =>
        {
            factoryRunning.TrySetResult();
            await Task.Yield();
            factoryDone.TrySetResult();
            throw new InvalidOperationException("faulting flight");
        }, cts.Token);

        await factoryRunning.Done();
        await Assert.ThrowsAsync<InvalidOperationException>(() => call.Guarded());
        await factoryDone.Done();
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async Task SingleFlightAllWaitersCancelThenFactoryFaultsAsync()
    {
        // The shared result task faults after every waiter has cancelled away:
        // nobody is left to observe it except the library itself.
        var flights = new SingleFlight<string, int>();
        using var cts1 = new CancellationTokenSource();
        using var cts2 = new CancellationTokenSource();
        var flightCancelled = Signal();
        var factoryDone = Signal();

        async Task<int> Factory(CancellationToken ct)
        {
            await using var registration = ct.Register(() => flightCancelled.TrySetResult());
            await flightCancelled.Done();
            factoryDone.TrySetResult();
            throw new InvalidOperationException("faults into the void");
        }

        Task<int> first = flights.RunAsync("key", Factory, cts1.Token);
        Task<int> second = flights.RunAsync("key", Factory, cts2.Token);
        cts1.Cancel();
        cts2.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => first.Guarded());
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => second.Guarded());
        await factoryDone.Done();

        // The abandoned flight was sealed and detached by the last cancelling waiter,
        // so a fresh call starts fresh even while the old factory is still unwinding.
        Assert.Equal(0, await flights.RunAsync("key", ct => Task.FromResult(0)).Guarded());
    }
}
