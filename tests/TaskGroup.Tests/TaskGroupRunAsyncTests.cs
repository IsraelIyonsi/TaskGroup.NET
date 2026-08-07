using static TaskGroups.Tests.TestInfrastructure;

namespace TaskGroups.Tests;

/// <summary>
/// Covers <see cref="TaskGroup.RunAsync"/>: asynchronous slot acquisition that never
/// blocks a caller thread, the structural fix for both blocking-<c>Run</c> deadlock
/// traps. Every positive outcome is driven by <see cref="TaskCompletionSource"/>
/// choreography; the two negative assertions use a bounded delay only to prove a task
/// does not complete, which is robust.
/// </summary>
public class TaskGroupRunAsyncTests
{
    [Fact]
    public async Task RunAsync_AtSaturation_DoesNotBlockTheCallingThread_AndCompletesWhenASlotFrees()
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

        // Called directly on the test thread: unlike the blocking Run, this returns a task
        // immediately without pinning the caller, so no Task.Run wrapper is needed.
        bool secondRan = false;
        Task admission = group.RunAsync(async ct =>
        {
            await Task.Yield();
            secondRan = true;
        });

        Task winner = await Task.WhenAny(admission, Task.Delay(TimeSpan.FromMilliseconds(200)));
        Assert.NotSame(admission, winner);
        Assert.False(admission.IsCompleted);

        releaseHolder.TrySetResult();
        await admission.Guarded();
        await group.WaitAsync().Guarded();
        Assert.True(secondRan);
    }

    [Fact]
    public async Task RunAsync_WithoutALimit_DispatchesImmediately()
    {
        await using var group = new TaskGroup();
        int completed = 0;
        Task admission = group.RunAsync(async ct =>
        {
            await Task.Yield();
            Interlocked.Increment(ref completed);
        });

        await admission.Guarded();
        Assert.True(admission.IsCompletedSuccessfully);
        await group.WaitAsync().Guarded();
        Assert.Equal(1, completed);
    }

    [Fact]
    public async Task RunAsync_FromInsideTheOnlySlotHolder_DoesNotSelfDeadlock()
    {
        // The exact shape that deadlocks with the blocking Run (see
        // Run_FromInsideTheOnlySlotHolder_DeadlocksAsDocumented). RunAsync defers admission
        // instead of blocking, so the outer task returns, frees its slot, and the inner
        // work is then admitted and runs. No thread is pinned; the group completes.
        await using var group = new TaskGroup();
        group.SetLimit(1);
        bool innerRan = false;
        var innerDone = Signal();
        group.Run(ct =>
        {
            _ = group.RunAsync(async inner =>
            {
                await Task.Yield();
                innerRan = true;
                innerDone.TrySetResult();
            });
            return Task.CompletedTask;
        });

        await group.WaitAsync().Guarded();
        await innerDone.Done();
        Assert.True(innerRan);
    }

    [Fact]
    public async Task RunAsync_FromInsideAGroupTask_UnblocksWhenASiblingFreesASlot()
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
            await group.RunAsync(async inner =>
            {
                await Task.Yield();
                innerRan = true;
            });
        });

        await spawnerStarted.Done();
        releaseHolder.TrySetResult();
        await group.WaitAsync().Guarded();
        Assert.True(innerRan);
    }

    [Fact]
    public async Task RunAsync_FirstFaultWins_AndIsRethrownAsTheSameInstance()
    {
        var boom = new InvalidOperationException("boom");
        var siblingStarted = Signal();
        var siblingSawCancellation = Signal();
        await using var group = new TaskGroup();
        await group.RunAsync(async ct =>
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
        await group.RunAsync(async ct =>
        {
            await siblingStarted.Done();
            throw boom;
        });

        var thrown = await Assert.ThrowsAsync<InvalidOperationException>(() => group.WaitAsync().Guarded());
        Assert.Same(boom, thrown);
        await siblingSawCancellation.Done();
        Assert.True(group.Token.IsCancellationRequested);
    }

    [Fact]
    public async Task RunAsync_FaultStorm_OneFaultWins_AndAllAreRecorded()
    {
        const int Faults = 32;
        var group = new TaskGroup();
        var exceptions = new InvalidOperationException[Faults];
        for (int i = 0; i < Faults; i++)
        {
            exceptions[i] = new InvalidOperationException($"fault {i}");
            int index = i;
            await group.RunAsync(ct => Task.FromException(exceptions[index]));
        }

        var thrown = await Assert.ThrowsAsync<InvalidOperationException>(() => group.WaitAsync().Guarded());
        Assert.Contains(thrown, exceptions);
        Assert.Same(thrown, group.Exceptions[0]);
        Assert.Equal(Faults, group.Exceptions.Count);
        await group.DisposeAsync();
    }

    [Fact]
    public async Task RunAsync_CooperativeCancellationInsideWork_IsNotRecordedAsAFault()
    {
        var boom = new InvalidOperationException("boom");
        var siblingStarted = Signal();
        await using var group = new TaskGroup();
        await group.RunAsync(async ct =>
        {
            siblingStarted.TrySetResult();
            await AwaitCancellation(ct);
        });
        await group.RunAsync(async ct =>
        {
            await siblingStarted.Done();
            throw boom;
        });

        await Assert.ThrowsAsync<InvalidOperationException>(() => group.WaitAsync().Guarded());
        Assert.Same(boom, Assert.Single(group.Exceptions));
    }

    [Fact]
    public async Task RunAsync_MixedWithRunAndTryRun_AllCompleteWithinTheLimit()
    {
        const int Limit = 4;
        await using var group = new TaskGroup();
        group.SetLimit(Limit);
        int active = 0;
        int maxActive = 0;
        int completed = 0;

        async Task Work(CancellationToken ct)
        {
            int now = Interlocked.Increment(ref active);
            InterlockedMax(ref maxActive, now);
            await Task.Yield();
            Interlocked.Decrement(ref active);
            Interlocked.Increment(ref completed);
        }

        int accepted = 0;
        for (int i = 0; i < 60; i++)
        {
            switch (i % 3)
            {
                case 0:
                    await group.RunAsync(Work);
                    accepted++;
                    break;
                case 1:
                    group.Run(Work);
                    accepted++;
                    break;
                default:
                    if (group.TryRun(Work))
                    {
                        accepted++;
                    }

                    break;
            }
        }

        await group.WaitAsync().Guarded();
        Assert.Equal(accepted, completed);
        Assert.InRange(maxActive, 1, Limit);
    }

    [Fact]
    public async Task DisposeAsync_CompletesCleanly_WhenRunAsyncCallersAreAwaitingASlot()
    {
        var group = new TaskGroup();
        group.SetLimit(1);
        var holderStarted = Signal();
        group.Run(async ct =>
        {
            holderStarted.TrySetResult();
            await AwaitCancellation(ct);
        });
        await holderStarted.Done();

        // These admissions cannot be granted while the holder keeps the only slot. On
        // disposal the group token is cancelled: an admission is usually cancelled before a
        // slot frees, but SemaphoreSlim.WaitAsync has an inherent race where the slot the
        // finishing holder releases can be handed to a waiter an instant before its
        // cancellation is observed, so that admission is admitted and runs to completion.
        // Either terminal state is correct; what must always hold is that disposal drains
        // and completes, no admission faults, and the group records no fault.
        Task a = group.RunAsync(ct => Task.CompletedTask);
        Task b = group.RunAsync(ct => Task.CompletedTask);
        Task c = group.RunAsync(ct => Task.CompletedTask);

        Task admissions = Task.WhenAll(a, b, c);
        Task winner = await Task.WhenAny(admissions, Task.Delay(TimeSpan.FromMilliseconds(200)));
        Assert.NotSame(admissions, winner);

        // Bounded: DisposeAsync must complete rather than hang on the slot-blocked callers.
        await group.DisposeAsync().AsTask().Guarded();

        static async Task AssertCanceledOrCompleted(Task admission)
        {
            try
            {
                await admission.Guarded();
            }
            catch (OperationCanceledException)
            {
                // Admission cancelled before a slot freed: a valid terminal state.
            }

            Assert.False(admission.IsFaulted);
            Assert.True(
                admission.Status is TaskStatus.RanToCompletion or TaskStatus.Canceled,
                $"admission ended in unexpected state {admission.Status}");
        }

        await AssertCanceledOrCompleted(a);
        await AssertCanceledOrCompleted(b);
        await AssertCanceledOrCompleted(c);

        // DisposeAsync only completes once pending drains to zero, so its completion above is
        // itself the proof that accounting settled; no fault may be recorded on either path.
        Assert.Empty(group.Exceptions);
    }

    [Fact]
    public async Task RunAsync_RunTokenCancels_CancelsOnlyThatAdmission_NotTheGroup()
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

        using var runCts = new CancellationTokenSource();
        bool abandonedRan = false;
        Task abandoned = group.RunAsync(async ct =>
        {
            await Task.Yield();
            abandonedRan = true;
        }, runCts.Token);

        runCts.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => abandoned.Guarded());
        Assert.False(group.Token.IsCancellationRequested);
        Assert.Empty(group.Exceptions);

        releaseHolder.TrySetResult();
        await group.WaitAsync().Guarded();
        Assert.False(abandonedRan);
    }

    [Fact]
    public async Task RunAsync_WithNullWork_ThrowsArgumentNullSynchronously()
    {
        await using var group = new TaskGroup();
        Assert.Throws<ArgumentNullException>(() => { _ = group.RunAsync(null!); });
        await group.WaitAsync().Guarded();
    }

    [Fact]
    public async Task RunAsync_AfterQuiesced_ThrowsInvalidOperationSynchronously()
    {
        await using var group = new TaskGroup();
        await group.WaitAsync().Guarded();
        Assert.Throws<InvalidOperationException>(() => { _ = group.RunAsync(ct => Task.CompletedTask); });
    }

    [Fact]
    public async Task RunAsync_AfterDispose_ThrowsObjectDisposedSynchronously()
    {
        var group = new TaskGroup();
        await group.DisposeAsync();
        Assert.Throws<ObjectDisposedException>(() => { _ = group.RunAsync(ct => Task.CompletedTask); });
    }
}
