using static TaskGroups.Tests.TestInfrastructure;

namespace TaskGroups.Tests;

public class TaskGroupStressTests
{
    [Fact]
    public async Task RunStorm_ManyThreadsSpawning_EverySpawnedTaskExecutes()
    {
        const int Threads = 8;
        const int PerThread = 50;
        const int Iterations = 100;
        for (int iteration = 0; iteration < Iterations; iteration++)
        {
            await using var group = new TaskGroup();
            int executed = 0;
            var spawners = new Task[Threads];
            for (int t = 0; t < Threads; t++)
            {
                spawners[t] = Task.Run(() =>
                {
                    for (int i = 0; i < PerThread; i++)
                    {
                        group.Run(async ct =>
                        {
                            await Task.Yield();
                            Interlocked.Increment(ref executed);
                        });
                    }
                });
            }

            await Task.WhenAll(spawners).Guarded();
            await group.WaitAsync().Guarded();
            Assert.Equal(Threads * PerThread, executed);
        }
    }

    [Fact]
    public async Task RunStorm_RacingWaitAsync_NeverLosesOrDuplicatesWork()
    {
        const int Threads = 8;
        const int PerThread = 25;
        const int Iterations = 100;
        for (int iteration = 0; iteration < Iterations; iteration++)
        {
            var group = new TaskGroup();
            int spawned = 0;
            int executed = 0;
            var spawners = new Task[Threads];
            for (int t = 0; t < Threads; t++)
            {
                spawners[t] = Task.Run(() =>
                {
                    for (int i = 0; i < PerThread; i++)
                    {
                        try
                        {
                            group.Run(async ct =>
                            {
                                await Task.Yield();
                                Interlocked.Increment(ref executed);
                            });
                            Interlocked.Increment(ref spawned);
                        }
                        catch (InvalidOperationException)
                        {
                            // The group quiesced mid-storm; a rejected spawn is the
                            // documented outcome of racing Run against a completing wait.
                        }
                    }
                });
            }

            await group.WaitAsync().Guarded();
            await Task.WhenAll(spawners).Guarded();
            await group.DisposeAsync();
            Assert.Equal(spawned, executed);
            Assert.Empty(group.Exceptions);
        }
    }

    [Fact]
    public async Task LimitSaturationStorm_TryRunAndRunMixed_LimitIsNeverExceeded()
    {
        const int Limit = 5;
        const int Threads = 8;
        const int PerThread = 40;
        await using var group = new TaskGroup();
        group.SetLimit(Limit);
        int active = 0;
        int maxActive = 0;
        int accepted = 0;
        int blockingRuns = 0;
        var spawners = new Task[Threads];
        for (int t = 0; t < Threads; t++)
        {
            int seedIndex = t;
            spawners[t] = Task.Run(() =>
            {
                var random = new Random(1234 + seedIndex);
                for (int i = 0; i < PerThread; i++)
                {
                    async Task Work(CancellationToken ct)
                    {
                        int now = Interlocked.Increment(ref active);
                        InterlockedMax(ref maxActive, now);
                        await Task.Yield();
                        Interlocked.Decrement(ref active);
                    }

                    if (random.Next(2) == 0)
                    {
                        Interlocked.Increment(ref blockingRuns);
                        group.Run(Work);
                        Interlocked.Increment(ref accepted);
                    }
                    else if (group.TryRun(Work))
                    {
                        Interlocked.Increment(ref accepted);
                    }
                }
            });
        }

        await Task.WhenAll(spawners).Guarded();
        await group.WaitAsync().Guarded();
        Assert.InRange(maxActive, 1, Limit);
        Assert.InRange(accepted, blockingRuns, Threads * PerThread);
    }

    [Fact]
    public async Task DynamicSpawnStorm_DeepChainsFromInsideTasks_AllComplete()
    {
        const int Roots = 20;
        const int Depth = 50;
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

        for (int i = 0; i < Roots; i++)
        {
            SpawnChain(Depth - 1);
        }

        await group.WaitAsync().Guarded();
        Assert.Equal(Roots * Depth, completed);
    }

    [Fact]
    public async Task TenThousandTasks_CompleteWithoutStarvationOrLeaks()
    {
        await using var group = new TaskGroup();
        int completed = 0;
        for (int i = 0; i < 10_000; i++)
        {
            group.Run(async ct =>
            {
                await Task.Yield();
                Interlocked.Increment(ref completed);
            });
        }

        await group.WaitAsync().WaitAsync(TimeSpan.FromSeconds(60));
        Assert.Equal(10_000, completed);
    }

    [Fact]
    public async Task FaultStorm_ManyConcurrentFaults_ExactlyOneWinsAndAllAreRecorded()
    {
        const int Faults = 32;
        const int Iterations = 50;
        for (int iteration = 0; iteration < Iterations; iteration++)
        {
            var group = new TaskGroup();
            var exceptions = new InvalidOperationException[Faults];
            for (int i = 0; i < Faults; i++)
            {
                exceptions[i] = new InvalidOperationException($"fault {i}");
                int index = i;
                group.Run(ct => Task.FromException(exceptions[index]));
            }

            var thrown = await Assert.ThrowsAsync<InvalidOperationException>(() => group.WaitAsync().Guarded());
            Assert.Contains(thrown, exceptions);
            Assert.Same(thrown, group.Exceptions[0]);
            Assert.Equal(Faults, group.Exceptions.Count);
            await group.DisposeAsync();
        }
    }
}
