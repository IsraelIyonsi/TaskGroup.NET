using System.Runtime.CompilerServices;

[assembly: CollectionBehavior(DisableTestParallelization = true)]

namespace TaskGroups.Tests;

internal static class TestInfrastructure
{
    public static readonly TimeSpan TestTimeout = TimeSpan.FromSeconds(10);

    public static TaskCompletionSource Signal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    public static TaskCompletionSource<T> Signal<T>() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    public static Task Done(this TaskCompletionSource source) => source.Task.WaitAsync(TestTimeout);

    public static Task<T> Done<T>(this TaskCompletionSource<T> source) => source.Task.WaitAsync(TestTimeout);

    public static Task Guarded(this Task task) => task.WaitAsync(TestTimeout);

    public static Task<T> Guarded<T>(this Task<T> task) => task.WaitAsync(TestTimeout);

    public static void InterlockedMax(ref int location, int value)
    {
        while (true)
        {
            int current = Volatile.Read(ref location);
            if (value <= current || Interlocked.CompareExchange(ref location, value, current) == current)
            {
                return;
            }
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    public static Task AwaitCancellation(CancellationToken token) => Task.Delay(System.Threading.Timeout.Infinite, token);
}
