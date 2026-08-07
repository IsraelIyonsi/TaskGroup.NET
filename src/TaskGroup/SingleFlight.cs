using System.Collections.Concurrent;

namespace TaskGroups;

/// <summary>
/// Duplicate-call suppression mirroring Go's <c>golang.org/x/sync/singleflight</c>:
/// concurrent callers with the same key share one in-flight execution of the factory,
/// and the result (or exception) is fanned out to every waiter.
/// </summary>
/// <remarks>
/// <para>
/// This is not a cache. Nothing is retained after a flight completes: the next
/// <see cref="RunAsync"/> after completion starts a fresh execution. Exceptions are
/// never cached either; a failed flight fans its exception out to the callers that
/// shared it, and the next call retries. For result caching with stampede protection,
/// layer a cache (for example FusionCache) on top or in front of this primitive.
/// </para>
/// <para>
/// Cancellation is per caller. A caller's token cancels only that caller's wait; the
/// shared flight keeps running for the remaining waiters. The factory's token fires
/// only when every waiter has cancelled, implemented by reference counting the waiters.
/// Callers that pass a non-cancellable token count as permanent waiters.
/// </para>
/// <para>
/// Only an <see cref="OperationCanceledException"/> the factory throws while the flight
/// token is cancelled is treated as a cancellation. Any other factory
/// <see cref="OperationCanceledException"/> (for example one from an unrelated token, or
/// thrown before the last waiter has left) is a fault: it is fanned out to every current
/// waiter as the same instance, exactly like any other exception, and the next call retries.
/// </para>
/// <para>
/// <see cref="Forget"/> detaches the current flight, mirroring Go: waiters already on
/// the old flight still complete with its outcome, while the next <see cref="RunAsync"/>
/// starts fresh.
/// </para>
/// </remarks>
/// <typeparam name="TKey">The deduplication key type.</typeparam>
/// <typeparam name="TResult">The result type produced by the factory.</typeparam>
public sealed class SingleFlight<TKey, TResult> where TKey : notnull
{
    private readonly ConcurrentDictionary<TKey, Flight> _flights;

    /// <summary>Creates a SingleFlight using the default key comparer.</summary>
    public SingleFlight()
        : this(comparer: null)
    {
    }

    /// <summary>Creates a SingleFlight using <paramref name="comparer"/> to compare keys.</summary>
    /// <param name="comparer">Key comparer, or null for the default.</param>
    public SingleFlight(IEqualityComparer<TKey>? comparer)
    {
        _flights = new ConcurrentDictionary<TKey, Flight>(comparer);
    }

    /// <summary>
    /// Joins the in-flight execution for <paramref name="key"/>, or starts one by invoking
    /// <paramref name="factory"/> with the flight's shared token. All concurrent callers
    /// with the same key receive the same result, or the same exception instance if the
    /// factory fails. <paramref name="cancellationToken"/> cancels only this caller's wait;
    /// the flight itself is cancelled only when its last waiter cancels.
    /// </summary>
    /// <remarks>
    /// A caller that passes <see cref="CancellationToken.None"/> (or any token that cannot
    /// be cancelled) counts as a permanent waiter: the waiter count can then never reach
    /// zero before completion, so the flight's token will never fire on that flight.
    /// </remarks>
    /// <param name="key">The deduplication key.</param>
    /// <param name="factory">Produces the shared result; receives the flight's token.</param>
    /// <param name="cancellationToken">This caller's token.</param>
    /// <returns>The shared result of the flight.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="key"/> or <paramref name="factory"/> is null.</exception>
    /// <exception cref="OperationCanceledException"><paramref name="cancellationToken"/> was cancelled.</exception>
    public Task<TResult> RunAsync(TKey key, Func<CancellationToken, Task<TResult>> factory, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(key);
        ArgumentNullException.ThrowIfNull(factory);
        if (cancellationToken.IsCancellationRequested)
        {
            return Task.FromCanceled<TResult>(cancellationToken);
        }

        while (true)
        {
            Flight flight = _flights.GetOrAdd(key, static _ => new Flight());
            if (!flight.TryAddWaiter())
            {
                Thread.Yield();
                continue;
            }

            if (flight.TryMarkStarted())
            {
                _ = ExecuteAsync(key, flight, factory);
            }

            Task<TResult> shared = flight.Result.Task;
            if (shared.IsCompleted || !cancellationToken.CanBeCanceled)
            {
                return shared;
            }

            return WaitCancellableAsync(key, flight, cancellationToken);
        }
    }

    /// <summary>
    /// Detaches the current flight for <paramref name="key"/>, mirroring Go's <c>Forget</c>:
    /// the next <see cref="RunAsync"/> starts a fresh execution, while waiters already on
    /// the detached flight still complete with its outcome.
    /// </summary>
    /// <param name="key">The key to forget.</param>
    public void Forget(TKey key)
    {
        ArgumentNullException.ThrowIfNull(key);
        _flights.TryRemove(key, out _);
    }

    private async Task<TResult> WaitCancellableAsync(TKey key, Flight flight, CancellationToken cancellationToken)
    {
        try
        {
            return await flight.Result.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            if (flight.TryRemoveLastWaiter())
            {
                _flights.TryRemove(new KeyValuePair<TKey, Flight>(key, flight));
                flight.CancelFlight();
            }

            throw;
        }
    }

    private async Task ExecuteAsync(TKey key, Flight flight, Func<CancellationToken, Task<TResult>> factory)
    {
        TResult result = default!;
        Exception? fault = null;
        bool cancelled = false;
        try
        {
            result = await factory(flight.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (flight.IsCancellationRequested)
        {
            cancelled = true;
        }
        catch (Exception ex)
        {
            fault = ex;
        }

        flight.Seal();
        _flights.TryRemove(new KeyValuePair<TKey, Flight>(key, flight));

        if (cancelled)
        {
            flight.Result.TrySetCanceled(flight.Token);
        }
        else if (fault is not null)
        {
            flight.Result.TrySetException(fault);
            Observe(flight.Result.Task);
        }
        else
        {
            flight.Result.TrySetResult(result);
        }
    }

    private static void Observe(Task task)
    {
        // Every waiter may have cancelled away before the factory failed; touching the
        // exception marks it observed so an abandoned flight can never raise
        // TaskScheduler.UnobservedTaskException.
        _ = task.Exception;
    }

    private sealed class Flight
    {
        private const int SealedState = -1;

        private readonly CancellationTokenSource _cts = new();
        private int _waiters;
        private int _started;

        public TaskCompletionSource<TResult> Result { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public CancellationToken Token => _cts.Token;

        public bool IsCancellationRequested => _cts.IsCancellationRequested;

        public bool TryMarkStarted() => Interlocked.Exchange(ref _started, 1) == 0;

        public bool TryAddWaiter()
        {
            while (true)
            {
                int current = Volatile.Read(ref _waiters);
                if (current == SealedState)
                {
                    return false;
                }

                if (Interlocked.CompareExchange(ref _waiters, current + 1, current) == current)
                {
                    return true;
                }
            }
        }

        public bool TryRemoveLastWaiter()
        {
            while (true)
            {
                int current = Volatile.Read(ref _waiters);
                if (current == SealedState)
                {
                    return false;
                }

                int next = current == 1 ? SealedState : current - 1;
                if (Interlocked.CompareExchange(ref _waiters, next, current) == current)
                {
                    return next == SealedState;
                }
            }
        }

        public void Seal() => Interlocked.Exchange(ref _waiters, SealedState);

        public void CancelFlight()
        {
            try
            {
                _cts.Cancel();
            }
            catch (AggregateException)
            {
                // A factory-side registration on the flight token threw; the cancellation
                // still happened and the last waiter's own cancellation must propagate clean.
            }
        }
    }
}
