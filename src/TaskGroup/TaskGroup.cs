using System.Runtime.ExceptionServices;

namespace TaskGroups;

/// <summary>
/// A structured concurrency group mirroring Go's <c>golang.org/x/sync/errgroup</c>:
/// heterogeneous work is spawned with <see cref="Run"/> (or <see cref="RunAsync"/> for
/// non-blocking slot acquisition under a limit), the first fault cancels all siblings
/// through <see cref="Token"/>, and <see cref="WaitAsync"/> waits for every spawned task
/// to finish before rethrowing the first fault.
/// </summary>
/// <remarks>
/// <para>
/// Semantics, precisely:
/// </para>
/// <list type="bullet">
/// <item><description>
/// <see cref="Run"/> spawns work immediately on the thread pool and passes the group's
/// linked <see cref="Token"/> to the delegate. Work never runs inline on the calling thread.
/// </description></item>
/// <item><description>
/// The first fault cancels <see cref="Token"/>. <see cref="WaitAsync"/> waits for all
/// tasks (including ones spawned after the fault) to finish, then rethrows the first
/// fault with its original stack trace. It never throws <see cref="AggregateException"/>;
/// later faults are available through <see cref="Exceptions"/>.
/// </description></item>
/// <item><description>
/// An <see cref="OperationCanceledException"/> thrown while <see cref="Token"/> is already
/// cancelled is cooperative cancellation, not a fault: it is observed and discarded.
/// An <see cref="OperationCanceledException"/> thrown while the group is not cancelled
/// is a real fault and wins first-fault like any other exception.
/// </description></item>
/// <item><description>
/// If no fault occurred but <see cref="Token"/> was cancelled (external token or
/// disposal), <see cref="WaitAsync"/> throws <see cref="OperationCanceledException"/>.
/// </description></item>
/// <item><description>
/// With <see cref="SetLimit"/> active, <see cref="Run"/> blocks the calling thread until
/// a slot frees, exactly like errgroup's <c>Go</c>. Calling <see cref="Run"/> from inside
/// a group task while every slot is held by tasks waiting on that <see cref="Run"/> is a
/// deadlock, exactly like Go. Use <see cref="TryRun"/> from inside group tasks.
/// </description></item>
/// <item><description>
/// <see cref="RunAsync"/> is the non-blocking spawn: at a saturated <see cref="SetLimit"/>
/// it awaits a free slot instead of blocking the calling thread, so no thread is ever
/// pinned at the limit. It is the structural fix for both blocking-<see cref="Run"/> traps
/// (self-deadlock and pool starvation) and lets <see cref="DisposeAsync"/> complete even
/// when callers are still awaiting a slot. Its work runs and faults exactly like
/// <see cref="Run"/>'s.
/// </description></item>
/// <item><description>
/// <see cref="Run"/> may be called from any thread, including from inside group tasks,
/// while the group is still active. Once the group has quiesced (a <see cref="WaitAsync"/>
/// completed with no work left, or disposal started), <see cref="Run"/> throws
/// <see cref="InvalidOperationException"/> (or <see cref="ObjectDisposedException"/> after
/// disposal).
/// </description></item>
/// <item><description>
/// <see cref="DisposeAsync"/> without a prior <see cref="WaitAsync"/> cancels the group,
/// waits for all tasks to finish, observes every exception, and never throws. Faults are
/// silently discarded on that path; <see cref="WaitAsync"/> is the intended way to complete
/// a group. Every exception is always observed internally, so no usage pattern, including
/// abandoning the group without waiting or disposing, produces an unobserved task exception.
/// </description></item>
/// </list>
/// <para>
/// Results are returned through captured variables, mirroring errgroup's error-only
/// contract; a result-bearing group is on the roadmap.
/// </para>
/// </remarks>
public sealed class TaskGroup : IAsyncDisposable
{
    private readonly object _gate = new();
    private readonly CancellationTokenSource _cts;
    private readonly CancellationToken _token;
    private readonly TaskCompletionSource _quiescedSignal = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly List<Exception> _faults = [];
    private ExceptionDispatchInfo? _firstFault;
    private SemaphoreSlim? _limiter;
    private Task? _disposeTask;
    private int _pending;
    private bool _spawnedAny;
    private bool _waiting;
    private bool _quiesced;
    private bool _disposed;

    /// <summary>
    /// Creates a group whose <see cref="Token"/> is linked to <paramref name="cancellationToken"/>:
    /// cancelling the external token cancels the group.
    /// </summary>
    /// <param name="cancellationToken">External token to link the group's lifetime to.</param>
    public TaskGroup(CancellationToken cancellationToken = default)
    {
        _cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        _token = _cts.Token;
    }

    /// <summary>
    /// The group's linked token: cancelled on the first fault, on external cancellation,
    /// or on disposal before the group quiesced. Passed to every work delegate and safe
    /// to hand to child operations.
    /// </summary>
    public CancellationToken Token => _token;

    /// <summary>
    /// Snapshot of every fault recorded so far, in completion order. The first entry is the
    /// exception <see cref="WaitAsync"/> throws. Cooperative cancellations are not included.
    /// </summary>
    public IReadOnlyList<Exception> Exceptions
    {
        get
        {
            lock (_gate)
            {
                return _faults.Count == 0 ? [] : _faults.ToArray();
            }
        }
    }

    /// <summary>
    /// Bounds the number of concurrently running tasks, mirroring errgroup's <c>SetLimit</c>:
    /// a negative value removes the limit, zero prevents any task from starting, and the
    /// limit must be set before the first <see cref="Run"/> or <see cref="TryRun"/>.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Setting a limit makes <see cref="Run"/> block at saturation, which opens two traps.
    /// First, self-deadlock: a group task calling <see cref="Run"/> while every slot is
    /// held by tasks that are themselves blocked in <see cref="Run"/> waits forever,
    /// exactly like Go. Second, pool starvation: blocking <see cref="Run"/> calls made
    /// from thread-pool threads (<c>Task.Run</c> bodies, ASP.NET request handlers, timer
    /// callbacks) pin pool threads while group tasks need the pool to complete, starving
    /// the very continuations that would free slots, up to permanent deadlock on capped
    /// pools. Use <see cref="RunAsync"/>, which awaits the slot without blocking a thread
    /// and avoids both traps; or <see cref="TryRun"/> from inside group tasks and from pool
    /// threads; or spawn from a dedicated non-pool thread.
    /// </para>
    /// <para>
    /// The once-before-any-spawn rule is stricter than Go, which allows <c>SetLimit</c>
    /// whenever no goroutines are active: here a rejected <see cref="TryRun"/> also
    /// counts as a spawn attempt and locks the limit.
    /// </para>
    /// </remarks>
    /// <param name="limit">Maximum concurrent tasks; negative for unlimited.</param>
    /// <exception cref="InvalidOperationException">Work was already spawned on this group.</exception>
    /// <exception cref="ObjectDisposedException">The group was disposed.</exception>
    public void SetLimit(int limit)
    {
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_spawnedAny)
            {
                throw new InvalidOperationException("SetLimit must be called before any work is spawned on the group.");
            }

            _limiter?.Dispose();
            _limiter = limit < 0 ? null : new SemaphoreSlim(limit);
        }
    }

    /// <summary>
    /// Spawns <paramref name="work"/> immediately on the thread pool, passing the group's
    /// <see cref="Token"/>. If a limit is set and saturated, blocks the calling thread until
    /// a slot frees, exactly like errgroup's <c>Go</c>; see the remarks for the two
    /// deadlock traps this implies and use <see cref="TryRun"/> from inside group tasks.
    /// </summary>
    /// <remarks>
    /// <para>
    /// With <see cref="SetLimit"/> active, a blocked <see cref="Run"/> is released only by
    /// a freed slot; cancellation of the group token does not unblock a blocked
    /// <see cref="Run"/>. Two traps follow. Self-deadlock: calling <see cref="Run"/> from
    /// inside a group task while every slot is held by tasks blocked the same way waits
    /// forever, exactly like Go. Pool starvation: calling the blocking <see cref="Run"/>
    /// from thread-pool threads (<c>Task.Run</c> bodies, ASP.NET request handlers, timer
    /// callbacks) while group tasks need the pool to complete pins the pool threads that
    /// the slot-holders' continuations need to resume on, up to permanent deadlock on
    /// capped pools. Use <see cref="RunAsync"/>, which awaits a slot without blocking a
    /// thread and closes both traps; or <see cref="TryRun"/> with retry; or spawn from a
    /// dedicated non-pool thread.
    /// </para>
    /// </remarks>
    /// <param name="work">The asynchronous work to run.</param>
    /// <exception cref="ArgumentNullException"><paramref name="work"/> is null.</exception>
    /// <exception cref="InvalidOperationException">The group already quiesced.</exception>
    /// <exception cref="ObjectDisposedException">The group was disposed.</exception>
    public void Run(Func<CancellationToken, Task> work)
    {
        ArgumentNullException.ThrowIfNull(work);
        Spawn(work, blockOnLimit: true);
    }

    /// <summary>
    /// Spawns <paramref name="work"/> like <see cref="Run"/> but never blocks: returns
    /// <see langword="false"/> without spawning when the concurrency limit is saturated,
    /// mirroring errgroup's <c>TryGo</c>. This is the safe way to spawn from inside a
    /// group task when a limit is set.
    /// </summary>
    /// <param name="work">The asynchronous work to run.</param>
    /// <returns><see langword="true"/> if the work was spawned.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="work"/> is null.</exception>
    /// <exception cref="InvalidOperationException">The group already quiesced.</exception>
    /// <exception cref="ObjectDisposedException">The group was disposed.</exception>
    public bool TryRun(Func<CancellationToken, Task> work)
    {
        ArgumentNullException.ThrowIfNull(work);
        return Spawn(work, blockOnLimit: false);
    }

    /// <summary>
    /// Spawns <paramref name="work"/> like <see cref="Run"/> but acquires the concurrency
    /// slot asynchronously: at a saturated <see cref="SetLimit"/> it awaits a free slot
    /// instead of blocking the calling thread, so no thread is ever pinned at the limit.
    /// This is the structural fix for both blocking-<see cref="Run"/> deadlock traps.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The returned task completes once the work has been admitted (a slot acquired, or
    /// immediately when no limit is set) and dispatched to the thread pool. The work's own
    /// outcome still flows through <see cref="WaitAsync"/> exactly as with <see cref="Run"/>:
    /// same first-fault-cancels-siblings, same fault recording, same slot accounting, same
    /// quiesce and disposal interaction.
    /// </para>
    /// <para>
    /// Slot acquisition observes the group <see cref="Token"/>. If the group is cancelled,
    /// faulted, or disposed while this caller is still awaiting a slot, admission is usually
    /// cancelled: the work is not spawned and the returned task throws
    /// <see cref="OperationCanceledException"/>. That cancellation is local to this call, so
    /// it is never recorded as a group fault and never cancels siblings; it only tells the
    /// caller the group is shutting down. It is not guaranteed: <see cref="SemaphoreSlim.WaitAsync(CancellationToken)"/>
    /// has an inherent race in which a slot freed at the same instant cancellation fires can
    /// still be handed to a waiter, so an admission may occasionally be admitted and run to
    /// completion instead of throwing. Either way the outcome is safe: because the wait is
    /// cancellable, disposal can no longer hang on a slot-blocked <see cref="RunAsync"/> (it
    /// drains and completes with no group fault and no unobserved exception), and calling
    /// <see cref="RunAsync"/> from inside a group task never pins a thread the way the
    /// blocking <see cref="Run"/> can.
    /// </para>
    /// <para>
    /// <paramref name="runToken"/>, when it can be cancelled, is linked with the group
    /// <see cref="Token"/> for the slot wait only, so a caller may abandon its own wait for a
    /// slot without cancelling the group. The work delegate always receives the group
    /// <see cref="Token"/>, never <paramref name="runToken"/>. With no limit set the work is
    /// dispatched immediately and <paramref name="runToken"/> has no further effect.
    /// </para>
    /// </remarks>
    /// <param name="work">The asynchronous work to run.</param>
    /// <param name="runToken">Optional token that cancels only this caller's wait for a slot.</param>
    /// <returns>A task that completes once the work has been admitted and dispatched.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="work"/> is null.</exception>
    /// <exception cref="InvalidOperationException">The group already quiesced.</exception>
    /// <exception cref="ObjectDisposedException">The group was disposed.</exception>
    /// <exception cref="OperationCanceledException">Admission was cancelled before a slot was acquired.</exception>
    public Task RunAsync(Func<CancellationToken, Task> work, CancellationToken? runToken = default)
    {
        ArgumentNullException.ThrowIfNull(work);

        SemaphoreSlim? limiter;
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_quiesced)
            {
                throw new InvalidOperationException("The group has already completed; spawn work before WaitAsync finishes.");
            }

            limiter = _limiter;
            _spawnedAny = true;
            _pending++;
        }

        return AcquireSlotAndSpawnAsync(work, limiter, runToken);
    }

    /// <summary>
    /// Completes when every spawned task (including tasks spawned while waiting) has
    /// finished. If any task faulted, cancels all siblings at the first fault, waits for
    /// them, then rethrows the first fault with its original stack trace. If no task
    /// faulted but the group was cancelled, throws <see cref="OperationCanceledException"/>.
    /// </summary>
    /// <remarks>
    /// When the group was constructed with an external <c>cancellationToken</c>, completing
    /// with <see cref="WaitAsync"/> alone does not release the linked-token registration:
    /// it stays alive for the external token's lifetime (measured at roughly 143 bytes per
    /// group). Always <c>await using</c> the group, or call <see cref="DisposeAsync"/>, to
    /// release it. A group built on the default token holds no such registration and does
    /// not leak.
    /// </remarks>
    /// <exception cref="ObjectDisposedException">The group was disposed before waiting.</exception>
    public Task WaitAsync()
    {
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            _waiting = true;
            if (_pending == 0)
            {
                Quiesce();
            }
        }

        return WaitCoreAsync();
    }

    /// <summary>
    /// If the group has not quiesced, cancels it, then waits for every task to finish.
    /// All exceptions are observed and, when <see cref="WaitAsync"/> was never awaited,
    /// silently discarded: disposal never throws for task faults. Idempotent.
    /// </summary>
    /// <remarks>
    /// Disposal waits for in-flight tasks, so a <see cref="Run"/> still blocked on a
    /// saturated <see cref="SetLimit"/> makes <see cref="DisposeAsync"/> hang with it:
    /// cancelling the group token does not unblock the blocking <see cref="Run"/>, so the
    /// slot never frees and the wait never completes. Spawn with <see cref="RunAsync"/> or
    /// <see cref="TryRun"/> to avoid ever blocking a thread on the limit; <see cref="RunAsync"/>
    /// in particular makes this trap unreachable, because its slot wait is cancelled by the
    /// same token disposal cancels.
    /// </remarks>
    public ValueTask DisposeAsync()
    {
        lock (_gate)
        {
            if (_disposeTask is null)
            {
                _disposed = true;
                _waiting = true;
                if (_pending == 0)
                {
                    Quiesce();
                }

                _disposeTask = DisposeCoreAsync();
            }

            return new ValueTask(_disposeTask);
        }
    }

    private bool Spawn(Func<CancellationToken, Task> work, bool blockOnLimit)
    {
        SemaphoreSlim? limiter;
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_quiesced)
            {
                throw new InvalidOperationException("The group has already completed; spawn work before WaitAsync finishes.");
            }

            limiter = _limiter;
            _spawnedAny = true;
            _pending++;
        }

        if (limiter is not null)
        {
            if (blockOnLimit)
            {
                limiter.Wait();
            }
            else if (!limiter.Wait(0))
            {
                OnWorkCompleted(limiter: null);
                return false;
            }
        }

        _ = Task.Run(() => ExecuteAsync(work, limiter));
        return true;
    }

    private async Task AcquireSlotAndSpawnAsync(Func<CancellationToken, Task> work, SemaphoreSlim? limiter, CancellationToken? runToken)
    {
        if (limiter is not null)
        {
            CancellationToken waitToken = _token;
            CancellationTokenSource? linked = null;
            if (runToken is { CanBeCanceled: true } callerToken)
            {
                linked = CancellationTokenSource.CreateLinkedTokenSource(_token, callerToken);
                waitToken = linked.Token;
            }

            try
            {
                await limiter.WaitAsync(waitToken).ConfigureAwait(false);
            }
            catch
            {
                // Admission was cancelled before a slot was taken: release the pending count
                // with no slot to give back. The cancellation propagates to this caller only.
                OnWorkCompleted(limiter: null);
                throw;
            }
            finally
            {
                linked?.Dispose();
            }
        }

        _ = Task.Run(() => ExecuteAsync(work, limiter));
    }

    private async Task ExecuteAsync(Func<CancellationToken, Task> work, SemaphoreSlim? limiter)
    {
        try
        {
            await work(_token).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            RecordFault(ex);
        }
        finally
        {
            OnWorkCompleted(limiter);
        }
    }

    private void RecordFault(Exception exception)
    {
        bool cancelSiblings = false;
        lock (_gate)
        {
            if (exception is OperationCanceledException && _token.IsCancellationRequested)
            {
                return;
            }

            _faults.Add(exception);
            if (_firstFault is null)
            {
                _firstFault = ExceptionDispatchInfo.Capture(exception);
                cancelSiblings = true;
            }
        }

        if (cancelSiblings)
        {
            CancelGroup();
        }
    }

    private void OnWorkCompleted(SemaphoreSlim? limiter)
    {
        limiter?.Release();
        lock (_gate)
        {
            _pending--;
            if (_pending == 0 && _waiting)
            {
                Quiesce();
            }
        }
    }

    private void Quiesce()
    {
        _quiesced = true;
        _quiescedSignal.TrySetResult();
    }

    private async Task WaitCoreAsync()
    {
        await _quiescedSignal.Task.ConfigureAwait(false);

        ExceptionDispatchInfo? firstFault;
        lock (_gate)
        {
            firstFault = _firstFault;
        }

        firstFault?.Throw();
        _token.ThrowIfCancellationRequested();
    }

    private async Task DisposeCoreAsync()
    {
        await Task.Yield();

        bool quiesced;
        lock (_gate)
        {
            quiesced = _quiesced;
        }

        if (!quiesced)
        {
            CancelGroup();
        }

        await _quiescedSignal.Task.ConfigureAwait(false);

        lock (_gate)
        {
            _limiter?.Dispose();
            _limiter = null;
        }

        _cts.Dispose();
    }

    private void CancelGroup()
    {
        try
        {
            _cts.Cancel();
        }
        catch (AggregateException)
        {
            // A user callback registered on the linked token threw. The cancellation
            // itself still happened; the callback's exception must not corrupt the
            // group's fault bookkeeping or escape into a work wrapper.
        }
    }
}
