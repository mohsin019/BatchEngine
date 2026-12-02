using System.Text;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;

namespace BatchEngine;

internal sealed record WorkerOptions(
    string Id, int Slots, int PoolSize, int PageSize, int LeaseSeconds,
    int SweepSeconds, int MinPollMs, int MaxPollMs, int GraceSeconds)
{
    internal static WorkerOptions Load()
    {
        var node = Environment.GetEnvironmentVariable("BATCH_NODE_NAME") ?? Environment.MachineName;
        Protocol.Key(node, "Node name", 90);
        var minPoll = Read("BATCH_MIN_POLL_MS", 200, 25, 10_000);
        var instance = Guid.NewGuid().ToString("N")[..12];
        return new(
            $"{node}/{Environment.ProcessId}/{instance}", Read("BATCH_SLOTS", 8, 1, 64),
            Read("BATCH_POOL_SIZE", 3, 1, 16), Read("BATCH_PAGE_SIZE", 200, 1, 1000),
            Read("BATCH_LEASE_SECONDS", 45, 6, 3600), Read("BATCH_SWEEP_SECONDS", 6, 1, 300),
            minPoll, Read("BATCH_MAX_POLL_MS", Math.Max(5000, minPoll), minPoll, 60_000),
            Read("BATCH_GRACE_SECONDS", 15, 0, 120));
    }

    private static int Read(string name, int fallback, int min, int max)
    {
        var value = Environment.GetEnvironmentVariable(name);
        if (value is null)
            return fallback;
        if (!int.TryParse(value, out var integer) || integer < min || integer > max)
            throw new ArgumentException($"{name} must be an integer between {min} and {max}");
        return integer;
    }
}

internal sealed class Worker(Store store, WorkerOptions options, ILogger logger, ComponentSupervisor supervisor)
{
    // Only dispatch assigns a slot, and only settlement frees it after SQL acknowledges its result.
    private sealed class Slot(int index)
    {
        internal int Index { get; } = index;
        internal readonly Channel<bool> Wake = Signal();
        internal volatile Assignment? Current;
        internal volatile bool Available;
        internal bool Warmed;
    }

    private sealed class Assignment(JobLease lease) : IDisposable
    {
        internal JobLease Lease { get; } = lease;
        internal readonly CancellationTokenSource Cancellation = new();
        internal readonly TaskCompletionSource<AttemptResult> Result = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal void Revoke()
        {
            lock (Cancellation)
            {
                if (!Result.Task.IsCompleted)
                    Cancellation.Cancel();
            }
        }

        public void Dispose()
        {
            lock (Cancellation) Cancellation.Dispose();
        }
    }

    private readonly Slot[] slots = Enumerable.Range(0, options.Slots).Select(i => new Slot(i)).ToArray();
    private readonly Channel<bool> dispatch = Signal();
    private readonly Channel<bool> settlement = Signal();
    private readonly Channel<bool> intake = Signal();
    private QueuedSubmission[]? queued;
    private PluginRegistry? plugins;

    private static Channel<bool> Signal() => Channel.CreateBounded<bool>(new BoundedChannelOptions(1)
    {
        SingleReader = true, FullMode = BoundedChannelFullMode.DropWrite
    });

    internal async Task RunAsync(CancellationToken stopping)
    {
        logger.LogInformation("Worker {WorkerId} started with {Slots} slots", options.Id, slots.Length);
        using var lifetime = new CancellationTokenSource();
        var executors = slots.Select(slot => supervisor.RunAsync($"runner slot {slot.Index}",
            ct => RunSlotAsync(slot, stopping, ct), lifetime.Token, stopping)).ToArray();
        var renew = supervisor.RunAsync("lease renewal", RenewAsync, lifetime.Token);
        var settle = supervisor.RunAsync("result settlement", SettleAsync, lifetime.Token);

        try
        {
            await Task.WhenAll(
                supervisor.RunAsync("dispatcher", DispatchAsync, stopping),
                supervisor.RunAsync("submission intake", IntakeAsync, stopping),
                supervisor.RunAsync("lease sweep", SweepAsync, stopping));
        }
        finally
        {
            var remaining = Outstanding();
            try
            {
                await Task.WhenAll(remaining.Select(a => a.Result.Task))
                    .WaitAsync(TimeSpan.FromSeconds(options.GraceSeconds));
            }
            catch (TimeoutException)
            {
                foreach (var item in remaining) item.Revoke();
            }

            await lifetime.CancelAsync();
            await Task.WhenAll(executors.Append(renew).Append(settle));
            foreach (var item in Outstanding())
                item.Result.TrySetResult(AttemptResult.Abandoned);
            try
            {
                while (await FlushAsync()) { }
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Final settlement failed on {WorkerId}. SQL lease recovery will reclaim outstanding work.", options.Id);
            }
            finally
            {
                foreach (var item in Outstanding()) item.Dispose();
            }
        }
    }

    private async Task DispatchAsync(CancellationToken ct)
    {
        var delay = options.MinPollMs;
        while (!ct.IsCancellationRequested)
        {
            var free = slots.Where(slot => slot.Available && slot.Current is null).ToArray();
            if (free.Length == 0 || Volatile.Read(ref plugins) is null)
            {
                await dispatch.Reader.ReadAsync(ct);
                continue;
            }

            // Allow an in-flight claim to return its lease tokens, including during shutdown.
            var (submissions, leases) = await store.PollAsync(free.Length, options.Id, options.LeaseSeconds,
                Volatile.Read(ref queued) is null);
            // A delayed heartbeat can allow this node to reclaim its own expired job in another slot.
            // Stop the old attempt before publishing the replacement. SQL fences settlement by lease token.
            if (leases.Length > 0)
            {
                var claimed = leases.Select(job => job.Id).ToHashSet();
                foreach (var previous in Outstanding())
                    if (claimed.Contains(previous.Lease.Id)) previous.Revoke();
            }
            for (var i = 0; i < leases.Length; i++)
            {
                var work = new Assignment(leases[i]);
                if (ct.IsCancellationRequested || !free[i].Available)
                    work.Result.SetResult(AttemptResult.Abandoned);
                free[i].Current = work;
                if (work.Result.Task.IsCompleted) settlement.Writer.TryWrite(true);
                free[i].Wake.Writer.TryWrite(true);
            }
            if (ct.IsCancellationRequested)
            {
                settlement.Writer.TryWrite(true);
                return;
            }
            if (submissions.Length > 0)
            {
                Volatile.Write(ref queued, submissions);
                intake.Writer.TryWrite(true);
            }
            if (leases.Length > 0 || submissions.Length > 0)
            {
                delay = options.MinPollMs;
                continue;
            }

            using var nextPoll = CancellationTokenSource.CreateLinkedTokenSource(ct);
            nextPoll.CancelAfter(delay + Random.Shared.Next(delay / 5 + 1));
            try { await dispatch.Reader.ReadAsync(nextPoll.Token); }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested) { }
            delay = Math.Min(delay * 2, options.MaxPollMs);
        }
    }

    private async Task IntakeAsync(CancellationToken ct)
    {
        if (plugins is null)
        {
            Volatile.Write(ref plugins, new PluginRegistry());
            dispatch.Writer.TryWrite(true);
        }
        while (!ct.IsCancellationRequested)
        {
            var batch = Volatile.Read(ref queued);
            if (batch is null)
            {
                await intake.Reader.ReadAsync(ct);
                continue;
            }
            var keys = batch.SelectMany(Workflow.ConfigurationKeys).Distinct(StringComparer.Ordinal).ToArray();
            var configs = await store.ReadConfigurationsAsync(keys, ct);
            await store.IngestAsync(batch.Select(item => Workflow.Prepare(item, configs, plugins)).ToArray(), ct);
            Volatile.Write(ref queued, null);
            dispatch.Writer.TryWrite(true);
        }
    }

    private async Task RenewAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            var batch = Outstanding();
            if (batch.Length > 0)
            {
                var owned = await store.RenewAsync(batch.Select(item => item.Lease), options.LeaseSeconds);
                foreach (var item in batch)
                    if (!owned.Contains(item.Lease.Id)) item.Revoke();
            }
            await Task.Delay(TimeSpan.FromSeconds(options.LeaseSeconds / 3.0), ct);
        }
    }

    private async Task SweepAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            await store.ReapAsync();
            await Task.Delay(options.SweepSeconds * 1000 + Random.Shared.Next(250), ct);
        }
    }

    private Assignment[] Outstanding() => slots.Select(slot => slot.Current).OfType<Assignment>().ToArray();

    private async Task RunSlotAsync(Slot slot, CancellationToken stopping, CancellationToken ct)
    {
        await using var runner = new Runner(store, options.Id, options.PageSize, slot.Index, () => slot.Wake.Writer.TryWrite(true), logger);
        try
        {
            if (slot.Warmed && !stopping.IsCancellationRequested) runner.Start();
            slot.Available = true;
            dispatch.Writer.TryWrite(true);
            while (!ct.IsCancellationRequested)
            {
                runner.CheckForExit();
                var item = slot.Current;
                if (item is null || item.Result.Task.IsCompleted)
                {
                    await slot.Wake.Reader.ReadAsync(ct);
                    continue;
                }

                slot.Warmed = true;
                try
                {
                    var result = stopping.IsCancellationRequested ? AttemptResult.Abandoned :
                        await runner.RunAsync(item.Lease, item.Cancellation.Token, stopping);
                    item.Result.TrySetResult(result);
                }
                catch (OperationCanceledException) when (item.Cancellation.IsCancellationRequested)
                {
                    item.Result.TrySetResult(AttemptResult.Abandoned);
                }
                catch (Exception ex)
                {
                    slot.Available = false;
                    item.Result.TrySetResult(AttemptResult.Failure(Protocol.Error(ex)));
                    throw new IOException($"Runner failed during {item.Lease.Kind} job {item.Lease.Id} in run {item.Lease.RunId}", ex);
                }
                finally { settlement.Writer.TryWrite(true); }
            }
        }
        finally { slot.Available = false; }
    }

    private async Task SettleAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            // Inspect retained completions on every restart, even if the wake signal was already consumed.
            if (await FlushAsync()) continue;
            await settlement.Reader.ReadAsync(ct);
            if (slots.Any(slot => slot.Current?.Result.Task.IsCompleted == false))
                await Task.Delay(25, ct);
        }
    }

    private async Task<bool> FlushAsync()
    {
        var completed = new List<(Slot Slot, Assignment Work)>();
        var results = new List<Settlement>();
        var budget = 8 * 1024 * 1024;
        foreach (var slot in slots)
        {
            var work = slot.Current;
            if (work is null || !work.Result.Task.IsCompletedSuccessfully) continue;
            var result = await work.Result.Task;
            var bytes = EstimateResultSize(result);
            if (results.Count > 0 && bytes > budget) break;
            budget -= bytes;
            results.Add(new(work.Lease, result));
            completed.Add((slot, work));
        }
        if (results.Count == 0) return false;
        await store.SettleAsync([.. results]);
        foreach (var (slot, work) in completed)
        {
            slot.Current = null;
            work.Dispose();
        }
        dispatch.Writer.TryWrite(true);
        return true;
    }

    private static int EstimateResultSize(AttemptResult result) =>
        256 + Encoding.UTF8.GetByteCount(result.OutputJson ?? "") +
        (result.Records?.Sum(record => 64 + Encoding.UTF8.GetByteCount(record.PayloadJson) +
            Encoding.UTF8.GetByteCount(record.Key)) ?? 0);
}
