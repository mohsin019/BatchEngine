using System.Diagnostics;
using System.Globalization;
using System.IO.Pipes;
using System.Text.Json;
using Microsoft.Extensions.Logging;

namespace BatchEngine;

internal sealed class Runner(Store store, string workerId, int pageSize, int slot, Action wake, ILogger logger) : IAsyncDisposable
{
    private Process? process;
    private AnonymousPipeServerStream? shutdownPipe;

    private void RequestStop() => Interlocked.Exchange(ref shutdownPipe, null)?.Dispose();

    internal async Task<AttemptResult> RunAsync(JobLease job, CancellationToken ct, CancellationToken stopping)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
        if (job.AttemptTimeout is { } limit)
            timeout.CancelAfter(limit);
        var deadline = timeout.Token;
        try
        {
            var child = Start();
            using var shutdown = stopping.Register(RequestStop);
            await SendAsync(child, new RunnerRequest(job, pageSize, workerId), deadline);
            while (true)
            {
                var line = await child.StandardOutput.ReadLineAsync(deadline)
                    ?? throw new EndOfStreamException("Business runner exited during an attempt");
                var message = JsonSerializer.Deserialize<RunnerMessage>(line, Protocol.Json)
                    ?? throw new InvalidDataException("Missing business runner message");
                if (message is { Type: "result", Result: { } outcome })
                {
                    deadline.ThrowIfCancellationRequested();
                    if (outcome.Status == "Failed")
                        logger.LogWarning("Business {Stage} failed for run {RunId}, job {JobId}, attempt {Attempt}: {Reason}",
                            job.Kind, job.RunId, job.Id, job.Attempts, outcome.ExceptionDetail ?? outcome.Error);
                    return outcome;
                }
                if (message is not { Type: "shared", Shared: { } request })
                    throw new InvalidDataException("Unexpected business runner message");

                SharedReply reply;
                try { reply = await store.ShareAsync(job, request, deadline); }
                catch (Exception ex) when (!deadline.IsCancellationRequested)
                {
                    logger.LogError(ex, "Shared-data operation failed for run {RunId}, job {JobId}", job.RunId, job.Id);
                    reply = new(Error: "The shared SQL Server store is temporarily unavailable");
                }
                await SendAsync(child, reply, deadline);
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            await StopAsync(force: true);
            throw;
        }
        catch (OperationCanceledException) when (deadline.IsCancellationRequested)
        {
            await StopAsync(force: true);
            logger.LogWarning("Business {Stage} timed out for run {RunId}, job {JobId}, attempt {Attempt}",
                job.Kind, job.RunId, job.Id, job.Attempts);
            return AttemptResult.TimedOut;
        }
        catch
        {
            await StopAsync(force: true);
            throw;
        }
    }

    internal void CheckForExit()
    {
        if (process is { HasExited: true } exited)
            throw new IOException($"Business runner {exited.Id} exited with code {exited.ExitCode}");
    }

    internal Process Start()
    {
        CheckForExit();
        if (process is not null)
            return process;

        var path = Environment.ProcessPath ?? throw new InvalidOperationException("Cannot locate the worker executable");
        var start = new ProcessStartInfo(path)
        {
            RedirectStandardInput = true,
            RedirectStandardOutput = true,
            UseShellExecute = false
        };
        if (Path.GetFileNameWithoutExtension(path).Equals("dotnet", StringComparison.OrdinalIgnoreCase))
            start.ArgumentList.Add(typeof(Runner).Assembly.Location);
        start.ArgumentList.Add("business-host");
        start.ArgumentList.Add(Environment.ProcessId.ToString(CultureInfo.InvariantCulture));

        shutdownPipe = new AnonymousPipeServerStream(PipeDirection.Out, HandleInheritability.Inheritable);
        start.ArgumentList.Add(shutdownPipe.GetClientHandleAsString());

        // The runner uses the worker's fenced shared-data interface.
        start.Environment.Remove("BATCH_SQL_CONNECTION");
        process = Process.Start(start) ?? throw new IOException("Could not start a business runner");
        process.Exited += (_, _) => wake();
        process.EnableRaisingEvents = true;
        shutdownPipe.DisposeLocalCopyOfClientHandle();
        logger.LogInformation("Started business runner {RunnerPid} in slot {Slot} on {WorkerId}", process.Id, slot, workerId);
        return process;
    }

    private static async Task SendAsync<T>(Process child, T value, CancellationToken ct)
    {
        var text = JsonSerializer.Serialize(value, Protocol.Json);
        await child.StandardInput.WriteLineAsync(text.AsMemory(), ct);
        await child.StandardInput.FlushAsync(ct);
    }

    private async ValueTask StopAsync(bool force)
    {
        RequestStop();
        var child = process;
        process = null;
        if (child is null)
            return;
        using (child)
        {
            try
            {
                if (!force && !child.HasExited)
                {
                    using var grace = new CancellationTokenSource(TimeSpan.FromSeconds(2));
                    try
                    {
                        child.StandardInput.Close();
                        await child.WaitForExitAsync(grace.Token);
                    }
                    catch (OperationCanceledException) when (grace.IsCancellationRequested) { }
                    catch (IOException ex)
                    {
                        logger.LogWarning(ex, "Could not close runner {RunnerPid} in slot {Slot} on {WorkerId}", child.Id, slot, workerId);
                    }
                }
                if (!child.HasExited)
                    child.Kill(entireProcessTree: true);
                await child.WaitForExitAsync();
            }
            catch (InvalidOperationException) when (child.HasExited) { }
        }
    }

    public ValueTask DisposeAsync() => StopAsync(force: false);
}
