using System.Diagnostics;
using Microsoft.Extensions.Logging;

namespace BatchEngine;

internal sealed class ComponentSupervisor(string workerId, ILogger logger)
{
    internal async Task RunAsync(string component, Func<CancellationToken, Task> run, CancellationToken ct,
        CancellationToken stopRestarts = default)
    {
        using var restart = CancellationTokenSource.CreateLinkedTokenSource(ct, stopRestarts);
        var delay = 250;
        while (!restart.IsCancellationRequested)
        {
            var started = Stopwatch.GetTimestamp();
            try
            {
                await run(ct);
                if (!ct.IsCancellationRequested)
                    throw new InvalidOperationException("The component returned before shutdown");
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested) { return; }
            catch (Exception ex)
            {
                if (restart.IsCancellationRequested)
                {
                    logger.LogError(ex, "Component {Component} failed during shutdown on {WorkerId}", component, workerId);
                    return;
                }
                if (Stopwatch.GetElapsedTime(started) > TimeSpan.FromSeconds(30)) delay = 250;
                logger.LogError(ex, "Component {Component} exited unexpectedly on {WorkerId}. Restarting in {DelayMs} ms.",
                    component, workerId, delay);
                try { await Task.Delay(delay, restart.Token); }
                catch (OperationCanceledException) when (restart.IsCancellationRequested) { return; }
                delay = Math.Min(delay * 2, 5000);
            }
        }
    }
}
