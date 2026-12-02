using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace BatchEngine;

internal sealed class BatchWorkerService(Store store, WorkerOptions options, ILogger<BatchWorkerService> logger)
    : BackgroundService
{
    protected override Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var supervisor = new ComponentSupervisor(options.Id, logger);
        return supervisor.RunAsync("worker coordinator",
            ct => new Worker(store, options, logger, supervisor).RunAsync(ct), stoppingToken);
    }
}
