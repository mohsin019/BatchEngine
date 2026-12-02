using System.Data;
using System.Diagnostics;
using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Net.Sockets;
using System.Text.Json;
using FixturePlugin;
using Microsoft.Data.SqlClient;

var dsn = Environment.GetEnvironmentVariable("BATCH_TEST_SQL_CONNECTION")
    ?? throw new InvalidOperationException("Set BATCH_TEST_SQL_CONNECTION to a disposable SQL Server test database.");
var engine = args.Length == 1 ? Path.GetFullPath(args[0]) : Path.GetFullPath(
    Path.Combine(AppContext.BaseDirectory, "../../../../../src/BatchEngine/bin/Debug/net10.0/BatchEngine.dll"));
var dotnet = Environment.GetEnvironmentVariable("BATCH_TEST_DOTNET") ?? "dotnet";

await RunCliAsync("init-db");
var workers = new List<Process>();
try
{
    await GroupApiAsync();
    await SchedulingPoliciesAsync();
    await GroupFailureAsync();
    await FetchRecoveryAsync();
    await ConfiguredVolumesAsync();
    await HierarchyAsync();
    await FailuresAsync();

    await StopWorkersAsync();
    await SupervisorAsync();
    await ComponentRecoveryAsync();
    await ServiceShutdownAsync("service-stop");
    await ServiceShutdownAsync("crash");
    await CrashRecoveryAsync();
    Console.WriteLine("SQL Server integration checks passed.");
}
finally
{
    await StopWorkersAsync();
}

async Task HierarchyAsync()
{
    var tree = Group("root", "serial",
        Step("parent", count: 8, maxParallel: 2, mode: "mixed", childrenMode: "parallel",
            children: [Step("left", 2, requires: ["parent"]), Step("right", 2, requires: ["parent"])]),
        Group("nested", "serial", Step("tail", 1, requires: ["left", "right"])));

    var run = await SubmitAsync(tree);
    await ExpectStatusAsync(run, "Invalid");
    var progress = await ReadStatusAsync(run);
    Equal(13L, progress.GetProperty("Progress").GetProperty("ProcessedTasks").GetInt64(), "processed includes invalid results once");
    Equal(1L, progress.GetProperty("Progress").GetProperty("InvalidTasks").GetInt64(), "invalid count is separate from errors");
    Equal(0L, progress.GetProperty("Progress").GetProperty("FailedTasks").GetInt64(), "a successful retry is not a failed record");
    Equal(2, await QueryAsync<int>("SELECT COUNT(DISTINCT WorkerId) FROM batch.TaskStatus WHERE RunId=@Run AND ProcessKey='parent'", run),
        "both worker processes executed the same process");
    Equal(1, await QueryAsync<int>("SELECT Attempts FROM batch.TaskStatus WHERE RunId=@Run AND ProcessKey='parent' AND RecordKey='0' AND Status='Invalid'", run),
        "business rejection completed in one attempt");
    Equal(2, await QueryAsync<int>("SELECT Attempts FROM batch.TaskStatus WHERE RunId=@Run AND ProcessKey='parent' AND RecordKey='1' AND Status='Success'", run),
        "transient failure retried");
    Equal(9, await QueryAsync<int>("SELECT COUNT(*) FROM batch.SharedData WHERE RunId=@Run AND [Key] LIKE 'task-end.%'", run),
        "after-task hooks observed every non-crashed attempt");
    Equal(0, await QueryAsync<int>("""
        SELECT COUNT(*) FROM batch.Job task JOIN batch.Job fetchStage ON task.NodeId=fetchStage.NodeId
        JOIN batch.Node n ON n.Id=task.NodeId
        WHERE n.RunId=@Run AND task.Kind='Task' AND fetchStage.Kind='Fetch' AND task.StartedAt < fetchStage.FinishedAt
        """, run), "dispatch waited for all fetch pages");
    Equal(0, await QueryAsync<int>("""
        SELECT COUNT(*) FROM batch.TaskStatus a JOIN batch.TaskStatus b
            ON a.RunId=b.RunId AND a.ProcessKey=b.ProcessKey AND a.Id<b.Id
        WHERE a.RunId=@Run AND a.ProcessKey IN ('left', 'right')
            AND a.StartedAt < b.FinishedAt AND b.StartedAt < a.FinishedAt
        """, run), "single-task limits hold across the two nodes");
    Console.WriteLine("Passed hierarchy, parallel claims, invalid result, retry, hooks and cross-node state.");
}

async Task FailuresAsync()
{
    var run = await SubmitAsync(Group("root", "serial",
        Step("work", 4, mode: "resume-task", children: [Step("child", 1)]), Step("next", 1)));
    await ExpectStatusAsync(run, "Stopped");
    var progress = (await ReadStatusAsync(run)).GetProperty("Progress");
    Equal(2L, progress.GetProperty("ProcessedTasks").GetInt64(), "success and invalid were retained");
    Equal(1L, progress.GetProperty("FailedTasks").GetInt64(), "unrecoverable task failed immediately");
    Equal(1L, progress.GetProperty("PendingTasks").GetInt64(), "unstarted work stays pending");
    Equal(2, await QueryAsync<int>("SELECT COUNT(*) FROM batch.Node WHERE RunId=@Run AND Status='Pending' AND StartedAt IS NULL", run),
        "dependent child and next sibling have not started");
    var failedId = await QueryAsync<long>("SELECT Id FROM batch.TaskStatus WHERE RunId=@Run AND Status='Failed'", run);
    await ResumeAsync(run);
    await ExpectStatusAsync(run, "Invalid");
    Equal(2, await QueryAsync<int>("SELECT Attempts FROM batch.Job WHERE Id=@Run AND Status='Success'", failedId),
        "the original failed job was retried on explicit resume");
    Equal(2, await QueryAsync<int>("SELECT COUNT(*) FROM batch.TaskStatus WHERE RunId=@Run AND ProcessKey='work' AND RecordKey IN ('0','1') AND Attempts=1", run),
        "previous success and invalid jobs were untouched");
    Equal(2, await QueryAsync<int>("SELECT COUNT(*) FROM batch.Node WHERE RunId=@Run AND NodeKey IN ('next','child') AND Status='Success'", run),
        "hierarchy continued after recovery");

    var fetch = await SubmitAsync(Group("root", "serial", Step("fetch", 4, mode: "stop-fetch")));
    await ExpectStatusAsync(fetch, "Stopped");
    Equal(2, await QueryAsync<int>("SELECT COUNT(*) FROM batch.TaskStatus WHERE RunId=@Run AND Status='Staged' AND Attempts=0", fetch),
        "first fetch page survived and was never dispatched prematurely");
    await ResumeAsync(fetch);
    await ExpectStatusAsync(fetch, "Success");
    Equal(4, await QueryAsync<int>("SELECT COUNT(*) FROM batch.TaskStatus WHERE RunId=@Run AND Attempts=1", fetch),
        "overlapping fetch pages on resume produced four distinct tasks");
    Equal(4L, await QueryAsync<long>("SELECT ProcessedRecords FROM batch.RunProgress WHERE RunId=@Run", fetch),
        "overlapping rows did not inflate the counters");

    foreach (var (mode, phase) in new[] { ("stop-start", "Start"), ("stop-finish", "Finish") })
    {
        var hook = await SubmitAsync(Group("root", "serial", Step("hook", 1, mode: mode), Step("next", 1)));
        await ExpectStatusAsync(hook, "Stopped");
        Equal(phase, await QueryAsync<string>("SELECT Phase FROM batch.Node WHERE RunId=@Run AND NodeKey='hook'", hook),
            "the failed lifecycle stage was retained");
        await ResumeAsync(hook);
        await ExpectStatusAsync(hook, "Success");
        Equal(1, await QueryAsync<int>("SELECT Attempts FROM batch.TaskStatus WHERE RunId=@Run AND ProcessKey='hook'", hook),
            "start or finish recovery ran the original task once");
    }

    var exhausted = await SubmitAsync(Group("root", "serial", Step("retry", 1, mode: "exhaust-then-retry")));
    await ExpectStatusAsync(exhausted, "Stopped");
    await ResumeAsync(exhausted);
    await ExpectStatusAsync(exhausted, "Success");
    Equal(4, await QueryAsync<int>("SELECT Attempts FROM batch.TaskStatus WHERE RunId=@Run", exhausted),
        "resume grants a fresh retry allowance while preserving the lifetime attempt number");

    var cycle = await SubmitAsync(Group("root", "serial", Step("cycle", 5, mode: "cursor-cycle")));
    await ExpectStatusAsync(cycle, "Stopped");
    Equal(2, await QueryAsync<int>("SELECT COUNT(*) FROM batch.TaskStatus WHERE RunId=@Run AND Status='Staged'", cycle),
        "a repeated cursor stopped the run without releasing its first page");

    var malformed = await SubmitAsync(Group("bad", "serial", new { key = "x", type = "process", handler = "missing" }));
    await ExpectStatusAsync(malformed, "Failed");
    Equal(0, await QueryAsync<int>("SELECT COUNT(*) FROM batch.Node WHERE RunId=@Run", malformed),
        "malformed submission failed before scheduling");
    Console.WriteLine("Passed group stop, task resume, partial volume resume, cursor-cycle detection and validation.");
}

async Task ConfiguredVolumesAsync()
{
    var fixtureId = Guid.NewGuid();
    await QueryAsync<int>("""
        IF OBJECT_ID('dbo.BatchEngineIntegrationVolumeRow', 'U') IS NULL
            CREATE TABLE dbo.BatchEngineIntegrationVolumeRow (
                FixtureId uniqueidentifier NOT NULL, Id int NOT NULL, Amount int NOT NULL,
                PRIMARY KEY (FixtureId, Id)
            );
        INSERT dbo.BatchEngineIntegrationVolumeRow VALUES (@Run, 1, 10), (@Run, 2, 20),
            (@Run, 3, -5), (@Run, 4, 40), (@Run, 5, 99), (@Run, 6, 60);
        SELECT 1;
        """, fixtureId);

    var configuration = $"volumes-{fixtureId:N}";
    var settings = JsonSerializer.Serialize(new { fixtureId, rowsPerVolume = 2 });
    Equal(1L, await SaveConfigurationAsync(configuration, 0, 2, settings), "initial process configuration");
    var tree = Group("root", "serial", new { key = "volumes", type = "process", configuration });
    var first = await SubmitAsync(tree);
    await WaitAsync(async () => await QueryAsync<int>("""
        SELECT COUNT(*) FROM batch.RunProgress
        WHERE RunId=@Run AND RunningTasks=2 AND PendingTasks=1 AND RunningRecords=4 AND PendingRecords=2
        """, first) == 1);
    Equal(2, await QueryAsync<int>("""
        SELECT COUNT(DISTINCT WorkerId) FROM batch.TaskStatus WHERE RunId=@Run AND Status='Running'
        """, first), "different workers lease the result-set volumes");

    Equal(2L, await SaveConfigurationAsync(configuration, 1, 1, settings), "edited process configuration");
    try
    {
        await SaveConfigurationAsync(configuration, 1, 2, settings);
        throw new InvalidOperationException("A stale edit overwrote the process configuration.");
    }
    catch (SqlException ex) when (ex.Number == 51013) { }
    Equal(2, await QueryAsync<int>("SELECT MaxParallelTasks FROM batch.Node WHERE RunId=@Run AND NodeKey='volumes'", first),
        "running process retained its accepted concurrency");
    await ReleaseAndCheckAsync(first);

    var next = await SubmitAsync(tree);
    await WaitAsync(async () => await QueryAsync<int>("""
        SELECT COUNT(*) FROM batch.RunProgress
        WHERE RunId=@Run AND RunningTasks=1 AND PendingTasks=2 AND RunningRecords=2 AND PendingRecords=4
        """, next) == 1);
    Equal(1, await QueryAsync<int>("SELECT MaxParallelTasks FROM batch.Node WHERE RunId=@Run AND NodeKey='volumes'", next),
        "new process picked up the revised concurrency");
    await ReleaseAndCheckAsync(next);

    Console.WriteLine("Passed editable process configuration, parallel SQL result sets and row progress.");

    async Task ReleaseAndCheckAsync(Guid run)
    {
        await QueryAsync<int>("""
            INSERT batch.SharedData (RunId, [Key], ValueJson, Version) VALUES (@Run, N'volumes.release', N'true', 1);
            SELECT 1;
            """, run);
        await ExpectStatusAsync(run, "Stopped");
        var stopped = (await ReadStatusAsync(run)).GetProperty("Progress");
        Equal(2L, stopped.GetProperty("FailedRecords").GetInt64(), "failed volume carries its row count");
        await ResumeAsync(run);
        await ExpectStatusAsync(run, "Invalid");
        var progress = (await ReadStatusAsync(run)).GetProperty("Progress");
        Equal(3L, progress.GetProperty("TotalTasks").GetInt64(), "one task per result set");
        Equal(6L, progress.GetProperty("ProcessedRecords").GetInt64(), "all result rows were processed");
        Equal(2L, progress.GetProperty("InvalidRecords").GetInt64(), "invalid volume carries its row count");
        Equal(0L, progress.GetProperty("PendingRecords").GetInt64(), "a terminal run has no pending rows");
        await QueryAsync<int>("""
            IF EXISTS (SELECT 1 FROM batch.TaskStatus WHERE RunId=@Run AND RecordKey='1'
                AND Status='Success' AND OutputJson=N'[1,2]' AND [RowCount]=2 AND Attempts>=2)
                SELECT 1;
            ELSE THROW 51014, 'Expected the first result set to reach its task intact', 1;
            """, run);
    }
}

async Task<long> SaveConfigurationAsync(string key, long expectedRevision, int parallelTasks, string options,
    string handler = "integration.volumes.v1", string childrenMode = "serial", Action<SqlParameterCollection>? configure = null)
{
    await using var connection = new SqlConnection(dsn);
    await connection.OpenAsync();
    await using var command = new SqlCommand("batch.SaveProcessConfiguration", connection)
        { CommandType = CommandType.StoredProcedure };
    command.Parameters.Add("@ConfigurationKey", SqlDbType.NVarChar, 64).Value = key;
    command.Parameters.Add("@Handler", SqlDbType.NVarChar, 128).Value = handler;
    command.Parameters.Add("@ChildrenMode", SqlDbType.VarChar, 8).Value = childrenMode;
    command.Parameters.Add("@ExpectedRevision", SqlDbType.BigInt).Value = expectedRevision;
    command.Parameters.Add("@MaxParallelTasks", SqlDbType.Int).Value = parallelTasks;
    command.Parameters.Add("@OptionsJson", SqlDbType.NVarChar, -1).Value = options;
    configure?.Invoke(command.Parameters);
    return (long)(await command.ExecuteScalarAsync())!;
}

async Task GroupApiAsync()
{
    var group = $"group-{Guid.NewGuid():N}";
    var heldConfig = group + "-held";
    var nextConfig = group + "-next";
    await SaveConfigurationAsync(heldConfig, 0, 2,
        JsonSerializer.Serialize(new { count = 2, mode = "hold" }), "integration.fixture.v1");
    await SaveConfigurationAsync(nextConfig, 0, 1,
        JsonSerializer.Serialize(new { count = 1, mode = "normal" }), "integration.fixture.v1", "parallel");

    using var listener = new TcpListener(IPAddress.Loopback, 0);
    listener.Start();
    var port = ((IPEndPoint)listener.LocalEndpoint).Port;
    listener.Stop();
    var uri = $"http://127.0.0.1:{port}";
    var apiKey = Guid.NewGuid().ToString("N");
    var apiAssembly = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory,
        "../../../../../src/BatchEngine.Api/bin/Debug/net10.0/BatchEngine.Api.dll"));
    var start = new ProcessStartInfo(dotnet) { UseShellExecute = false };
    start.ArgumentList.Add(apiAssembly);
    start.Environment["ASPNETCORE_URLS"] = uri;
    start.Environment["BATCH_SQL_CONNECTION"] = dsn;
    start.Environment["BATCH_API_KEY"] = apiKey;
    start.Environment["Logging__LogLevel__Default"] = "Warning";

    using var api = Process.Start(start)!;
    using var client = new HttpClient { BaseAddress = new Uri(uri), Timeout = TimeSpan.FromSeconds(5) };
    try
    {
        await WaitAsync(async () =>
        {
            if (api.HasExited)
                throw new InvalidOperationException("The group API exited during startup.");
            try
            {
                using var response = await client.GetAsync("/api/groups");
                Equal(HttpStatusCode.Unauthorized, response.StatusCode, "API requires its service key");
                return true;
            }
            catch (HttpRequestException) { return false; }
        });
        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", apiKey);

        var nestedMember = new
        {
            key = "nested", type = "group", lifecycle = GroupLifecycle(), children = new[] { Configured("first", heldConfig) }
        };
        var second = Configured("second", nextConfig, Configured("third", nextConfig), Configured("fourth", nextConfig));

        var list = await client.GetFromJsonAsync<JsonElement>($"/api/process-configurations?afterKey={group}");
        Equal(true, list.EnumerateArray().Any(x => x.GetProperty("key").GetString() == heldConfig),
            "the frontend can find process configurations");

        using var invalid = await SaveAsync(0, Configured("a", "missing-configuration"));
        Equal(HttpStatusCode.BadRequest, invalid.StatusCode, "a saved group rejects unknown configurations");

        using var created = await SaveAsync(0, second, nestedMember);
        Equal(HttpStatusCode.Created, created.StatusCode, "the frontend can save a group");

        var groups = await client.GetFromJsonAsync<JsonElement>($"/api/groups?afterKey={group[..^1]}");
        Equal(true, groups.EnumerateArray().Any(x => x.GetProperty("key").GetString() == group),
            "the frontend can list saved groups");

        using var reordered = await SaveAsync(1, nestedMember, second);
        Equal(HttpStatusCode.OK, reordered.StatusCode, "the frontend can reorder the hierarchy");
        var saved = await client.GetFromJsonAsync<JsonElement>($"/api/groups/{group}");
        Equal(2L, saved.GetProperty("revision").GetInt64(), "group revision");
        Equal("integration.group.v1", saved.GetProperty("lifecycle").GetProperty("handler").GetString(),
            "group lifecycle settings round-trip through the API");
        Equal("nested", saved.GetProperty("children")[0].GetProperty("key").GetString(), "group detail includes the new order");

        using var staleEdit = await SaveAsync(1, second);
        Equal(HttpStatusCode.Conflict, staleEdit.StatusCode, "stale group edit");

        var submission = new { revision = 2, submissionKey = group, input = new { } };
        using var submitted = await client.PostAsJsonAsync($"/api/groups/{group}/runs", submission);
        Equal(HttpStatusCode.Accepted, submitted.StatusCode, "group is submitted through HTTP");
        var run = (await submitted.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("runId").GetGuid();
        Equal($"/api/runs/{run}", submitted.Headers.Location?.OriginalString, "submission returns a status URL");

        var queued = await client.GetFromJsonAsync<JsonElement>($"/api/runs/{run}");
        Equal("Queued", queued.GetProperty("Status").GetString(), "submission is durable before the workers start");
        Equal(0, queued.GetProperty("Nodes").GetArrayLength(), "the queued run has no execution nodes yet");

        using var replaced = await SaveAsync(2, second);
        Equal(HttpStatusCode.OK, replaced.StatusCode, "an edit can remove a subgroup");
        using var replay = await client.PostAsJsonAsync($"/api/groups/{group}/runs", submission);
        Equal(HttpStatusCode.Accepted, replay.StatusCode, "replay of the previously submitted revision");
        Equal(run, (await replay.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("runId").GetGuid(),
            "the same submission key returns the original run");
        using var staleRun = await client.PostAsJsonAsync($"/api/groups/{group}/runs",
            new { revision = 2, submissionKey = group + "-other" });
        Equal(HttpStatusCode.Conflict, staleRun.StatusCode, "new submissions require the current group revision");

        workers.Add(Worker("integration-host", "BatchEngine-A"));
        workers.Add(Worker("integration-host", "BatchEngine-B"));
        await WaitAsync(async () => await QueryAsync<int>("""
            SELECT COUNT(*) FROM batch.ProcessProgress WHERE RunId=@Run AND ProcessKey='first' AND RunningTasks=2
            """, run) == 1);
        Equal(2, await QueryAsync<int>("""
            SELECT COUNT(DISTINCT WorkerId) FROM batch.TaskStatus WHERE RunId=@Run AND Status='Running'
                AND ProcessKey='first' AND WorkerId LIKE 'integration-host/%'
            """, run), "two instances with one host label own distinct simultaneous task leases");
        var status = await client.GetFromJsonAsync<JsonElement>($"/api/runs/{run}");
        Equal(group, status.GetProperty("GroupKey").GetString(), "run references the submitted group");
        Equal(2L, status.GetProperty("GroupRevision").GetInt64(), "run keeps the submitted revision");
        Equal("Pending", status.GetProperty("Nodes").EnumerateArray()
            .Single(x => x.GetProperty("NodeKey").GetString() == "second").GetProperty("Status").GetString(),
            "next process waits while tasks in the first process run in parallel");

        await QueryAsync<int>("""
            INSERT batch.SharedData (RunId, [Key], ValueJson, Version) VALUES (@Run, N'integration.release', N'true', 1);
            SELECT 1;
            """, run);
        await ExpectStatusAsync(run, "Success");
        Equal(3, await QueryAsync<int>("""
            SELECT COUNT(*) FROM batch.Node a JOIN batch.Node b ON a.RunId=b.RunId
            WHERE a.RunId=@Run AND a.FinishedAt <= b.StartedAt
                AND ((a.NodeKey='first' AND b.NodeKey='second')
                  OR (a.NodeKey='third' AND b.NodeKey='fourth')
                  OR (a.NodeKey='nested' AND b.NodeKey='second'))
            """, run), "the saved hierarchy and process children execute in order");
        Equal(2, await QueryAsync<int>("""
            SELECT j.Attempts FROM batch.Job j JOIN batch.Node n ON n.Id=j.NodeId
            WHERE n.RunId=@Run AND n.ParentId IS NULL AND j.Kind='Finish' AND j.Status='Success'
            """, run), "root finish hook retried independently");
        Equal(4, await QueryAsync<int>("""
            SELECT COUNT(*) FROM batch.SharedData WHERE RunId=@Run
                AND ([Key] LIKE 'group.start.%' OR [Key] LIKE 'group.finish.%')
            """, run), "root and nested start and finish hooks ran");
        Equal(2, await QueryAsync<int>("""
            SELECT COUNT(*) FROM batch.Node n
            JOIN batch.Job start ON start.NodeId=n.Id AND start.Kind='Start'
            JOIN batch.Job finish ON finish.NodeId=n.Id AND finish.Kind='Finish'
            WHERE n.RunId=@Run AND n.Kind='Group'
                AND NOT EXISTS (
                    SELECT 1 FROM batch.Node child WHERE child.ParentId=n.Id
                        AND (child.StartedAt < start.FinishedAt OR child.FinishedAt > finish.StartedAt)
                )
            """, run), "group hooks surround the children of both groups");
        var partial = new { revision = 3, submissionKey = group + "-partial", processKeys = new[] { "fourth", "third" } };
        using var partialReply = await client.PostAsJsonAsync($"/api/groups/{group}/runs", partial);
        if (partialReply.StatusCode != HttpStatusCode.Accepted)
            throw new InvalidOperationException(await partialReply.Content.ReadAsStringAsync());
        var partialRun = (await partialReply.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("runId").GetGuid();
        await ExpectStatusAsync(partialRun, "Success");
        Equal(2, await QueryAsync<int>("SELECT COUNT(*) FROM batch.Node WHERE RunId=@Run AND Kind='Process'", partialRun),
            "partial run contains only selected processes");
        Equal(1, await QueryAsync<int>("""
            SELECT COUNT(*) FROM batch.Node a JOIN batch.Node b ON a.ParentId=b.ParentId
            WHERE a.RunId=@Run AND a.NodeKey='third' AND b.NodeKey='fourth' AND a.FinishedAt<=b.StartedAt
            """, partialRun), "descendants of an omitted parent run in their saved order");

        using var replayPartial = await client.PostAsJsonAsync($"/api/groups/{group}/runs",
            new { revision = 3, submissionKey = group + "-partial", processKeys = new[] { "third", "fourth" } });
        Equal(HttpStatusCode.Accepted, replayPartial.StatusCode, "selection is replayed as a set");
        Equal(partialRun, (await replayPartial.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("runId").GetGuid(),
            "reordered selection preserves submission identity");
        using var differentSelection = await client.PostAsJsonAsync($"/api/groups/{group}/runs",
            new { revision = 3, submissionKey = group + "-partial", processKeys = new[] { "third" } });
        Equal(HttpStatusCode.Conflict, differentSelection.StatusCode, "a different selection conflicts with a used key");
        using var unknownSelection = await client.PostAsJsonAsync($"/api/groups/{group}/runs",
            new { revision = 3, processKeys = new[] { "unknown" } });
        Equal(HttpStatusCode.BadRequest, unknownSelection.StatusCode, "unknown process selection is rejected");
        var resumeConfig = group + "-resume";
        await SaveConfigurationAsync(resumeConfig, 0, 1, JsonSerializer.Serialize(new { count = 4, mode = "resume-task" }),
            "integration.fixture.v1");
        using var stopTree = await SaveAsync(3, Configured("work", resumeConfig));
        Equal(HttpStatusCode.OK, stopTree.StatusCode, "save a resumable group");
        using var stopSubmission = await client.PostAsJsonAsync($"/api/groups/{group}/runs", new { revision = 4 });
        var stopId = (await stopSubmission.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("runId").GetGuid();
        await ExpectStatusAsync(stopId, "Stopped");
        var endpoint = $"/api/runs/{stopId}/resume?expectedResumeCount=0";
        var responses = await Task.WhenAll(client.PostAsync(endpoint, null), client.PostAsync(endpoint, null));
        using var accepted = responses.Single(response => response.StatusCode == HttpStatusCode.Accepted);
        using var conflict = responses.Single(response => response.StatusCode == HttpStatusCode.Conflict);
        Equal(stopId, (await accepted.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("runId").GetGuid(),
            "resume uses the original run and concurrent requests only resume once");
        await ExpectStatusAsync(stopId, "Invalid");
        Console.WriteLine("Passed group API editing, revision snapshots, sequential processes and group hooks.");
    }
    finally
    {
        if (!api.HasExited)
            api.Kill(entireProcessTree: true);
        await api.WaitForExitAsync();
    }

    Task<HttpResponseMessage> SaveAsync(long expectedRevision, params object[] children) =>
        client.PutAsJsonAsync($"/api/groups/{group}", new
        {
            displayName = "Integration group", expectedRevision, children, lifecycle = GroupLifecycle(retryFinish: true)
        });

    static object Configured(string key, string configuration, params object[] children) =>
        new { key, type = "process", configuration, children };
}

async Task SchedulingPoliciesAsync()
{
    var prefix = $"policy-{Guid.NewGuid():N}";
    var heldOptions = JsonSerializer.Serialize(new { count = 2, mode = "hold" });
    var oneTaskOptions = JsonSerializer.Serialize(new { count = 1, mode = "hold" });
    var same = prefix + "-same";
    var ordinary = prefix + "-ordinary";
    var exclusive = prefix + "-exclusive";
    var deadline = prefix + "-deadline";
    var attempt = prefix + "-attempt";
    var sequence = prefix + "-sequence";

    await SaveConfigurationAsync(same, 0, 4, heldOptions, "integration.fixture.v1", configure: p =>
    {
        p.Add("@AllowSameProcessAcrossRuns", SqlDbType.Bit).Value = false;
        p.Add("@TaskExecutionMode", SqlDbType.VarChar, 8).Value = "serial";
    });
    await SaveConfigurationAsync(ordinary, 0, 1, oneTaskOptions, "integration.fixture.v1");
    await SaveConfigurationAsync(exclusive, 0, 1, oneTaskOptions, "integration.fixture.v1", configure: p =>
        p.Add("@AllowOtherProcessesAcrossRuns", SqlDbType.Bit).Value = false);
    await SaveConfigurationAsync(deadline, 0, 1, heldOptions, "integration.fixture.v1", configure: p =>
    {
        p.Add("@TaskTimeoutEnabled", SqlDbType.Bit).Value = false;
        p.Add("@TaskTimeoutSeconds", SqlDbType.Int).Value = 1;
        p.Add("@ProcessTimeoutEnabled", SqlDbType.Bit).Value = true;
        p.Add("@ProcessTimeoutSeconds", SqlDbType.Int).Value = 3;
    });
    await SaveConfigurationAsync(attempt, 0, 1, JsonSerializer.Serialize(new { count = 1, mode = "timeout" }),
        "integration.fixture.v1", configure: p => p.Add("@TaskTimeoutSeconds", SqlDbType.Int).Value = 1);
    await SaveConfigurationAsync(sequence, 0, 4, JsonSerializer.Serialize(new { count = 3, mode = "mixed" }),
        "integration.fixture.v1", configure: p => p.Add("@TaskExecutionMode", SqlDbType.VarChar, 8).Value = "serial");

    var first = await SubmitConfiguredAsync(same);
    await WaitForTaskAsync(first);
    var duplicate = await SubmitConfiguredAsync(same);
    await WaitForAdmissionQueueAsync(duplicate);
    var unrelated = await SubmitConfiguredAsync(ordinary);
    await WaitForTaskAsync(unrelated);
    Equal(1, await QueryAsync<int>("SELECT MaxParallelTasks FROM batch.Node WHERE RunId=@Run AND Kind='Process'", first),
        "serial mode limits tasks independently of the configured parallel capacity");
    await ReleaseAsync(first);
    await ExpectStatusAsync(first, "Success");
    await WaitForTaskAsync(duplicate);
    await ReleaseAsync(duplicate);
    await ExpectStatusAsync(duplicate, "Success");

    var blocking = await SubmitConfiguredAsync(exclusive);
    await WaitForAdmissionQueueAsync(blocking);
    await ReleaseAsync(unrelated);
    await ExpectStatusAsync(unrelated, "Success");
    await WaitForTaskAsync(blocking);
    var later = await SubmitConfiguredAsync(ordinary);
    await WaitForAdmissionQueueAsync(later);
    await ReleaseAsync(blocking);
    await ExpectStatusAsync(blocking, "Success");
    await WaitForTaskAsync(later);
    await ReleaseAsync(later);
    await ExpectStatusAsync(later, "Success");

    var bounded = await SubmitConfiguredAsync(deadline);
    await ExpectStatusAsync(bounded, "Stopped");
    Equal(1, await QueryAsync<int>("""
        SELECT COUNT(*) FROM batch.Node WHERE RunId=@Run AND Kind='Process' AND TimedOutAt IS NOT NULL
        """, bounded), "the process deadline is durable");
    Equal(1, await QueryAsync<int>("SELECT COUNT(*) FROM batch.TaskStatus WHERE RunId=@Run AND Status='Ready'", bounded),
        "the process deadline retained the pending task");
    Equal(1, await QueryAsync<int>("SELECT SUM(Attempts) FROM batch.TaskStatus WHERE RunId=@Run", bounded),
        "disabled task timeout did not retry the held task before the process deadline");

    await ReleaseAsync(bounded);
    await ResumeAsync(bounded);
    await ExpectStatusAsync(bounded, "Success");

    var busy = prefix + "-all-busy";
    await SaveConfigurationAsync(busy, 0, 2, heldOptions, "integration.fixture.v1", configure: p =>
    {
        p.Add("@ProcessTimeoutEnabled", SqlDbType.Bit).Value = true;
        p.Add("@ProcessTimeoutSeconds", SqlDbType.Int).Value = 3;
    });
    var allRunning = await SubmitConfiguredAsync(busy);
    await WaitAsync(async () => await QueryAsync<long>("SELECT RunningTasks FROM batch.RunProgress WHERE RunId=@Run", allRunning) == 2);
    await ExpectStatusAsync(allRunning, "Stopped");
    Equal(2L, await QueryAsync<long>("SELECT FailedTasks FROM batch.RunProgress WHERE RunId=@Run", allRunning),
        "a deadline fenced both active workers and updated their counters atomically");
    await ReleaseAsync(allRunning);
    await ResumeAsync(allRunning);
    await ExpectStatusAsync(allRunning, "Success");

    var retried = await SubmitConfiguredAsync(attempt);
    await ExpectStatusAsync(retried, "Stopped");
    await ResumeAsync(retried);
    await ExpectStatusAsync(retried, "Success");
    Equal(2, await QueryAsync<int>("SELECT Attempts FROM batch.TaskStatus WHERE RunId=@Run", retried),
        "enabled task timeout applied to the first attempt");

    var sequential = await SubmitConfiguredAsync(sequence);
    await ExpectStatusAsync(sequential, "Invalid");
    Equal(1, await QueryAsync<int>("""
        SELECT COUNT(*) FROM batch.TaskStatus a JOIN batch.TaskStatus b ON a.RunId=b.RunId
        WHERE a.RunId=@Run AND a.RecordKey='1' AND a.Attempts=2 AND b.RecordKey='2'
            AND a.FinishedAt <= b.StartedAt
        """, sequential), "serial retry completed before the next fetched task");
    Console.WriteLine("Passed SQL scheduling policies, serial task retries and independent timeouts.");

    Task<Guid> SubmitConfiguredAsync(string configuration) =>
        SubmitAsync(Group("root", "serial", new { key = "process", type = "process", configuration }));

    Task WaitForTaskAsync(Guid run) => WaitAsync(async () => await QueryAsync<int>("""
        SELECT COUNT(*) FROM batch.ProcessProgress WHERE RunId=@Run AND RunningTasks=1
        """, run) == 1);

    Task WaitForAdmissionQueueAsync(Guid run) => WaitAsync(async () => await QueryAsync<int>("""
        SELECT COUNT(*) FROM batch.Node WHERE RunId=@Run AND Phase='Start' AND Kind='Process' AND AdmittedAt IS NULL
        """, run) == 1);

    Task<int> ReleaseAsync(Guid run) => QueryAsync<int>("""
        INSERT batch.SharedData (RunId, [Key], ValueJson, Version) VALUES (@Run, N'integration.release', N'true', 1);
        SELECT 1;
        """, run);
}

static object GroupLifecycle(bool failStart = false, bool retryFinish = false) =>
    new { handler = "integration.group.v1", options = new { failStart, retryFinish } };

async Task GroupFailureAsync()
{
    var blocked = new
    {
        key = "blocked", type = "group", lifecycle = GroupLifecycle(failStart: true),
        children = new[] { Step("unstarted", 1) }
    };
    var run = await SubmitAsync(new
    {
        key = "root", type = "group", lifecycle = GroupLifecycle(), children = new[] { blocked }
    });
    await ExpectStatusAsync(run, "Failed");
    Equal("Skipped", await QueryAsync<string>("SELECT Status FROM batch.Node WHERE RunId=@Run AND NodeKey='unstarted'", run),
        "failed group start blocks its children");
    Equal(2, await QueryAsync<int>("""
        SELECT COUNT(*) FROM batch.SharedData WHERE RunId=@Run AND [Key] LIKE 'group.finish.%' AND ValueJson=N'"Failed"'
        """, run), "finish hooks receive failure after a failed start or a failed child");
    Console.WriteLine("Passed group finish hooks after failures.");
}

async Task FetchRecoveryAsync()
{
    var run = await SubmitAsync(Group("root", "serial", Step("fetch-recovery", 4, mode: "hold-fetch")));
    await WaitAsync(async () => await QueryAsync<int>("""
        SELECT COUNT(*) FROM batch.SharedData WHERE RunId=@Run AND [Key]='fetch.waiting'
        """, run) == 1);

    var claim = await QueryAsync<string>("""
        SELECT j.Id AS Id, j.LeaseToken AS Token FROM batch.Job j
        JOIN batch.Node n ON n.Id=j.NodeId WHERE n.RunId=@Run AND j.Kind='Fetch'
        FOR JSON PATH, WITHOUT_ARRAY_WRAPPER;
        """, run);
    using var parsed = JsonDocument.Parse(claim);
    try
    {
        // The second task violates the SQL row-count constraint. The entire page and cursor must roll back.
        await QueryAsync<int>("EXEC batch.Settle @Run; SELECT 1;", JsonSerializer.Serialize(new[] { new
        {
            Id = parsed.RootElement.GetProperty("Id").GetInt64(),
            Token = parsed.RootElement.GetProperty("Token").GetGuid(),
            Status = "Success", Retryable = false, NextCursor = "4",
            Records = new[] { new { Key = "2", PayloadJson = "2", RowCount = 1 }, new { Key = "3", PayloadJson = "3", RowCount = 0 } }
        } }));
        throw new InvalidOperationException("A page with an invalid volume was committed.");
    }
    catch (SqlException ex) when (ex.Number == 547) { }

    Equal(2L, await QueryAsync<long>("SELECT TotalTasks FROM batch.RunProgress WHERE RunId=@Run", run),
        "the failed save left the previous page intact");
    Equal(1, await QueryAsync<int>("""
        SELECT COUNT(*) FROM batch.Job j JOIN batch.Node n ON n.Id=j.NodeId
        WHERE n.RunId=@Run AND j.Kind='Fetch' AND j.Status='Running' AND j.CursorValue='2'
        """, run), "the cursor did not advance on a failed save");

    await QueryAsync<int>("""
        UPDATE j SET LeaseUntil=DATEADD(second, -1, SYSUTCDATETIME())
        FROM batch.Job j JOIN batch.Node n ON n.Id=j.NodeId
        WHERE n.RunId=@Run AND j.Kind='Fetch';
        SELECT 1;
        """, run);
    await ExpectStatusAsync(run, "Success");
    Equal(4L, await QueryAsync<long>("SELECT ProcessedRecords FROM batch.RunProgress WHERE RunId=@Run", run),
        "a worker retried the missing page without duplicating the committed page");
    Equal(2, await QueryAsync<int>("""
        SELECT j.Attempts FROM batch.Job j JOIN batch.Node n ON n.Id=j.NodeId
        WHERE n.RunId=@Run AND j.Kind='Fetch'
        """, run), "only the uncommitted fetch page was retried");
    Console.WriteLine("Passed fetch page rollback and lease recovery.");
}

async Task ResumeAsync(Guid run)
{
    var start = StartInfo("resume");
    start.ArgumentList.Add(run.ToString());
    using var process = Process.Start(start)!;
    await process.WaitForExitAsync();
    Equal(0, process.ExitCode, "resume CLI");
}

async Task SupervisorAsync()
{
    var directory = Directory.CreateTempSubdirectory("batch-supervisor-");
    var plugin = Path.Combine(directory.FullName, "FixturePlugin.dll");
    try
    {
        var start = StartInfo("worker");
        start.Environment["BATCH_PLUGIN_PATHS"] = plugin;
        start.RedirectStandardOutput = true;
        using var service = new Process { StartInfo = start };
        var restarting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        service.OutputDataReceived += (_, line) =>
        {
            if (line.Data?.Contains("Component submission intake exited unexpectedly", StringComparison.Ordinal) == true)
                restarting.TrySetResult();
        };
        service.Start();
        service.BeginOutputReadLine();
        try
        {
            await restarting.Task.WaitAsync(TimeSpan.FromSeconds(15));
            File.Copy(typeof(Fixture).Assembly.Location, plugin);
            var run = await SubmitAsync(Group("root", "serial", Step("recover-worker", 1)));
            await ExpectStatusAsync(run, "Success");
        }
        finally
        {
            if (!service.HasExited) service.Kill(entireProcessTree: true);
            await service.WaitForExitAsync();
        }
    }
    finally { directory.Delete(recursive: true); }
    Console.WriteLine("Passed in-service submission intake restart after plugin initialization failed.");
}

async Task ComponentRecoveryAsync()
{
    var start = StartInfo("worker");
    start.Environment["BATCH_SLOTS"] = "2";
    start.Environment["BATCH_NODE_NAME"] = "component-test";
    start.RedirectStandardOutput = true;
    using var service = new Process { StartInfo = start };
    var messages = new System.Collections.Concurrent.ConcurrentQueue<string>();
    service.OutputDataReceived += (_, line) => { if (line.Data is { } text) messages.Enqueue(text); };
    service.Start();
    service.BeginOutputReadLine();
    try
    {
        var run = await SubmitAsync(Group("root", "serial", Step("work", 2, maxParallel: 2, mode: "component-recovery", timeout: 90)));
        await WaitAsync(async () => await QueryAsync<int>(
            "SELECT COUNT(*) FROM batch.SharedData WHERE RunId=@Run AND [Key] IN ('runner.0.1','runner.1.1')", run) == 2);
        var firstPid = await QueryAsync<int>("SELECT CONVERT(int, ValueJson) FROM batch.SharedData WHERE RunId=@Run AND [Key]='runner.0.1'", run);
        var healthyPid = await QueryAsync<int>("SELECT CONVERT(int, ValueJson) FROM batch.SharedData WHERE RunId=@Run AND [Key]='runner.1.1'", run);
        using var first = Process.GetProcessById(firstPid);
        using var healthy = Process.GetProcessById(healthyPid);
        first.Kill();
        await WaitAsync(async () => await QueryAsync<int>(
            "SELECT COUNT(*) FROM batch.SharedData WHERE RunId=@Run AND [Key]='runner.0.2' AND CONVERT(int,ValueJson) <> " +
            "(SELECT CONVERT(int,ValueJson) FROM batch.SharedData WHERE RunId=@Run AND [Key]='runner.0.1')", run) == 1);
        Equal(true, messages.Any(m => m.Contains("Component runner slot", StringComparison.Ordinal)), "runner failure was logged");

        // Block this run's settlement across an entire lease; renewal and the healthy slot must remain live.
        await using (var blocker = new SqlConnection(dsn))
        {
            await blocker.OpenAsync();
            await using var transaction = (SqlTransaction)await blocker.BeginTransactionAsync();
            await using var command = new SqlCommand("""
                DECLARE @resource nvarchar(255) = CONCAT(N'batch.run.', CONVERT(nvarchar(36), @Run)), @rc int;
                EXEC @rc = sys.sp_getapplock @Resource=@resource, @LockMode='Exclusive', @LockOwner='Transaction', @LockTimeout=5000;
                SELECT @rc;
                """, blocker, transaction);
            command.Parameters.Add("@Run", SqlDbType.UniqueIdentifier).Value = run;
            Equal(true, (int)(await command.ExecuteScalarAsync())! >= 0, "acquired test settlement lock");
            const string expiry = """
                SELECT MIN(DATEDIFF_BIG(millisecond, '20250101', j.LeaseUntil)) FROM batch.Job j JOIN batch.Node n ON n.Id=j.NodeId
                WHERE n.RunId=@Run AND j.Status='Running' AND j.Kind='Task'
                """;
            var initialExpiry = await QueryAsync<long>(expiry, run);
            await QueryAsync<int>("INSERT batch.SharedData(RunId,[Key],ValueJson,Version) VALUES(@Run,'release.0','true',1); SELECT 1", run);
            await WaitAsync(async () => messages.Any(m => m.Contains("Component result settlement exited unexpectedly", StringComparison.Ordinal))
                && await QueryAsync<long>(expiry, run) >= initialExpiry + 6000);
            await transaction.CommitAsync();
        }
        await QueryAsync<int>("INSERT batch.SharedData(RunId,[Key],ValueJson,Version) VALUES(@Run,'release.1','true',1); SELECT 1", run);
        await ExpectStatusAsync(run, "Success");
        Equal(1, await QueryAsync<int>("SELECT Attempts FROM batch.TaskStatus WHERE RunId=@Run AND RecordKey='1'", run),
            "healthy task remained on its original attempt");
        Equal(2, await QueryAsync<int>("SELECT Attempts FROM batch.TaskStatus WHERE RunId=@Run AND RecordKey='0'", run),
            "settlement retried the saved result without executing business logic again");
        Equal(1, await QueryAsync<int>("SELECT COUNT(DISTINCT WorkerId) FROM batch.TaskStatus WHERE RunId=@Run", run),
            "one worker instance handled both tasks");
        Equal(false, healthy.HasExited, "sibling runner survived both faults");
        var starts = messages.Count(m => m.Contains("Started business runner", StringComparison.Ordinal));
        healthy.Kill();
        await WaitAsync(() => Task.FromResult(messages.Count(m => m.Contains("Started business runner", StringComparison.Ordinal)) > starts));
        Equal(false, service.HasExited, "an idle slot was replaced without restarting the service");
    }
    finally
    {
        if (!service.HasExited) service.Kill(entireProcessTree: true);
        await service.WaitForExitAsync();
    }
    Console.WriteLine("Passed independent runner and settlement restarts, uninterrupted lease renewal, and idle runner replacement.");
}

async Task ServiceShutdownAsync(string mode)
{
    if (!OperatingSystem.IsLinux()) return;
    var start = StartInfo("worker");
    start.Environment["BATCH_GRACE_SECONDS"] = "2";
    var service = Process.Start(start)!;
    workers.Add(service);
    var run = await SubmitAsync(Group("root", "serial", Step("work", 1, mode: mode)));
    const string marker = "FROM batch.SharedData WHERE RunId=@Run AND [Key] IN ('shutdown.entered','crash.entered')";
    await WaitAsync(async () => await QueryAsync<int>("SELECT COUNT(*) " + marker, run) == 1);
    var childPid = await QueryAsync<int>("SELECT CONVERT(int, ValueJson) " + marker, run);
    using var child = Process.GetProcessById(childPid);
    using var term = Process.Start("kill", $"-TERM {service.Id}")!;
    await term.WaitForExitAsync();
    await service.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(25));
    Equal(0, service.ExitCode, "intentional service stop");
    Equal(true, child.HasExited, "the service reaped the business child");
    if (mode == "service-stop")
        Equal(1, await QueryAsync<int>("SELECT COUNT(*) FROM batch.SharedData WHERE RunId=@Run AND [Key]='shutdown.finally'", run),
            "business cleanup ran while the lease was valid");
    Equal("Ready", await QueryAsync<string>("SELECT Status FROM batch.TaskStatus WHERE RunId=@Run", run),
        "interrupted work was returned before service exit");
    workers.Add(Worker("restart"));
    await ExpectStatusAsync(run, "Success");
    await StopWorkersAsync();
    Console.WriteLine("Passed graceful stop and restart during a business call.");
}

async Task CrashRecoveryAsync()
{
    var dead = Worker("crashed");
    workers.Add(dead);
    var run = await SubmitAsync(Group("root", "serial", Step("recover", 1, mode: "crash")));
    await WaitAsync(async () => await QueryAsync<int>(
        "SELECT COUNT(*) FROM batch.SharedData WHERE RunId=@Run AND [Key]='crash.entered'", run) == 1);
    var jobId = await QueryAsync<long>("""
        SELECT j.Id FROM batch.Job j JOIN batch.Node n ON n.Id=j.NodeId
        WHERE n.RunId=@Run AND j.Kind='Task'
        """, run);
    var expiredToken = await QueryAsync<Guid>("SELECT LeaseToken FROM batch.Job WHERE Id=@Run", jobId);
    dead.Kill();
    await dead.WaitForExitAsync();

    await WaitAsync(async () => await QueryAsync<int>(
        "SELECT COUNT(*) FROM batch.Job WHERE Id=@Run AND Status='Running' AND LeaseUntil<=SYSUTCDATETIME()", jobId) == 1);
    await QueryAsync<int>("EXEC batch.Settle @Run; SELECT 1;", JsonSerializer.Serialize(
        new[] { new { Id = jobId, Token = expiredToken, Status = "Success", Retryable = false } }));
    Equal("Running", await QueryAsync<string>("SELECT Status FROM batch.Job WHERE Id=@Run", jobId),
        "an expired attempt cannot publish a late result");

    workers.Add(Worker("replacement"));
    await ExpectStatusAsync(run, "Success");
    Equal(2, await QueryAsync<int>("SELECT Attempts FROM batch.TaskStatus WHERE RunId=@Run", run),
        "expired lease was retried");
    var worker = await QueryAsync<string>("SELECT WorkerId FROM batch.TaskStatus WHERE RunId=@Run", run);
    if (!worker.StartsWith("replacement/", StringComparison.Ordinal))
        throw new InvalidOperationException("The replacement node did not finish the recovered task.");
    Console.WriteLine("Passed worker crash and durable lease recovery.");
}

static object Group(string key, string mode, params object[] children) =>
    new { key, type = "group", children_mode = mode, children };

static object Step(string key, int count, int maxParallel = 1, string mode = "normal", string childrenMode = "serial",
    int timeout = 30, string[]? requires = null, object[]? children = null) => new
    {
        key, type = "process", handler = "integration.fixture.v1", children_mode = childrenMode,
        max_parallel_tasks = maxParallel, max_attempts = 2, timeout_seconds = timeout,
        options = new { count, mode, requires = requires ?? [] }, children = children ?? []
    };

async Task<Guid> SubmitAsync(object tree)
{
    await using var connection = new SqlConnection(dsn);
    await connection.OpenAsync();
    // Exercise direct DB ingestion, independently of the submit CLI.
    await using var command = new SqlCommand("""
        INSERT batch.Submission(DefinitionJson) OUTPUT inserted.Id VALUES (@Definition);
        """, connection);
    command.Parameters.Add("@Definition", SqlDbType.NVarChar, -1).Value = JsonSerializer.Serialize(tree);
    return (Guid)(await command.ExecuteScalarAsync())!;
}

async Task<T> QueryAsync<T>(string sql, object value)
{
    await using var connection = new SqlConnection(dsn);
    await connection.OpenAsync();
    await using var command = new SqlCommand(sql, connection);
    switch (value)
    {
        case Guid guid:
            command.Parameters.Add("@Run", SqlDbType.UniqueIdentifier).Value = guid;
            break;
        case long number:
            command.Parameters.Add("@Run", SqlDbType.BigInt).Value = number;
            break;
        case string json:
            command.Parameters.Add("@Run", SqlDbType.NVarChar, -1).Value = json;
            break;
        default:
            throw new ArgumentException("Unsupported integration test parameter");
    }
    return (T)(await command.ExecuteScalarAsync())!;
}

async Task ExpectStatusAsync(Guid run, string expected)
{
    await WaitAsync(async () => await QueryAsync<string>(
        "SELECT Status FROM batch.Submission WHERE Id=@Run", run) is "Success" or "Invalid" or "Failed" or "Stopped");
    Equal(expected, await QueryAsync<string>("SELECT Status FROM batch.Submission WHERE Id=@Run", run), $"run {run}");
}

static async Task WaitAsync(Func<Task<bool>> condition)
{
    using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(50));
    while (!await condition())
        await Task.Delay(50, timeout.Token);
}

static void Equal<T>(T expected, T actual, string operation)
{
    if (!EqualityComparer<T>.Default.Equals(expected, actual))
        throw new InvalidOperationException($"{operation}: expected {expected}, found {actual}");
}

ProcessStartInfo StartInfo(string command)
{
    var start = new ProcessStartInfo(dotnet) { UseShellExecute = false };
    start.ArgumentList.Add(engine);
    start.ArgumentList.Add(command);
    start.Environment["BATCH_SQL_CONNECTION"] = dsn;
    start.Environment["BATCH_TEST_BUSINESS_CONNECTION"] = dsn;
    start.Environment["BATCH_PLUGIN_PATHS"] = typeof(Fixture).Assembly.Location;
    start.Environment["BATCH_SLOTS"] = "1";
    start.Environment["BATCH_PAGE_SIZE"] = "2";
    start.Environment["BATCH_LEASE_SECONDS"] = "6";
    start.Environment["BATCH_SWEEP_SECONDS"] = "1";
    start.Environment["BATCH_MIN_POLL_MS"] = "50";
    start.Environment["BATCH_MAX_POLL_MS"] = "300";
    return start;
}

Process Worker(string name, string? serviceName = null)
{
    var start = StartInfo("worker");
    if (serviceName is not null)
    {
        start.ArgumentList.Add("--service-name");
        start.ArgumentList.Add(serviceName);
    }
    start.Environment["BATCH_NODE_NAME"] = name;
    return Process.Start(start)!;
}

async Task RunCliAsync(string command)
{
    using var process = Process.Start(StartInfo(command))!;
    await process.WaitForExitAsync();
    Equal(0, process.ExitCode, command);
}

async Task<JsonElement> ReadStatusAsync(Guid run)
{
    var start = StartInfo("status");
    start.ArgumentList.Add(run.ToString());
    start.ArgumentList.Add("0");
    start.RedirectStandardOutput = true;
    using var process = Process.Start(start)!;
    var output = await process.StandardOutput.ReadToEndAsync();
    await process.WaitForExitAsync();
    Equal(0, process.ExitCode, "status");
    using var json = JsonDocument.Parse(output);
    return json.RootElement.Clone();
}

async Task StopWorkersAsync()
{
    foreach (var worker in workers)
    {
        if (!worker.HasExited)
            worker.Kill(entireProcessTree: true);
        await worker.WaitForExitAsync();
        worker.Dispose();
    }
    workers.Clear();
}
