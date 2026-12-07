using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Moq;
using Snowflake.Data.Client;
using Snowflake.Data.Core.Session;
using Snowflake.Data.Tests.Util;
using Xunit;

namespace Snowflake.Data.Tests.UnitTests.Session;

[CollectionDefinition(nameof(SessionPoolWiremockTestFixture), DisableParallelization = true)]
public sealed class SessionPoolWiremockTestFixture : ICollectionFixture<SessionPoolWiremockTestFixture>, IDisposable
{
    internal readonly IWiremockRunner Runner;

    public SessionPoolWiremockTestFixture()
    {
        if (SkipConditionEvaluator.Evaluate(SkipCondition.SkipOnJenkins).ShouldSkip)
        {
            Runner = new Mock<IWiremockRunner>().Object;
            return;
        }

        Runner = WiremockRunner.NewWiremock();
    }

    public void Dispose() => Runner.Stop();
}

[Collection(nameof(SessionPoolWiremockTestFixture))]
public sealed class SessionPoolWiremockTest : IDisposable
{
    private static readonly string s_mappingPath = Path.Combine("wiremock", "SessionPool");
    private static readonly string s_baseMapping = Path.Combine(s_mappingPath, "login_close_heartbeat.json");
    private static readonly string s_renewMapping = Path.Combine(s_mappingPath, "session_renew.json");
    private static readonly string s_queryMapping = Path.Combine(s_mappingPath, "query_session_expired_then_success.json");
    private const string RenewPath = "/session/token-request";

    private readonly IWiremockRunner _runner;

    public SessionPoolWiremockTest(SessionPoolWiremockTestFixture fixture)
    {
        _runner = fixture.Runner;
        ConnectionManagerTestsFacade.RegisterDedicatedContext(nameof(SessionPoolWiremockTest), ConnectionPoolType.MultipleConnectionPool);
        SnowflakeDbConnectionPool.ForceConnectionPoolVersion(ConnectionPoolType.MultipleConnectionPool);
        SnowflakeDbConnectionPool.ClearAllPools();
    }

    public void Dispose()
    {
        ConnectionManagerTestsFacade.UnregisterDedicatedContext(nameof(SessionPoolWiremockTest));
    }

    // Issue 1a: ReturnSessionToPool discards an expired/not-open/invalidated busy session without
    // calling _waitingForIdleSessionQueue.OnResourceIncrease(), and WaitForSession only ever retries
    // ExtractIdleSession (never registers a session creation). The freed slot is never offered to the
    // waiter, which times out although the pool has capacity.
    [SFTheory(SkipCondition.SkipOnJenkins, RetriesCount = RetriesCount.Once)]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TestWaiterIsServedWhenBusySessionIsDiscardedOnReturn(bool async)
    {
        await ArrangeMappingsAsync().ConfigureAwait(false);
        var expiration = TimeSpan.FromSeconds(2);
        var waitingTimeout = TimeSpan.FromSeconds(8);
        var cs = ConnectionString(maxPoolSize: 1, expiration, waitingTimeout, keepAlive: false);

        var busy = await Open(cs, async).ConfigureAwait(false);
        var waitingStarted = ObserveWaitingStarted(cs);

        var clock = Stopwatch.StartNew();
        var waiter = Task.Run(() => Timed(clock, () => Open(cs, async)));
        Assert.True(await waitingStarted.WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false), "precondition: second Open should wait because the pool is full");

        await Task.Delay(expiration + TimeSpan.FromSeconds(1)).ConfigureAwait(false);
        await Close(busy, async).ConfigureAwait(false);
        var stateAfterDiscard = SnowflakeDbConnectionPool.GetPoolInternal(cs).GetCurrentState();
        Assert.True(stateAfterDiscard.IdleSessionsCount == 0, $"precondition: the expired busy session should have been discarded, not pooled; pool state {stateAfterDiscard}");

        var result = await waiter.ConfigureAwait(false);

        Assert.True(result.Error == null,
            $"waiter should get a session once the busy session was discarded (pool has free capacity), but failed after {result.Millis:F0} ms: {result.Error?.Message}");
    }

    // Issue 1b: GetIdleSession queues every new caller while anyone is waiting, regardless of pool
    // capacity. Combined with 1a, a starved waiter makes later callers queue behind it as well.
    [SFTheory(SkipCondition.SkipOnJenkins, RetriesCount = RetriesCount.NoRetries)]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TestNewCallerIsNotQueuedBehindWaiterWhenPoolHasCapacity(bool async)
    {
        await ArrangeMappingsAsync().ConfigureAwait(false);
        var expiration = TimeSpan.FromSeconds(2);
        var waitingTimeout = TimeSpan.FromSeconds(6);
        var cs = ConnectionString(maxPoolSize: 2, expiration, waitingTimeout, keepAlive: false);

        var busy1 = await Open(cs, async).ConfigureAwait(false);
        var busy2 = await Open(cs, async).ConfigureAwait(false);
        var waitingStarted = ObserveWaitingStarted(cs);

        var clock = Stopwatch.StartNew();
        var waiter = Task.Run(() => Timed(clock, () => Open(cs, async)));
        Assert.True(await waitingStarted.WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false), "precondition: third Open should wait because the pool is full");

        await Task.Delay(expiration + TimeSpan.FromSeconds(1)).ConfigureAwait(false);
        await Close(busy1, async).ConfigureAwait(false);
        await Close(busy2, async).ConfigureAwait(false);
        var stateAfterDiscard = SnowflakeDbConnectionPool.GetPoolInternal(cs).GetCurrentState();
        Assert.True(stateAfterDiscard.IdleSessionsCount == 0, $"precondition: both expired busy sessions should have been discarded, not pooled; pool state {stateAfterDiscard}");

        var latecomer = await Task.Run(() => Timed(clock, () => Open(cs, async))).ConfigureAwait(false);
        var waiterResult = await waiter.ConfigureAwait(false);
        await CloseIfOpened(latecomer, async).ConfigureAwait(false);
        await CloseIfOpened(waiterResult, async).ConfigureAwait(false);

        var limitMs = waitingTimeout.TotalMilliseconds / 2;
        Assert.True(latecomer.Error == null && latecomer.Millis < limitMs,
            $"latecomer should log in right away (pool had free capacity), but took {latecomer.Millis:F0} ms (limit {limitMs:F0} ms), error: {latecomer.Error?.Message}");
    }

    // Issue 2 (stall): ExtractIdleSession renews an expired keep-alive session synchronously
    // (POST /session/token-request) while _sessionPoolLock is held, so unrelated Open/Close calls
    // on the same pool wait for that HTTP round trip.
    [SFTheory(SkipCondition.SkipOnJenkins)]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TestUnrelatedOpenAndCloseAreNotBlockedBySessionRenewal(bool async)
    {
        const int RenewMs = 4000;
        await ArrangeMappingsAsync(RenewMs).ConfigureAwait(false);
        var expiration = TimeSpan.FromSeconds(3);
        var cs = ConnectionString(maxPoolSize: 10, expiration, waitingTimeout: TimeSpan.FromSeconds(30), keepAlive: true);

        // 1. two connections; close one (its session goes idle in the pool), keep the other one open
        var idle = await Open(cs, async).ConfigureAwait(false);
        var unrelated = await Open(cs, async).ConfigureAwait(false);
        await Close(idle, async).ConfigureAwait(false);

        // 2. both sessions are past ExpirationTimeout; keep-alive is on, so the pool renews instead of discarding
        await Task.Delay(expiration + TimeSpan.FromSeconds(1)).ConfigureAwait(false);

        // 3. T+0.0s open #1 takes the expired idle session -> the driver renews it
        var clock = Stopwatch.StartNew();
        var renewing = Task.Run(() => Timed(clock, () => Open(cs, async)));
        await Task.Delay(500).ConfigureAwait(false);

        // 4. T+0.5s two operations that have nothing to do with the session being renewed
        var freshOpen = Task.Run(() => Timed(clock, () => Open(cs, async)));
        var unrelatedClose = Task.Run(() => Timed(clock, async () =>
        {
            await Close(unrelated, async).ConfigureAwait(false);
            return (SnowflakeDbConnection)null;
        }));
        await Task.WhenAll(renewing, freshOpen, unrelatedClose).ConfigureAwait(false);
        await CloseIfOpened(renewing.Result, async).ConfigureAwait(false);
        await CloseIfOpened(freshOpen.Result, async).ConfigureAwait(false);

        var renewRequests = await _runner.GetWiremockRequestsToAsync(RenewPath, "POST").ConfigureAwait(false);
        Assert.True(renewing.Result.Error == null, $"precondition: open #1 should succeed: {renewing.Result.Error?.Message}");
        Assert.True(renewRequests.Count >= 1, "precondition: open #1 should have renewed the expired idle session");
        Assert.True(freshOpen.Result.Error == null, $"open #2 failed: {freshOpen.Result.Error?.Message}");
        Assert.True(unrelatedClose.Result.Error == null, $"unrelated close failed: {unrelatedClose.Result.Error?.Message}");

        var limitMs = RenewMs / 2.0;
        Assert.True(freshOpen.Result.Millis <= limitMs && unrelatedClose.Result.Millis <= limitMs,
            $"BLOCKED: unrelated Open/Close waited for another connection's session renewal (renew {RenewMs} ms, limit {limitMs:F0} ms): " +
            $"renewingOpen={renewing.Result.Millis:F0} ms, unrelatedOpen={freshOpen.Result.Millis:F0} ms, unrelatedClose={unrelatedClose.Result.Millis:F0} ms");
    }

    // Issue 2 (burst): SFSession.IsExpired counts from login/last renew, not last use, so sessions
    // created together expire together; because each renewal runs under _sessionPoolLock, a burst of
    // opens renews them one at a time (~k x renew latency).
    [SFTheory(SkipCondition.SkipOnJenkins)]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TestExpiredSessionsAreRenewedConcurrently(bool async)
    {
        const int Sessions = 5;
        const int RenewMs = 2000;
        await ArrangeMappingsAsync(RenewMs).ConfigureAwait(false);
        var expiration = TimeSpan.FromSeconds(3);
        var cs = ConnectionString(maxPoolSize: Sessions + 5, expiration, waitingTimeout: TimeSpan.FromSeconds(60), keepAlive: true);

        // 1. open k connections concurrently and close them: k idle sessions in the pool
        var warmup = await Task.WhenAll(Enumerable.Range(0, Sessions).Select(_ => Task.Run(() => Open(cs, async)))).ConfigureAwait(false);
        foreach (var connection in warmup)
            await Close(connection, async).ConfigureAwait(false);
        var stateAfterWarmup = SnowflakeDbConnectionPool.GetPoolInternal(cs).GetCurrentState();
        Assert.True(stateAfterWarmup.IdleSessionsCount == Sessions, $"precondition: expected {Sessions} idle sessions, pool state {stateAfterWarmup}");

        // 2. all k sessions are past ExpirationTimeout
        await Task.Delay(expiration + TimeSpan.FromSeconds(1)).ConfigureAwait(false);

        // 3. k concurrent opens; each one picks an expired session that must be renewed
        var clock = Stopwatch.StartNew();
        var opens = await Task.WhenAll(Enumerable.Range(0, Sessions).Select(_ => Task.Run(() => Timed(clock, () => Open(cs, async))))).ConfigureAwait(false);
        var wallMs = clock.Elapsed.TotalMilliseconds;
        foreach (var open in opens)
            await CloseIfOpened(open, async).ConfigureAwait(false);

        var renewStarts = (await _runner.GetWiremockRequestsToAsync(RenewPath, "POST").ConfigureAwait(false))
            .Select(request => (long)request["loggedDate"])
            .ToList();
        var maxConcurrent = MaxConcurrent(renewStarts, RenewMs);
        var slowestMs = opens.Max(open => open.Millis);

        Assert.All(opens, open => Assert.True(open.Error == null, $"open failed: {open.Error?.Message}"));
        Assert.True(renewStarts.Count == Sessions, $"precondition: expected {Sessions} renew requests, server got {renewStarts.Count}");
        Assert.True(maxConcurrent == Sessions && wallMs < RenewMs * 2,
            $"SERIALIZED: expected all {Sessions} renewals to overlap and finish in about one renewal ({RenewMs} ms); renewals ran (partly) one at a time (~{Sessions} x {RenewMs} ms): all {Sessions} opens done after {wallMs:F0} ms, " +
            $"slowest {slowestMs:F0} ms, at most {maxConcurrent} renew(s) in flight at the same time");
    }

    // Issue 2.4: SFSession.RenewSessionAsync does not reset _timeSinceLastRenew on success (the sync
    // RenewSession does). A session renewed by an async statement after its token expired still looks
    // expired to the pool and is discarded on close. The sync variant is expected to pass already.
    [SFTheory(SkipCondition.SkipOnJenkins)]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TestSessionRenewedByStatementIsReturnedToPool(bool async)
    {
        await ArrangeMappingsAsync(renewDelayMs: 0, withQuery: true).ConfigureAwait(false);
        var expiration = TimeSpan.FromSeconds(3);
        var cs = ConnectionString(maxPoolSize: 2, expiration, waitingTimeout: TimeSpan.FromSeconds(30), keepAlive: false);

        var connection = await Open(cs, async).ConfigureAwait(false);
        await Task.Delay(expiration + TimeSpan.FromSeconds(1)).ConfigureAwait(false);

        using (var command = connection.CreateCommand())
        {
            command.CommandText = "SELECT 1";
            if (async)
                await command.ExecuteScalarAsync(CancellationToken.None).ConfigureAwait(false);
            else
                command.ExecuteScalar();
        }
        var renewRequests = await _runner.GetWiremockRequestsToAsync(RenewPath, "POST").ConfigureAwait(false);
        Assert.True(renewRequests.Count == 1, $"precondition: the statement should have renewed the session once, server got {renewRequests.Count} renew requests");

        await Close(connection, async).ConfigureAwait(false);

        var state = SnowflakeDbConnectionPool.GetPoolInternal(cs).GetCurrentState();
        Assert.True(state.IdleSessionsCount == 1,
            $"session renewed by the statement less than ExpirationTimeout={expiration.TotalSeconds}s ago should be returned to the pool, pool state {state}");
    }

    private async Task ArrangeMappingsAsync(int renewDelayMs = 0, bool withQuery = false)
    {
        await _runner.ResetMappingAsync().ConfigureAwait(false);
        _runner.AddMappings(s_baseMapping);
        _runner.AddMappings(s_renewMapping, new StringTransformations().ThenTransform("\"%RENEW_DELAY_MS%\"", renewDelayMs.ToString()));
        if (withQuery)
            _runner.AddMappings(s_queryMapping);
    }

    private string ConnectionString(int maxPoolSize, TimeSpan expiration, TimeSpan waitingTimeout, bool keepAlive)
    {
        var uri = new Uri(_runner.WiremockBaseHttpUrl);
        return $"account=testaccount;user=pool_{Guid.NewGuid():N};password=test;" +
               $"host={uri.Host};port={uri.Port};scheme={uri.Scheme};" +
               $"poolingEnabled=true;minPoolSize=0;maxPoolSize={maxPoolSize};" +
               $"expirationTimeout={(int)expiration.TotalSeconds}s;waitingForIdleSessionTimeout={(int)waitingTimeout.TotalSeconds}s;" +
               $"client_session_keep_alive={keepAlive.ToString().ToLowerInvariant()};";
    }

    private static SemaphoreSlim ObserveWaitingStarted(string connectionString)
    {
        var waitingStarted = new SemaphoreSlim(0);
        var handler = new Mock<SessionPoolEventHandler> { CallBase = true };
        handler.Setup(h => h.OnWaitingForSessionStarted(It.IsAny<SessionPool>()))
            .Callback(() => waitingStarted.Release());
        SnowflakeDbConnectionPool.GetPoolInternal(connectionString).SetSessionPoolEventHandler(handler.Object);
        return waitingStarted;
    }

    private static async Task<SnowflakeDbConnection> Open(string connectionString, bool async)
    {
        var connection = new SnowflakeDbConnection(connectionString);
        if (async)
            await connection.OpenAsync(CancellationToken.None).ConfigureAwait(false);
        else
            connection.Open();
        return connection;
    }

    private static async Task Close(SnowflakeDbConnection connection, bool async)
    {
        if (async)
            await connection.CloseAsync(CancellationToken.None).ConfigureAwait(false);
        else
            connection.Close();
    }

    private static Task CloseIfOpened(TimedResult<SnowflakeDbConnection> result, bool async) =>
        result.Value == null ? Task.CompletedTask : Close(result.Value, async);

    private static async Task<TimedResult<T>> Timed<T>(Stopwatch clock, Func<Task<T>> action) where T : class
    {
        var start = clock.Elapsed;
        try
        {
            var value = await action().ConfigureAwait(false);
            return new TimedResult<T>(value, (clock.Elapsed - start).TotalMilliseconds, null);
        }
        catch (Exception e)
        {
            return new TimedResult<T>(null, (clock.Elapsed - start).TotalMilliseconds, e);
        }
    }

    // Each renew is held by the server for durationMs, so a request occupies [start, start + durationMs).
    private static int MaxConcurrent(IReadOnlyCollection<long> startsMs, int durationMs) =>
        startsMs.Count == 0
            ? 0
            : startsMs.Max(start => startsMs.Count(other => other <= start && start < other + durationMs));

    private sealed record TimedResult<T>(T Value, double Millis, Exception Error);
}
