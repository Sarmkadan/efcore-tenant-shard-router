using System.Data.Common;
using EfCoreTenantShardRouter.Catalog;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.Extensions.DependencyInjection;

namespace EfCoreTenantShardRouter.Tests;

public sealed class ShardMigratorTests
{
    [Fact]
    public async Task EmptyMapReturnsEmptyList()
    {
        using var env = await ShardEnvironment.CreateAsync(shardCount: 0);
        var migrator = env.Services.GetRequiredService<ShardMigrator<AppDb>>();

        var done = await migrator.EnsureCreatedAllAsync();

        Assert.Empty(done);
    }

    [Fact]
    public async Task EnsureCreatedIsIdempotent()
    {
        using var env = await ShardEnvironment.CreateAsync(shardCount: 2);
        await env.SeedTenantAsync("acme", "shard1", customers: 1, ordersPerCustomer: 1, linesPerOrder: 1);
        var migrator = env.Services.GetRequiredService<ShardMigrator<AppDb>>();

        var done = await migrator.EnsureCreatedAllAsync();

        Assert.Equal(["shard1", "shard2"], done);
        // One customer, one order and one order line were seeded before the second run.
        Assert.Equal(3, await env.CountRowsAsync("shard1", "acme"));
    }

    [Fact]
    public async Task NamesAreProcessedInOrdinalOrder()
    {
        using var env = await ShardEnvironment.CreateAsync(shardCount: 0);
        foreach (var name in new[] { "b", "B", "a", "10", "9" })
        {
            await env.Store.AddShardAsync(new ShardInfo(name, ShardEnvironment.FileConnection(env.Directory, "s-" + name)));
        }

        var migrator = env.Services.GetRequiredService<ShardMigrator<AppDb>>();
        var done = await migrator.EnsureCreatedAllAsync();

        Assert.Equal(["10", "9", "B", "a", "b"], done);
    }

    [Fact]
    public async Task CancelledTokenBeforeStartThrowsOperationCanceled()
    {
        using var env = await ShardEnvironment.CreateAsync(shardCount: 0);
        var path = Path.Combine(env.Directory, "shard1.db");
        await env.Store.AddShardAsync(new ShardInfo("shard1", "Data Source=" + path));
        var migrator = env.Services.GetRequiredService<ShardMigrator<AppDb>>();
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        var ex = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => migrator.EnsureCreatedAllAsync(cts.Token));

        Assert.IsNotType<ShardRoutingException>(ex);
        Assert.False(File.Exists(path));
    }

    [Fact]
    public async Task CancellationBetweenShardsStopsProcessing()
    {
        using var cts = new CancellationTokenSource();
        var log = new ConnectionLog(onFirstClosed: () => cts.Cancel());
        using var env = await ShardEnvironment.CreateAsync(shardCount: 0, extra: o => o.ConfigureContext(b => b.AddInterceptors(log)));
        for (var i = 1; i <= 3; i++)
        {
            await env.Store.AddShardAsync(new ShardInfo($"shard{i}", ShardEnvironment.FileConnection(env.Directory, $"shard{i}")));
        }

        var migrator = env.Services.GetRequiredService<ShardMigrator<AppDb>>();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => migrator.EnsureCreatedAllAsync(cts.Token));

        // The first shard's context is closed once its schema is written; the token is cancelled then, so the
        // loop stops before shard2 and shard3 are even opened.
        Assert.Equal([Path.Combine(env.Directory, "shard1.db")], log.OpenedDataSources.Distinct().ToList());
        Assert.False(File.Exists(Path.Combine(env.Directory, "shard2.db")));
        Assert.False(File.Exists(Path.Combine(env.Directory, "shard3.db")));
    }

    [Fact]
    public async Task FailureMessageCountsSucceededShards()
    {
        using var env = await ShardEnvironment.CreateAsync(shardCount: 0);
        // A directory cannot be opened as a SQLite database file, so shard2 fails after shard1 has succeeded.
        var badPath = Path.Combine(env.Directory, "shard2-is-a-directory");
        System.IO.Directory.CreateDirectory(badPath);
        await env.Store.AddShardAsync(new ShardInfo("shard1", ShardEnvironment.FileConnection(env.Directory, "shard1")));
        await env.Store.AddShardAsync(new ShardInfo("shard2", "Data Source=" + badPath));
        await env.Store.AddShardAsync(new ShardInfo("shard3", ShardEnvironment.FileConnection(env.Directory, "shard3")));
        var migrator = env.Services.GetRequiredService<ShardMigrator<AppDb>>();

        var ex = await Assert.ThrowsAsync<ShardRoutingException>(() => migrator.EnsureCreatedAllAsync());

        Assert.Contains("'shard2'", ex.Message, StringComparison.Ordinal);
        Assert.Contains("after 1 shard(s) succeeded", ex.Message, StringComparison.Ordinal);
        Assert.NotNull(ex.InnerException);
        Assert.False(File.Exists(Path.Combine(env.Directory, "shard3.db")));
    }

    [Fact]
    public async Task ContextsAreDisposedAfterEachShard()
    {
        var log = new ConnectionLog();
        using var env = await ShardEnvironment.CreateAsync(shardCount: 0, extra: o => o.ConfigureContext(b => b.AddInterceptors(log)));
        var files = new List<string>
        {
            Path.Combine(env.Directory, "shard1.db"),
            Path.Combine(env.Directory, "shard2.db"),
            Path.Combine(env.Directory, "shard3.db"),
        };
        for (var i = 0; i < files.Count; i++)
        {
            await env.Store.AddShardAsync(new ShardInfo($"shard{i + 1}", "Data Source=" + files[i]));
        }

        var migrator = env.Services.GetRequiredService<ShardMigrator<AppDb>>();
        await migrator.EnsureCreatedAllAsync();

        Assert.NotEmpty(log.OpenedDataSources);
        Assert.Equal(log.OpenedDataSources.Count, log.ClosedCount);
        SqliteConnection.ClearAllPools();
        foreach (var file in files)
        {
            Assert.True(File.Exists(file));
            File.Delete(file);
        }
    }

    /// <summary>Records every connection the contexts open and close, optionally reacting to the first close.</summary>
    private sealed class ConnectionLog(Action? onFirstClosed = null) : DbConnectionInterceptor
    {
        private int _closed;

        public List<string> OpenedDataSources { get; } = [];

        public int ClosedCount => _closed;

        public override Task ConnectionOpenedAsync(DbConnection connection, ConnectionEndEventData eventData, CancellationToken cancellationToken = default)
        {
            OpenedDataSources.Add(connection.DataSource);
            return Task.CompletedTask;
        }

        public override Task ConnectionClosedAsync(DbConnection connection, ConnectionEndEventData eventData)
        {
            if (Interlocked.Increment(ref _closed) == 1)
            {
                onFirstClosed?.Invoke();
            }

            return Task.CompletedTask;
        }
    }
}
