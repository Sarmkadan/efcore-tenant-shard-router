using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;

namespace EfCoreTenantShardRouter.Tests;

public sealed class ShardedDbContextFactoryCachingTests
{
    [Fact]
    public async Task SameShardReusesPooledFactory()
    {
        var dir = ShardEnvironment.NewDirectory();
        try
        {
            var store = new InMemoryShardMapStore();
            var factory = ManualFactory(store);
            var shard1 = new ShardInfo("shard1", ShardEnvironment.FileConnection(dir, "shard1"));
            var shard2 = new ShardInfo("shard2", ShardEnvironment.FileConnection(dir, "shard2"));
            try
            {
                factory.CreateForShard(shard1).Dispose();
                factory.CreateForShard(shard1).Dispose();
                Assert.Equal(1, factory.CachedShardCount);

                factory.CreateForShard(shard2).Dispose();
                Assert.Equal(2, factory.CachedShardCount);
            }
            finally
            {
                factory.Dispose();
            }
        }
        finally
        {
            SqliteConnection.ClearAllPools();
            Directory.Delete(dir, recursive: true);
        }
    }

    [Fact]
    public async Task RepointedShardGetsNewConnection()
    {
        using var env = await ShardEnvironment.CreateAsync(shardCount: 1);
        await env.SeedTenantAsync("acme", "shard1", customers: 1, ordersPerCustomer: 1, linesPerOrder: 1);

        var otherCs = ShardEnvironment.FileConnection(env.Directory, "other");
        await using (var schema = new AppDb(new DbContextOptionsBuilder<AppDb>().UseSqlite(otherCs).Options))
        {
            await schema.Database.EnsureCreatedAsync();
        }

        await env.Store.AddShardAsync(new ShardInfo("shard1", otherCs));

        await using var db = await env.Factory.CreateForTenantAsync("acme");
        Assert.Contains("other.db", db.Database.GetConnectionString(), StringComparison.Ordinal);
        Assert.Equal(0, await db.Customers.CountAsync());
        Assert.Equal(1, env.Factory.CachedShardCount);
    }

    [Fact]
    public async Task RepointRaceIsSafe()
    {
        var dir = ShardEnvironment.NewDirectory();
        try
        {
            var store = new InMemoryShardMapStore();
            var factory = ManualFactory(store);
            var fileA = ShardEnvironment.FileConnection(dir, "a");
            var fileB = ShardEnvironment.FileConnection(dir, "b");
            var shards = new[] { new ShardInfo("shard1", fileA), new ShardInfo("shard1", fileB) };
            try
            {
                var current = new int[1];
                using var stop = new CancellationTokenSource();
                var flipper = Task.Run(() =>
                {
                    while (!stop.IsCancellationRequested)
                    {
                        Volatile.Write(ref current[0], 1 - Volatile.Read(ref current[0]));
                        Thread.Yield();
                    }
                });

                var seen = new System.Collections.Concurrent.ConcurrentBag<string>();
                try
                {
                    Parallel.For(0, 200, _ =>
                    {
                        using var db = factory.CreateForShard(shards[Volatile.Read(ref current[0])]);
                        seen.Add(db.Database.GetConnectionString()!);
                    });
                }
                finally
                {
                    stop.Cancel();
                    await flipper;
                }

                Assert.Equal(200, seen.Count);
                Assert.All(seen, cs => Assert.True(
                    cs.Contains("a.db", StringComparison.Ordinal) || cs.Contains("b.db", StringComparison.Ordinal),
                    $"Unexpected connection string: {cs}"));
                Assert.Equal(1, factory.CachedShardCount);
            }
            finally
            {
                factory.Dispose();
            }
        }
        finally
        {
            SqliteConnection.ClearAllPools();
            Directory.Delete(dir, recursive: true);
        }
    }

    [Fact]
    public async Task ConfigureContextIsApplied()
    {
        using var env = await ShardEnvironment.CreateAsync(
            shardCount: 1,
            extra: o => o.ConfigureContext(b => b.EnableSensitiveDataLogging()));

        await using var db = await env.Factory.CreateForShardAsync("shard1");

        Assert.True(db.GetService<IDbContextOptions>().FindExtension<CoreOptionsExtension>()!.IsSensitiveDataLoggingEnabled);
    }

    [Fact]
    public async Task InterceptorIsInstalledOnShardContexts()
    {
        using var env = await ShardEnvironment.CreateAsync(shardCount: 1);
        await env.Store.AssignTenantAsync("acme", "shard1");
        await env.Store.SetTenantReadOnlyAsync("acme", true);

        await using var db = await env.Factory.CreateForShardAsync("shard1");
        db.Customers.Add(new Customer { TenantId = "acme", Name = "x" });

        var ex = await Assert.ThrowsAsync<TenantReadOnlyException>(() => db.SaveChangesAsync());
        Assert.Equal("acme", ex.TenantId);
    }

    [Fact]
    public async Task CreateForShardAsyncUnknownShardThrowsUnknownShardException()
    {
        using var env = await ShardEnvironment.CreateAsync(shardCount: 1);

        var ex = await Assert.ThrowsAsync<UnknownShardException>(() => env.Factory.CreateForShardAsync("nope"));
        Assert.Equal("nope", ex.ShardName);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData(" ")]
    public async Task BlankTenantIdThrows(string? tenantId)
    {
        using var env = await ShardEnvironment.CreateAsync(shardCount: 1);

        await Assert.ThrowsAsync(ArgumentExceptionType(tenantId), () => env.Factory.CreateForTenantAsync(tenantId!));
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData(" ")]
    public async Task BlankShardNameThrows(string? shardName)
    {
        using var env = await ShardEnvironment.CreateAsync(shardCount: 1);

        await Assert.ThrowsAsync(ArgumentExceptionType(shardName), () => env.Factory.CreateForShardAsync(shardName!));
    }

    private static Type ArgumentExceptionType(string? value) =>
        value is null ? typeof(ArgumentNullException) : typeof(ArgumentException);

    private static ShardedDbContextFactory<AppDb> ManualFactory(IShardMapStore store)
    {
        var key = ShardKeyDescriptor.Create<ITenantOwned>(e => e.TenantId);
        return new ShardedDbContextFactory<AppDb>(store, new ReadOnlyTenantInterceptor(store, key), (b, cs) => b.UseSqlite(cs));
    }
}
