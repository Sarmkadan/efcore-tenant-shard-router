using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;

namespace EfCoreTenantShardRouter.Tests;

public sealed class ShardedDbContextFactoryTests
{
    [Fact]
    public async Task TenantDataLandsOnlyOnItsShard()
    {
        using var env = await ShardEnvironment.CreateAsync();
        await env.SeedTenantAsync("acme", "shard2");

        Assert.Equal(0, await env.CountRowsAsync("shard1", "acme"));
        Assert.Equal(2 + 4 + 12, await env.CountRowsAsync("shard2", "acme"));
        Assert.Equal(0, await env.CountRowsAsync("shard3", "acme"));
    }

    [Fact]
    public async Task ContextConnectsToTenantShardFile()
    {
        using var env = await ShardEnvironment.CreateAsync();
        await env.Store.AssignTenantAsync("acme", "shard3");
        await using var db = await env.Factory.CreateForTenantAsync("acme");
        Assert.Contains("shard3.db", db.Database.GetConnectionString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task UnassignedTenantThrows()
    {
        using var env = await ShardEnvironment.CreateAsync();
        await Assert.ThrowsAsync<TenantNotAssignedException>(() => env.Factory.CreateForTenantAsync("ghost"));
    }

    [Fact]
    public async Task PooledFactoryIsCachedPerShard()
    {
        using var env = await ShardEnvironment.CreateAsync(shardCount: 3);
        await env.Store.AssignTenantAsync("a", "shard1");
        await env.Store.AssignTenantAsync("b", "shard1");
        await env.Store.AssignTenantAsync("c", "shard2");
        var before = env.Factory.CachedShardCount;

        for (var i = 0; i < 5; i++)
        {
            await using var a = await env.Factory.CreateForTenantAsync("a");
            await using var b = await env.Factory.CreateForTenantAsync("b");
            await using var c = await env.Factory.CreateForTenantAsync("c");
        }

        // EnsureCreatedAll already touched all three shards; routing must not add new factories.
        Assert.Equal(3, before);
        Assert.Equal(3, env.Factory.CachedShardCount);
    }

    [Fact]
    public async Task RepointedShardRebuildsFactory()
    {
        using var env = await ShardEnvironment.CreateAsync(shardCount: 2);
        await env.Store.AssignTenantAsync("a", "shard1");
        var newCs = ShardEnvironment.FileConnection(env.Directory, "shard1-replacement");
        await env.Store.AddShardAsync(new ShardInfo("shard1", newCs));

        await using var db = await env.Factory.CreateForTenantAsync("a");
        Assert.Contains("shard1-replacement.db", db.Database.GetConnectionString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task WorksWithEfCatalog()
    {
        using var env = await ShardEnvironment.CreateAsync(shardCount: 2, efCatalog: true);
        await env.SeedTenantAsync("acme", "shard1", customers: 1, ordersPerCustomer: 1, linesPerOrder: 1);
        Assert.Equal(3, await env.CountRowsAsync("shard1", "acme"));
        Assert.True(File.Exists(Path.Combine(env.Directory, "catalog.db")));
    }

    [Fact]
    public void FailedBuildIsNotCachedForever()
    {
        var dir = ShardEnvironment.NewDirectory();
        try
        {
            var store = new InMemoryShardMapStore();
            var factory = ManualFactory(store, (b, cs) =>
            {
                if (cs == "bad")
                {
                    throw new InvalidOperationException("malformed connection string");
                }

                b.UseSqlite(cs);
            });
            try
            {
                Assert.Throws<InvalidOperationException>(() => factory.CreateForShard(new ShardInfo("a", "bad")));
                Assert.Equal(0, factory.CachedShardCount);

                using var db = factory.CreateForShard(new ShardInfo("a", ShardEnvironment.FileConnection(dir, "a")));
                Assert.Contains("a.db", db.Database.GetConnectionString(), StringComparison.Ordinal);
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
    public void ZeroPoolSizeIsRejectedInConstructor()
    {
        var store = new InMemoryShardMapStore();
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            ManualFactory(store, (b, cs) => b.UseSqlite(cs), poolSize: 0));
    }

    [Fact]
    public async Task ConcurrentCreateBuildsOneFactoryPerShard()
    {
        var dir = ShardEnvironment.NewDirectory();
        try
        {
            var builds = 0;
            var store = new InMemoryShardMapStore();
            var factory = ManualFactory(store, (b, cs) =>
            {
                Interlocked.Increment(ref builds);
                b.UseSqlite(cs);
            });
            var shard = new ShardInfo("a", ShardEnvironment.FileConnection(dir, "a"));
            try
            {
                var contexts = await Task.WhenAll(Enumerable.Range(0, 64).Select(_ => Task.Run(() => factory.CreateForShard(shard))));
                foreach (var context in contexts)
                {
                    context.Dispose();
                }

                Assert.Equal(1, builds);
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
    public void DisposeReleasesPoolsAndBlocksFurtherUse()
    {
        var dir = ShardEnvironment.NewDirectory();
        try
        {
            var store = new InMemoryShardMapStore();
            var factory = ManualFactory(store, (b, cs) => b.UseSqlite(cs));
            var shard = new ShardInfo("a", ShardEnvironment.FileConnection(dir, "a"));
            factory.CreateForShard(shard).Dispose();
            Assert.Equal(1, factory.CachedShardCount);

            factory.Dispose();

            Assert.Equal(0, factory.CachedShardCount);
            Assert.Throws<ObjectDisposedException>(() => factory.CreateForShard(shard));
            factory.Dispose();
        }
        finally
        {
            SqliteConnection.ClearAllPools();
            Directory.Delete(dir, recursive: true);
        }
    }

    [Fact]
    public async Task RepointedShardStillWorksAfterStaleFactoryDisposed()
    {
        var dir = ShardEnvironment.NewDirectory();
        try
        {
            var store = new InMemoryShardMapStore();
            var factory = ManualFactory(store, (b, cs) => b.UseSqlite(cs));
            var oldShard = new ShardInfo("a", ShardEnvironment.FileConnection(dir, "old"));
            var newShard = new ShardInfo("a", ShardEnvironment.FileConnection(dir, "new"));
            try
            {
                var lease = factory.CreateForShard(oldShard);
                await lease.Database.EnsureCreatedAsync();

                using (factory.CreateForShard(newShard))
                {
                }

                Assert.Equal(1, factory.CachedShardCount);
                Assert.Equal(0, await lease.Customers.CountAsync());
                Assert.Null(Record.Exception(() => lease.Dispose()));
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

    private static ShardedDbContextFactory<AppDb> ManualFactory(
        IShardMapStore store,
        Action<DbContextOptionsBuilder, string> provider,
        int poolSize = 128)
    {
        var key = ShardKeyDescriptor.Create<ITenantOwned>(e => e.TenantId);
        return new ShardedDbContextFactory<AppDb>(store, new ReadOnlyTenantInterceptor(store, key), provider, poolSize: poolSize);
    }
}
