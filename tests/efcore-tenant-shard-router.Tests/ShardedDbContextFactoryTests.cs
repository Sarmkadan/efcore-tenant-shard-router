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
}
