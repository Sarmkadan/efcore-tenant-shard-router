using Microsoft.EntityFrameworkCore;

namespace EfCoreTenantShardRouter.Tests;

public sealed class ReadOnlyTenantInterceptorTests
{
    [Fact]
    public async Task BlocksInsertsForFencedTenant()
    {
        using var env = await ShardEnvironment.CreateAsync(shardCount: 1);
        await env.Store.AssignTenantAsync("acme", "shard1");
        await env.Store.SetTenantReadOnlyAsync("acme", true);

        await using var db = await env.Factory.CreateForTenantAsync("acme");
        db.Customers.Add(new Customer { TenantId = "acme", Name = "x" });
        var ex = await Assert.ThrowsAsync<TenantReadOnlyException>(() => db.SaveChangesAsync());
        Assert.Equal("acme", ex.TenantId);
    }

    [Fact]
    public async Task SyncSaveChangesIsAlsoBlocked()
    {
        using var env = await ShardEnvironment.CreateAsync(shardCount: 1);
        await env.SeedTenantAsync("acme", "shard1", customers: 1, ordersPerCustomer: 0);
        await env.Store.SetTenantReadOnlyAsync("acme", true);

        await using var db = await env.Factory.CreateForTenantAsync("acme");
        var customer = await db.Customers.SingleAsync();
        customer.Name = "renamed";
        Assert.Throws<TenantReadOnlyException>(() => db.SaveChanges());
    }

    [Fact]
    public async Task OtherTenantsOnSameShardCanWrite()
    {
        using var env = await ShardEnvironment.CreateAsync(shardCount: 1);
        await env.Store.AssignTenantAsync("acme", "shard1");
        await env.Store.AssignTenantAsync("globex", "shard1");
        await env.Store.SetTenantReadOnlyAsync("acme", true);

        await using var db = await env.Factory.CreateForTenantAsync("globex");
        db.Customers.Add(new Customer { TenantId = "globex", Name = "ok" });
        Assert.Equal(1, await db.SaveChangesAsync());
    }

    [Fact]
    public async Task ReadsStillWorkAndWritesResumeAfterFenceLifted()
    {
        using var env = await ShardEnvironment.CreateAsync(shardCount: 1);
        await env.SeedTenantAsync("acme", "shard1", customers: 1, ordersPerCustomer: 1, linesPerOrder: 1);
        await env.Store.SetTenantReadOnlyAsync("acme", true);

        await using (var db = await env.Factory.CreateForTenantAsync("acme"))
        {
            Assert.Equal(1, await db.Customers.CountAsync());
            db.Remove(await db.OrderLines.SingleAsync());
            await Assert.ThrowsAsync<TenantReadOnlyException>(() => db.SaveChangesAsync());
        }

        await env.Store.SetTenantReadOnlyAsync("acme", false);
        await using (var db = await env.Factory.CreateForTenantAsync("acme"))
        {
            db.Remove(await db.OrderLines.SingleAsync());
            Assert.Equal(1, await db.SaveChangesAsync());
        }
    }

    [Fact]
    public async Task ReassigningRowAwayFromFencedTenantIsBlocked()
    {
        using var env = await ShardEnvironment.CreateAsync(shardCount: 1);
        await env.SeedTenantAsync("acme", "shard1", customers: 1, ordersPerCustomer: 0);
        await env.Store.AssignTenantAsync("globex", "shard1");
        await env.Store.SetTenantReadOnlyAsync("acme", true);

        await using var db = await env.Factory.CreateForShardAsync("shard1");
        var customer = await db.Customers.SingleAsync();
        customer.TenantId = "globex";
        await Assert.ThrowsAsync<TenantReadOnlyException>(() => db.SaveChangesAsync());
    }

    [Fact]
    public async Task GlobalEntitiesAreNotAffected()
    {
        using var env = await ShardEnvironment.CreateAsync(shardCount: 1);
        await env.Store.AssignTenantAsync("acme", "shard1");
        await env.Store.SetTenantReadOnlyAsync("acme", true);

        await using var db = await env.Factory.CreateForShardAsync("shard1");
        db.Countries.Add(new Country { Code = "IT", Name = "Italy" });
        Assert.Equal(1, await db.SaveChangesAsync());
    }

    [Fact]
    public async Task DeletesForFencedTenantAreBlocked()
    {
        using var env = await ShardEnvironment.CreateAsync(shardCount: 1);
        await env.SeedTenantAsync("acme", "shard1");
        await env.Store.SetTenantReadOnlyAsync("acme", true);

        await using var db = await env.Factory.CreateForTenantAsync("acme");
        db.Remove(await db.OrderLines.FirstAsync());
        var ex = await Assert.ThrowsAsync<TenantReadOnlyException>(() => db.SaveChangesAsync());
        Assert.Equal("acme", ex.TenantId);
        Assert.Equal(18, await env.CountRowsAsync("shard1", "acme"));
    }

    [Fact]
    public async Task UpdatesForFencedTenantAreBlocked()
    {
        using var env = await ShardEnvironment.CreateAsync(shardCount: 1);
        await env.SeedTenantAsync("acme", "shard1", customers: 1, ordersPerCustomer: 0);
        await env.Store.SetTenantReadOnlyAsync("acme", true);

        await using (var db = await env.Factory.CreateForTenantAsync("acme"))
        {
            var customer = await db.Customers.SingleAsync();
            customer.Name = "renamed";
            var ex = await Assert.ThrowsAsync<TenantReadOnlyException>(() => db.SaveChangesAsync());
            Assert.Equal("acme", ex.TenantId);
        }

        await using var check = await env.Factory.CreateForTenantAsync("acme");
        Assert.Equal("acme-customer-0", (await check.Customers.SingleAsync()).Name);
    }

    [Fact]
    public async Task MovingRowIntoFencedTenantIsBlocked()
    {
        using var env = await ShardEnvironment.CreateAsync(shardCount: 1);
        await env.SeedTenantAsync("acme", "shard1", customers: 1, ordersPerCustomer: 0);
        await env.SeedTenantAsync("globex", "shard1", customers: 1, ordersPerCustomer: 0);
        await env.Store.SetTenantReadOnlyAsync("acme", true);

        await using var db = await env.Factory.CreateForShardAsync("shard1");
        var customer = await db.Customers.SingleAsync(c => c.TenantId == "globex");
        customer.TenantId = "acme";
        var ex = await Assert.ThrowsAsync<TenantReadOnlyException>(() => db.SaveChangesAsync());
        Assert.Equal("acme", ex.TenantId);
        Assert.Equal(1, await env.CountRowsAsync("shard1", "acme"));
        Assert.Equal(1, await env.CountRowsAsync("shard1", "globex"));
    }

    [Fact]
    public async Task MixedBatchIsRejectedAtomically()
    {
        using var env = await ShardEnvironment.CreateAsync(shardCount: 1);
        await env.Store.AssignTenantAsync("acme", "shard1");
        await env.Store.AssignTenantAsync("globex", "shard1");
        await env.Store.SetTenantReadOnlyAsync("acme", true);

        await using (var db = await env.Factory.CreateForShardAsync("shard1"))
        {
            db.Customers.Add(new Customer { TenantId = "globex", Name = "ok" });
            db.Customers.Add(new Customer { TenantId = "acme", Name = "blocked" });
            await Assert.ThrowsAsync<TenantReadOnlyException>(() => db.SaveChangesAsync());
        }

        Assert.Equal(0, await env.CountRowsAsync("shard1", "globex"));
        Assert.Equal(0, await env.CountRowsAsync("shard1", "acme"));
    }

    [Fact]
    public async Task NoCatalogLookupWhenOnlyGlobalEntitiesChange()
    {
        var counting = new CountingStore(new InMemoryShardMapStore());
        using var env = await ShardEnvironment.CreateAsync(shardCount: 1, extra: o => o.UseStore(counting));

        await using var db = await env.Factory.CreateForShardAsync("shard1");
        db.Countries.Add(new Country { Code = "FR", Name = "France" });
        var before = counting.GetMapCalls;
        Assert.Equal(1, await db.SaveChangesAsync());
        Assert.Equal(before, counting.GetMapCalls);
    }

    [Fact]
    public async Task NoCatalogLookupWhenNothingChanged()
    {
        var counting = new CountingStore(new InMemoryShardMapStore());
        using var env = await ShardEnvironment.CreateAsync(shardCount: 1, extra: o => o.UseStore(counting));
        await env.SeedTenantAsync("acme", "shard1", customers: 1, ordersPerCustomer: 0);

        await using var db = await env.Factory.CreateForTenantAsync("acme");
        _ = await db.Customers.SingleAsync();
        var before = counting.GetMapCalls;
        await db.SaveChangesAsync();
        Assert.Equal(0, counting.GetMapCalls - before);
    }

    [Fact]
    public async Task SingleLookupPerSaveRegardlessOfEntityCount()
    {
        var counting = new CountingStore(new InMemoryShardMapStore());
        using var env = await ShardEnvironment.CreateAsync(shardCount: 1, extra: o => o.UseStore(counting));
        await env.Store.AssignTenantAsync("globex", "shard1");

        await using var db = await env.Factory.CreateForTenantAsync("globex");
        for (var i = 0; i < 50; i++)
        {
            db.Customers.Add(new Customer { TenantId = "globex", Name = $"globex-{i}" });
        }

        var before = counting.GetMapCalls;
        Assert.Equal(50, await db.SaveChangesAsync());
        Assert.Equal(1, counting.GetMapCalls - before);
    }

    [Fact]
    public async Task ExceptionNamesAFencedTenantWhenSeveralAreFenced()
    {
        using var env = await ShardEnvironment.CreateAsync(shardCount: 1);
        await env.Store.AssignTenantAsync("acme", "shard1");
        await env.Store.AssignTenantAsync("globex", "shard1");
        await env.Store.SetTenantReadOnlyAsync("acme", true);
        await env.Store.SetTenantReadOnlyAsync("globex", true);

        await using var db = await env.Factory.CreateForShardAsync("shard1");
        db.Customers.Add(new Customer { TenantId = "acme", Name = "a" });
        db.Customers.Add(new Customer { TenantId = "globex", Name = "g" });
        var ex = await Assert.ThrowsAsync<TenantReadOnlyException>(() => db.SaveChangesAsync());
        Assert.True(ex.TenantId is "acme" or "globex", $"Unexpected tenant '{ex.TenantId}'.");
        Assert.Contains("read-only", ex.Message);
    }

    [Fact]
    public async Task UnchangedEntitiesOfFencedTenantDoNotBlockOtherWrites()
    {
        using var env = await ShardEnvironment.CreateAsync(shardCount: 1);
        await env.SeedTenantAsync("acme", "shard1", customers: 1, ordersPerCustomer: 0);
        await env.Store.AssignTenantAsync("globex", "shard1");
        await env.Store.SetTenantReadOnlyAsync("acme", true);

        await using var db = await env.Factory.CreateForShardAsync("shard1");
        Assert.Single(await db.Customers.Where(c => c.TenantId == "acme").ToListAsync());
        db.Customers.Add(new Customer { TenantId = "globex", Name = "ok" });
        Assert.Equal(1, await db.SaveChangesAsync());
    }

    private sealed class CountingStore(IShardMapStore inner) : IShardMapStore
    {
        public int GetMapCalls { get; private set; }

        public Task<ShardMap> GetMapAsync(CancellationToken cancellationToken = default)
        {
            GetMapCalls++;
            return inner.GetMapAsync(cancellationToken);
        }

        public Task AddShardAsync(ShardInfo shard, CancellationToken cancellationToken = default) =>
            inner.AddShardAsync(shard, cancellationToken);

        public Task AssignTenantAsync(string tenantId, string shardName, CancellationToken cancellationToken = default) =>
            inner.AssignTenantAsync(tenantId, shardName, cancellationToken);

        public Task SetTenantReadOnlyAsync(string tenantId, bool isReadOnly, CancellationToken cancellationToken = default) =>
            inner.SetTenantReadOnlyAsync(tenantId, isReadOnly, cancellationToken);

        public Task ReassignTenantAsync(string tenantId, string expectedShard, string newShard, CancellationToken cancellationToken = default) =>
            inner.ReassignTenantAsync(tenantId, expectedShard, newShard, cancellationToken);

        public Task<bool> RemoveTenantAsync(string tenantId, CancellationToken cancellationToken = default) =>
            inner.RemoveTenantAsync(tenantId, cancellationToken);
    }
}
