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
}
