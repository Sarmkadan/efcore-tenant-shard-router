using EfCoreTenantShardRouter.Catalog;

namespace EfCoreTenantShardRouter.Tests;

public sealed class TenantMoveCollisionGuardTests
{
    /// <summary>
    /// Adds assignments that the store itself refuses to create (for example rows written before ids were validated),
    /// so the guard can be exercised against them.
    /// </summary>
    private sealed class LegacyAssignmentsStore(IShardMapStore inner, params TenantAssignment[] extra) : IShardMapStore
    {
        public async Task<ShardMap> GetMapAsync(CancellationToken cancellationToken = default)
        {
            var map = await inner.GetMapAsync(cancellationToken).ConfigureAwait(false);
            return new ShardMap(map.Version, map.Shards, map.Tenants.Concat(extra));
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

    [Fact]
    public async Task CaseVariantTenantBlocksMove()
    {
        using var env = await ShardEnvironment.CreateAsync();
        await env.SeedTenantAsync("Acme", "shard1", customers: 1, ordersPerCustomer: 1, linesPerOrder: 1);
        await env.SeedTenantAsync("ACME", "shard1", customers: 1, ordersPerCustomer: 1, linesPerOrder: 1);
        var acmeRows = await env.CountRowsAsync("shard1", "ACME");

        var ex = await Assert.ThrowsAsync<TenantMoveException>(() => env.Mover.MoveAsync("Acme", "shard2"));

        Assert.Contains("'ACME'", ex.Message);
        Assert.False((await env.Store.GetMapAsync()).IsTenantReadOnly("Acme"));
        Assert.Equal(acmeRows, await env.CountRowsAsync("shard1", "ACME"));
        Assert.Equal(0, await env.CountRowsAsync("shard2", "Acme"));
    }

    [Fact]
    public async Task TrailingSpaceVariantBlocksMove()
    {
        // The store rejects ids with trailing spaces, so the variant is injected the way a legacy catalog row would appear.
        using var env = await ShardEnvironment.CreateAsync(
            wrapStore: inner => new LegacyAssignmentsStore(inner, new TenantAssignment("acme ", "shard1", false, 0)));
        await env.SeedTenantAsync("acme", "shard1", customers: 1, ordersPerCustomer: 1, linesPerOrder: 1);

        var ex = await Assert.ThrowsAsync<TenantMoveException>(() => env.Mover.MoveAsync("acme", "shard2"));

        Assert.Contains("'acme '", ex.Message);
        Assert.False((await env.Store.GetMapAsync()).IsTenantReadOnly("acme"));
        Assert.Equal(0, await env.CountRowsAsync("shard2", "acme"));
    }

    [Fact]
    public async Task FlagAllowsMoveForCaseSensitiveColumns()
    {
        using var env = await ShardEnvironment.CreateAsync(extra: o => o.TenantColumnIsCaseSensitive = true);
        await env.SeedTenantAsync("Acme", "shard1", customers: 1, ordersPerCustomer: 1, linesPerOrder: 1);
        await env.SeedTenantAsync("ACME", "shard1", customers: 1, ordersPerCustomer: 1, linesPerOrder: 1);
        var acmeRows = await env.CountRowsAsync("shard1", "Acme");
        var otherRows = await env.CountRowsAsync("shard1", "ACME");

        var result = await env.Mover.MoveAsync("Acme", "shard2");

        Assert.Equal(acmeRows, result.TotalRows);
        Assert.Equal(acmeRows, await env.CountRowsAsync("shard2", "Acme"));
        Assert.Equal(otherRows, await env.CountRowsAsync("shard1", "ACME"));
    }

    [Fact]
    public async Task UnrelatedTenantsMoveNormally()
    {
        using var env = await ShardEnvironment.CreateAsync();
        await env.SeedTenantAsync("acme", "shard1", customers: 1, ordersPerCustomer: 1, linesPerOrder: 1);
        await env.SeedTenantAsync("acme-2", "shard1", customers: 1, ordersPerCustomer: 1, linesPerOrder: 1);
        await env.SeedTenantAsync("Globex", "shard1", customers: 1, ordersPerCustomer: 1, linesPerOrder: 1);
        var before = await env.CountRowsAsync("shard1", "acme");

        var result = await env.Mover.MoveAsync("acme", "shard2");

        Assert.Equal(before, result.TotalRows);
        Assert.Equal("shard2", (await env.Store.GetMapAsync()).GetShardForTenant("acme").Name);
    }

    [Fact]
    public async Task GuardRunsBeforeFencing()
    {
        using var env = await ShardEnvironment.CreateAsync();
        await env.SeedTenantAsync("Acme", "shard1", customers: 1, ordersPerCustomer: 1, linesPerOrder: 1);
        await env.SeedTenantAsync("ACME", "shard1", customers: 1, ordersPerCustomer: 1, linesPerOrder: 1);

        await Assert.ThrowsAsync<TenantMoveException>(() => env.Mover.MoveAsync("Acme", "shard2"));

        Assert.False((await env.Store.GetMapAsync()).IsTenantReadOnly("Acme"));
        Assert.Equal(0, await env.CountRowsAsync("shard2", "Acme"));
    }
}
