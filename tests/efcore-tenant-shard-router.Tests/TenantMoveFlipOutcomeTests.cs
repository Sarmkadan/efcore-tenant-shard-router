using EfCoreTenantShardRouter.Catalog;

namespace EfCoreTenantShardRouter.Tests;

public sealed class TenantMoveFlipOutcomeTests
{
    /// <summary>Lets the flip reach the inner store, then reports a failure as if the commit acknowledgement was lost.</summary>
    private sealed class LostAckShardMapStore(IShardMapStore inner) : IShardMapStore
    {
        public Task<ShardMap> GetMapAsync(CancellationToken cancellationToken = default) =>
            inner.GetMapAsync(cancellationToken);

        public Task AddShardAsync(ShardInfo shard, CancellationToken cancellationToken = default) =>
            inner.AddShardAsync(shard, cancellationToken);

        public Task AssignTenantAsync(string tenantId, string shardName, CancellationToken cancellationToken = default) =>
            inner.AssignTenantAsync(tenantId, shardName, cancellationToken);

        public Task SetTenantReadOnlyAsync(string tenantId, bool isReadOnly, CancellationToken cancellationToken = default) =>
            inner.SetTenantReadOnlyAsync(tenantId, isReadOnly, cancellationToken);

        public async Task ReassignTenantAsync(string tenantId, string expectedShard, string newShard, CancellationToken cancellationToken = default)
        {
            await inner.ReassignTenantAsync(tenantId, expectedShard, newShard, cancellationToken).ConfigureAwait(false);
            throw new TimeoutException("Commit acknowledgement was lost.");
        }

        public Task<bool> RemoveTenantAsync(string tenantId, CancellationToken cancellationToken = default) =>
            inner.RemoveTenantAsync(tenantId, cancellationToken);
    }

    /// <summary>Fails the flip before it reaches the inner store, so nothing is committed.</summary>
    private sealed class FailBeforeCommitShardMapStore(IShardMapStore inner) : IShardMapStore
    {
        public Task<ShardMap> GetMapAsync(CancellationToken cancellationToken = default) =>
            inner.GetMapAsync(cancellationToken);

        public Task AddShardAsync(ShardInfo shard, CancellationToken cancellationToken = default) =>
            inner.AddShardAsync(shard, cancellationToken);

        public Task AssignTenantAsync(string tenantId, string shardName, CancellationToken cancellationToken = default) =>
            inner.AssignTenantAsync(tenantId, shardName, cancellationToken);

        public Task SetTenantReadOnlyAsync(string tenantId, bool isReadOnly, CancellationToken cancellationToken = default) =>
            inner.SetTenantReadOnlyAsync(tenantId, isReadOnly, cancellationToken);

        public Task ReassignTenantAsync(string tenantId, string expectedShard, string newShard, CancellationToken cancellationToken = default) =>
            throw new TimeoutException("Connection lost before the flip was sent.");

        public Task<bool> RemoveTenantAsync(string tenantId, CancellationToken cancellationToken = default) =>
            inner.RemoveTenantAsync(tenantId, cancellationToken);
    }

    [Fact]
    public async Task FlipCommittedButAckLostKeepsTargetRows()
    {
        using var env = await ShardEnvironment.CreateAsync(wrapStore: inner => new LostAckShardMapStore(inner));
        await env.SeedTenantAsync("acme", "shard1");
        var seeded = await env.CountRowsAsync("shard1", "acme");

        var result = await env.Mover.MoveAsync("acme", "shard2");

        Assert.Equal("shard2", result.TargetShard);
        Assert.True(result.SourceCleanedUp);
        var map = await env.Store.GetMapAsync();
        Assert.Equal("shard2", map.GetShardForTenant("acme").Name);
        Assert.False(map.IsTenantReadOnly("acme"));
        Assert.Equal(seeded, await env.CountRowsAsync("shard2", "acme"));
        Assert.Equal(0, await env.CountRowsAsync("shard1", "acme"));
    }

    [Fact]
    public async Task FlipThrowsBeforeCommitStillRollsBack()
    {
        using var env = await ShardEnvironment.CreateAsync(wrapStore: inner => new FailBeforeCommitShardMapStore(inner));
        await env.SeedTenantAsync("acme", "shard1");

        var ex = await Assert.ThrowsAsync<TenantMoveException>(() => env.Mover.MoveAsync("acme", "shard2"));

        Assert.IsType<TimeoutException>(ex.InnerException);
        Assert.Equal(0, await env.CountRowsAsync("shard2", "acme"));
        Assert.Equal(18, await env.CountRowsAsync("shard1", "acme"));
        var map = await env.Store.GetMapAsync();
        Assert.Equal("shard1", map.GetShardForTenant("acme").Name);
        Assert.False(map.IsTenantReadOnly("acme"));
    }
}
