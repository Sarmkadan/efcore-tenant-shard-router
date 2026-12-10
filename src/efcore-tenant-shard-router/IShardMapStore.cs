namespace EfCoreTenantShardRouter;

/// <summary>
/// Persistent storage of the shard map (the catalog).
/// </summary>
public interface IShardMapStore
{
    /// <summary>Loads the current snapshot of the map.</summary>
    Task<ShardMap> GetMapAsync(CancellationToken cancellationToken = default);

    /// <summary>Registers a new shard, or updates its connection string if it already exists.</summary>
    Task AddShardAsync(ShardInfo shard, CancellationToken cancellationToken = default);

    /// <summary>Places a tenant that is not yet assigned on a shard.</summary>
    Task AssignTenantAsync(string tenantId, string shardName, CancellationToken cancellationToken = default);

    /// <summary>Sets or clears the read-only fence for a tenant.</summary>
    Task SetTenantReadOnlyAsync(string tenantId, bool isReadOnly, CancellationToken cancellationToken = default);

    /// <summary>
    /// Atomically moves a tenant's assignment from <paramref name="expectedShard"/> to <paramref name="newShard"/>.
    /// Fails with <see cref="ShardMapConcurrencyException"/> when the tenant is no longer on the expected shard.
    /// </summary>
    Task ReassignTenantAsync(string tenantId, string expectedShard, string newShard, CancellationToken cancellationToken = default);

    /// <summary>Removes a tenant's assignment. Returns false when it did not exist.</summary>
    Task<bool> RemoveTenantAsync(string tenantId, CancellationToken cancellationToken = default);
}
