namespace EfCoreTenantShardRouter;

/// <summary>
/// Thread-safe in-process shard map store, useful for tests and single-node deployments.
/// </summary>
public sealed class InMemoryShardMapStore : IShardMapStore
{
    private readonly Lock _gate = new();
    private readonly Dictionary<string, ShardInfo> _shards = new(StringComparer.Ordinal);
    private readonly Dictionary<string, TenantAssignment> _tenants = new(StringComparer.Ordinal);
    private long _version;

    public Task<ShardMap> GetMapAsync(CancellationToken cancellationToken = default)
    {
        lock (_gate)
        {
            return Task.FromResult(new ShardMap(_version, _shards.Values.ToList(), _tenants.Values.ToList()));
        }
    }

    public Task AddShardAsync(ShardInfo shard, CancellationToken cancellationToken = default)
    {
        ShardMapValidation.ValidateShard(shard);
        lock (_gate)
        {
            _shards[shard.Name] = shard;
            _version++;
        }

        return Task.CompletedTask;
    }

    public Task AssignTenantAsync(string tenantId, string shardName, CancellationToken cancellationToken = default)
    {
        ShardMapValidation.ValidateId(tenantId, nameof(tenantId));
        lock (_gate)
        {
            RequireShard(shardName);
            if (_tenants.ContainsKey(tenantId))
            {
                throw new ShardMapConcurrencyException($"Tenant '{tenantId}' is already assigned.");
            }

            _version++;
            _tenants[tenantId] = new TenantAssignment(tenantId, shardName, false, _version);
        }

        return Task.CompletedTask;
    }

    public Task SetTenantReadOnlyAsync(string tenantId, bool isReadOnly, CancellationToken cancellationToken = default)
    {
        lock (_gate)
        {
            var current = RequireTenant(tenantId);
            _version++;
            _tenants[tenantId] = current with { IsReadOnly = isReadOnly, Version = _version };
        }

        return Task.CompletedTask;
    }

    public Task ReassignTenantAsync(string tenantId, string expectedShard, string newShard, CancellationToken cancellationToken = default)
    {
        lock (_gate)
        {
            var current = RequireTenant(tenantId);
            RequireShard(newShard);
            if (current.ShardName != expectedShard)
            {
                throw new ShardMapConcurrencyException(
                    $"Tenant '{tenantId}' is on shard '{current.ShardName}', expected '{expectedShard}'.");
            }

            _version++;
            _tenants[tenantId] = current with { ShardName = newShard, Version = _version };
        }

        return Task.CompletedTask;
    }

    public Task<bool> RemoveTenantAsync(string tenantId, CancellationToken cancellationToken = default)
    {
        lock (_gate)
        {
            var removed = _tenants.Remove(tenantId);
            if (removed)
            {
                _version++;
            }

            return Task.FromResult(removed);
        }
    }

    private void RequireShard(string shardName)
    {
        if (!_shards.ContainsKey(shardName))
        {
            throw new UnknownShardException(shardName);
        }
    }

    private TenantAssignment RequireTenant(string tenantId) =>
        _tenants.TryGetValue(tenantId, out var a) ? a : throw new TenantNotAssignedException(tenantId);
}

internal static class ShardMapValidation
{
    public static void ValidateShard(ShardInfo shard)
    {
        ArgumentNullException.ThrowIfNull(shard);
        ValidateId(shard.Name, nameof(shard));
        ArgumentException.ThrowIfNullOrWhiteSpace(shard.ConnectionString, nameof(shard));
    }

    public static void ValidateId(string value, string paramName) =>
        ArgumentException.ThrowIfNullOrWhiteSpace(value, paramName);
}
