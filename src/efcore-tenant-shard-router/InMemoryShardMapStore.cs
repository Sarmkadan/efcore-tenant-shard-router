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
            if (_shards.TryGetValue(shard.Name, out var existing) &&
                string.Equals(existing.ConnectionString, shard.ConnectionString, StringComparison.Ordinal))
            {
                return Task.CompletedTask;
            }

            _shards[shard.Name] = shard;
            _version++;
        }

        return Task.CompletedTask;
    }

    public Task AssignTenantAsync(string tenantId, string shardName, CancellationToken cancellationToken = default)
    {
        ShardMapValidation.ValidateId(tenantId, nameof(tenantId));
        ShardMapValidation.ValidateId(shardName, nameof(shardName));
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
        ShardMapValidation.ValidateId(tenantId, nameof(tenantId));
        lock (_gate)
        {
            var current = RequireTenant(tenantId);
            if (current.IsReadOnly == isReadOnly)
            {
                return Task.CompletedTask;
            }

            _version++;
            _tenants[tenantId] = current with { IsReadOnly = isReadOnly, Version = _version };
        }

        return Task.CompletedTask;
    }

    public Task ReassignTenantAsync(string tenantId, string expectedShard, string newShard, CancellationToken cancellationToken = default)
    {
        ShardMapValidation.ValidateId(tenantId, nameof(tenantId));
        ShardMapValidation.ValidateId(expectedShard, nameof(expectedShard));
        ShardMapValidation.ValidateId(newShard, nameof(newShard));
        lock (_gate)
        {
            var current = RequireTenant(tenantId);
            RequireShard(newShard);
            if (current.ShardName != expectedShard)
            {
                throw new ShardMapConcurrencyException(
                    $"Tenant '{tenantId}' is on shard '{current.ShardName}', expected '{expectedShard}'.");
            }

            if (current.ShardName == newShard)
            {
                return Task.CompletedTask;
            }

            _version++;
            _tenants[tenantId] = current with { ShardName = newShard, Version = _version };
        }

        return Task.CompletedTask;
    }

    public Task<bool> RemoveTenantAsync(string tenantId, CancellationToken cancellationToken = default)
    {
        ShardMapValidation.ValidateId(tenantId, nameof(tenantId));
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

    /// <summary>Longest tenant id or shard name the catalog schema can store.</summary>
    public const int MaxIdLength = 128;

    // Messages never echo the value: ids may contain control characters or secrets-by-accident, and the
    // value would otherwise end up in exception text and logs.
    public static void ValidateId(string value, string paramName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(value, paramName);
        if (value.Length > MaxIdLength)
        {
            throw new ArgumentException($"Identifier must be at most {MaxIdLength} characters long.", paramName);
        }

        if (char.IsWhiteSpace(value[0]) || char.IsWhiteSpace(value[^1]))
        {
            throw new ArgumentException("Identifier must not start or end with white space.", paramName);
        }

        for (var i = 0; i < value.Length; i++)
        {
            if (char.IsControl(value[i]))
            {
                throw new ArgumentException($"Identifier must not contain control characters (found one at index {i}).", paramName);
            }
        }
    }
}
