namespace EfCoreTenantShardRouter;

/// <summary>
/// A physical database that can host tenants.
/// </summary>
public sealed record ShardInfo(string Name, string ConnectionString)
{
    // Keeps the connection string (which may contain a password) out of ToString() and logs.
    private bool PrintMembers(System.Text.StringBuilder builder)
    {
        builder.Append("Name = ").Append(Name).Append(", ConnectionString = ***");
        return true;
    }
}

/// <summary>
/// The placement of a single tenant on a shard.
/// </summary>
public sealed record TenantAssignment(string TenantId, string ShardName, bool IsReadOnly, long Version);

/// <summary>
/// Immutable, versioned snapshot of tenant to shard assignments.
/// </summary>
public sealed class ShardMap
{
    private readonly Dictionary<string, ShardInfo> _shards;
    private readonly Dictionary<string, TenantAssignment> _tenants;

    public ShardMap(long version, IEnumerable<ShardInfo> shards, IEnumerable<TenantAssignment> tenants)
    {
        ArgumentNullException.ThrowIfNull(shards);
        ArgumentNullException.ThrowIfNull(tenants);
        Version = version;

        _shards = new Dictionary<string, ShardInfo>(StringComparer.Ordinal);
        foreach (var shard in shards)
        {
            if (shard is null)
            {
                throw new ArgumentException("The shards sequence contains a null element.", nameof(shards));
            }

            if (!_shards.TryAdd(shard.Name, shard))
            {
                throw new ArgumentException($"Duplicate shard name '{shard.Name}'.", nameof(shards));
            }
        }

        _tenants = new Dictionary<string, TenantAssignment>(StringComparer.Ordinal);
        foreach (var tenant in tenants)
        {
            if (tenant is null)
            {
                throw new ArgumentException("The tenants sequence contains a null element.", nameof(tenants));
            }

            if (!_tenants.TryAdd(tenant.TenantId, tenant))
            {
                throw new ArgumentException($"Duplicate tenant id '{tenant.TenantId}'.", nameof(tenants));
            }
        }

        foreach (var tenant in _tenants.Values)
        {
            if (!_shards.ContainsKey(tenant.ShardName))
            {
                throw new ArgumentException($"Tenant '{tenant.TenantId}' references unknown shard '{tenant.ShardName}'.", nameof(tenants));
            }
        }
    }

    /// <summary>Gets the map version; it increases on every change.</summary>
    public long Version { get; }

    public IReadOnlyCollection<ShardInfo> Shards => _shards.Values;

    public IReadOnlyCollection<TenantAssignment> Tenants => _tenants.Values;

    public bool TryGetAssignment(string tenantId, out TenantAssignment assignment)
    {
        ArgumentNullException.ThrowIfNull(tenantId);
        return _tenants.TryGetValue(tenantId, out assignment!);
    }

    public bool TryGetShard(string shardName, out ShardInfo shard)
    {
        ArgumentNullException.ThrowIfNull(shardName);
        return _shards.TryGetValue(shardName, out shard!);
    }

    /// <summary>Resolves the shard hosting the tenant.</summary>
    /// <exception cref="TenantNotAssignedException">The tenant has no assignment.</exception>
    public ShardInfo GetShardForTenant(string tenantId)
    {
        if (!TryGetAssignment(tenantId, out var assignment))
        {
            throw new TenantNotAssignedException(tenantId);
        }

        return GetShard(assignment.ShardName);
    }

    public ShardInfo GetShard(string shardName)
    {
        if (!TryGetShard(shardName, out var shard))
        {
            throw new UnknownShardException(shardName);
        }

        return shard;
    }

    public bool IsTenantReadOnly(string tenantId) =>
        TryGetAssignment(tenantId, out var a) && a.IsReadOnly;

    public IReadOnlyList<string> TenantsOnShard(string shardName) =>
        _tenants.Values.Where(t => t.ShardName == shardName).Select(t => t.TenantId).OrderBy(t => t, StringComparer.Ordinal).ToList();
}
