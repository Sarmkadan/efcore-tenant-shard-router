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
        _shards = shards.ToDictionary(s => s.Name, StringComparer.Ordinal);
        _tenants = tenants.ToDictionary(t => t.TenantId, StringComparer.Ordinal);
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
