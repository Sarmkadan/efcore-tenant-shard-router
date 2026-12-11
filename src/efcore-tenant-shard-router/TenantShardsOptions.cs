using System.Linq.Expressions;
using EfCoreTenantShardRouter.Catalog;
using Microsoft.EntityFrameworkCore;

namespace EfCoreTenantShardRouter;

/// <summary>
/// Fluent configuration for <see cref="ServiceCollectionExtensions.AddTenantShards{TContext}"/>.
/// </summary>
public sealed class TenantShardsOptions
{
    private string? _catalogConnectionString;
    private IShardMapStore? _store;

    internal Action<DbContextOptionsBuilder, string>? ProviderConfiguration { get; private set; }

    internal Action<DbContextOptionsBuilder>? ContextConfiguration { get; private set; }

    internal ShardKeyDescriptor? ShardKeyDescriptor { get; private set; }

    /// <summary>Gets or sets the default degree of parallelism for fan-out queries.</summary>
    public int FanOutParallelism { get; set; } = 4;

    /// <summary>Gets or sets the pool size of each per-shard pooled context factory.</summary>
    public int PoolSizePerShard { get; set; } = 128;

    /// <summary>Gets or sets the number of rows copied per batch during tenant moves.</summary>
    public int MoveBatchSize { get; set; } = 500;

    /// <summary>
    /// Gets or sets whether the tenant column compares ids case-sensitively. Leave <c>false</c> unless the column uses a
    /// case-sensitive collation: when <c>false</c>, a move is refused if another tenant's id differs only by letter case
    /// or trailing spaces, because the row filters would match that tenant's rows too.
    /// </summary>
    public bool TenantColumnIsCaseSensitive { get; set; }

    /// <summary>
    /// Gets or sets how long a tenant move waits, after fencing the tenant, for in-flight <c>SaveChanges</c> calls to finish.
    /// A move that times out rolls back, lifts the fence and throws <see cref="TenantMoveException"/>. Must be positive.
    /// </summary>
    public TimeSpan MoveDrainTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Stores the shard map in a catalog database reached through the configured provider.</summary>
    public TenantShardsOptions Catalog(string connectionString)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        _catalogConnectionString = connectionString;
        _store = null;
        return this;
    }

    /// <summary>Uses an explicit store, for example an <see cref="InMemoryShardMapStore"/>.</summary>
    public TenantShardsOptions UseStore(IShardMapStore store)
    {
        _store = store ?? throw new ArgumentNullException(nameof(store));
        _catalogConnectionString = null;
        return this;
    }

    /// <summary>Configures the EF Core provider for a connection string, e.g. <c>(b, cs) =&gt; b.UseSqlite(cs)</c>.</summary>
    public TenantShardsOptions UseProvider(Action<DbContextOptionsBuilder, string> configure)
    {
        ProviderConfiguration = configure ?? throw new ArgumentNullException(nameof(configure));
        return this;
    }

    /// <summary>Applies extra configuration to every shard context (logging, conventions).</summary>
    public TenantShardsOptions ConfigureContext(Action<DbContextOptionsBuilder> configure)
    {
        ContextConfiguration = configure ?? throw new ArgumentNullException(nameof(configure));
        return this;
    }

    /// <summary>Declares the tenant id of tenant-owned entities.</summary>
    public TenantShardsOptions ShardKey<T>(Expression<Func<T, string>> selector)
    {
        ShardKeyDescriptor = ShardKeyDescriptor.Create(selector);
        return this;
    }

    internal void Validate()
    {
        if (ProviderConfiguration is null)
        {
            throw new InvalidOperationException("No EF Core provider configured. Call UseProvider((builder, connectionString) => ...).");
        }

        if (ShardKeyDescriptor is null)
        {
            throw new InvalidOperationException("No shard key configured. Call ShardKey<TMarker>(e => e.TenantId).");
        }

        if (_store is null && _catalogConnectionString is null)
        {
            throw new InvalidOperationException("No shard map store configured. Call Catalog(connectionString) or UseStore(store).");
        }

        if (FanOutParallelism < 1 || PoolSizePerShard < 1 || MoveBatchSize < 1)
        {
            throw new InvalidOperationException("FanOutParallelism, PoolSizePerShard and MoveBatchSize must be positive.");
        }

        if (MoveDrainTimeout <= TimeSpan.Zero)
        {
            throw new InvalidOperationException("MoveDrainTimeout must be positive.");
        }
    }

    internal bool OwnsStore => _store is null;

    internal IShardMapStore BuildStore() =>
        _store ?? new EfShardMapStore(_catalogConnectionString!, ProviderConfiguration!);
}
