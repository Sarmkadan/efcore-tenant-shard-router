using System.Collections.Concurrent;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;

namespace EfCoreTenantShardRouter;

/// <summary>
/// Creates <typeparamref name="TContext"/> instances bound to the shard that hosts a tenant.
/// A pooled factory is built lazily per shard and reused.
/// </summary>
public sealed class ShardedDbContextFactory<TContext>
    where TContext : DbContext
{
    private readonly IShardMapStore _store;
    private readonly ReadOnlyTenantInterceptor _interceptor;
    private readonly Action<DbContextOptionsBuilder, string> _provider;
    private readonly Action<DbContextOptionsBuilder>? _configure;
    private readonly int _poolSize;
    private readonly ConcurrentDictionary<string, Lazy<CachedFactory>> _factories = new(StringComparer.Ordinal);

    public ShardedDbContextFactory(
        IShardMapStore store,
        ReadOnlyTenantInterceptor interceptor,
        Action<DbContextOptionsBuilder, string> provider,
        Action<DbContextOptionsBuilder>? configure = null,
        int poolSize = 128)
    {
        _store = store ?? throw new ArgumentNullException(nameof(store));
        _interceptor = interceptor ?? throw new ArgumentNullException(nameof(interceptor));
        _provider = provider ?? throw new ArgumentNullException(nameof(provider));
        _configure = configure;
        _poolSize = poolSize;
    }

    public IShardMapStore Store => _store;

    internal ReadOnlyTenantInterceptor Interceptor => _interceptor;

    /// <summary>Gets the number of shards for which a pooled factory has been built.</summary>
    public int CachedShardCount => _factories.Count;

    /// <summary>Creates a context connected to the shard currently hosting <paramref name="tenantId"/>.</summary>
    public async Task<TContext> CreateForTenantAsync(string tenantId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenantId);
        var map = await _store.GetMapAsync(cancellationToken).ConfigureAwait(false);
        return CreateForShard(map.GetShardForTenant(tenantId));
    }

    /// <summary>Creates a context connected to a specific shard by name.</summary>
    public async Task<TContext> CreateForShardAsync(string shardName, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(shardName);
        var map = await _store.GetMapAsync(cancellationToken).ConfigureAwait(false);
        return CreateForShard(map.GetShard(shardName));
    }

    /// <summary>Creates a context connected to the given shard.</summary>
    public TContext CreateForShard(ShardInfo shard)
    {
        ArgumentNullException.ThrowIfNull(shard);
        while (true)
        {
            var lazy = _factories.GetOrAdd(shard.Name, _ => new Lazy<CachedFactory>(() => Build(shard)));
            var cached = lazy.Value;
            if (cached.ConnectionString == shard.ConnectionString)
            {
                return cached.Factory.CreateDbContext();
            }

            // The shard was re-pointed to a new connection string: drop the stale factory and rebuild.
            ((ICollection<KeyValuePair<string, Lazy<CachedFactory>>>)_factories).Remove(new(shard.Name, lazy));
        }
    }

    private CachedFactory Build(ShardInfo shard)
    {
        var builder = new DbContextOptionsBuilder<TContext>();
        _provider(builder, shard.ConnectionString);
        _configure?.Invoke(builder);
        builder.AddInterceptors(_interceptor);
        return new CachedFactory(shard.ConnectionString, new PooledDbContextFactory<TContext>(builder.Options, _poolSize));
    }

    private sealed record CachedFactory(string ConnectionString, IDbContextFactory<TContext> Factory);
}
