using System.Collections.Concurrent;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;

namespace EfCoreTenantShardRouter;

/// <summary>
/// Creates <typeparamref name="TContext"/> instances bound to the shard that hosts a tenant.
/// A pooled factory is built lazily per shard and reused.
/// </summary>
public sealed class ShardedDbContextFactory<TContext> : IDisposable, IAsyncDisposable
    where TContext : DbContext
{
    private readonly IShardMapStore _store;
    private readonly ReadOnlyTenantInterceptor _interceptor;
    private readonly Action<DbContextOptionsBuilder, string> _provider;
    private readonly Action<DbContextOptionsBuilder>? _configure;
    private readonly int _poolSize;
    private readonly ConcurrentDictionary<string, Lazy<CachedFactory>> _factories = new(StringComparer.Ordinal);
    private int _disposed;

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
        ArgumentOutOfRangeException.ThrowIfLessThan(poolSize, 1);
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
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(tenantId);
        var map = await _store.GetMapAsync(cancellationToken).ConfigureAwait(false);
        return CreateForShard(map.GetShardForTenant(tenantId));
    }

    /// <summary>Creates a context connected to a specific shard by name.</summary>
    public async Task<TContext> CreateForShardAsync(string shardName, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(shardName);
        var map = await _store.GetMapAsync(cancellationToken).ConfigureAwait(false);
        return CreateForShard(map.GetShard(shardName));
    }

    /// <summary>Creates a context connected to the given shard.</summary>
    public TContext CreateForShard(ShardInfo shard)
    {
        ArgumentNullException.ThrowIfNull(shard);
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        while (true)
        {
            var lazy = _factories.GetOrAdd(shard.Name, _ => new Lazy<CachedFactory>(() => Build(shard)));
            CachedFactory cached;
            try
            {
                cached = lazy.Value;
            }
            catch
            {
                // Lazy caches the exception; drop this entry so the next call retries the build.
                ((ICollection<KeyValuePair<string, Lazy<CachedFactory>>>)_factories).Remove(new(shard.Name, lazy));
                throw;
            }

            if (cached.ConnectionString == shard.ConnectionString)
            {
                return cached.Factory.CreateDbContext();
            }

            // The shard was re-pointed to a new connection string: drop the stale factory and rebuild.
            if (((ICollection<KeyValuePair<string, Lazy<CachedFactory>>>)_factories).Remove(new(shard.Name, lazy)))
            {
                DisposeFactory(cached.Factory);
            }
        }
    }

    /// <summary>Disposes every pooled factory built so far. Later calls to create contexts throw <see cref="ObjectDisposedException"/>; repeated calls do nothing.</summary>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        foreach (var factory in TakeBuiltFactories())
        {
            DisposeFactory(factory);
        }
    }

    /// <summary>Asynchronously disposes every pooled factory built so far. Later calls to create contexts throw <see cref="ObjectDisposedException"/>; repeated calls do nothing.</summary>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        foreach (var factory in TakeBuiltFactories())
        {
            if (factory is IAsyncDisposable asyncDisposable)
            {
                await asyncDisposable.DisposeAsync().ConfigureAwait(false);
            }
            else
            {
                DisposeFactory(factory);
            }
        }
    }

    private List<IDbContextFactory<TContext>> TakeBuiltFactories()
    {
        var built = new List<IDbContextFactory<TContext>>();
        foreach (var lazy in _factories.Values)
        {
            if (TryGetBuilt(lazy, out var cached))
            {
                built.Add(cached.Factory);
            }
        }

        _factories.Clear();
        return built;
    }

    private static bool TryGetBuilt(Lazy<CachedFactory> lazy, out CachedFactory cached)
    {
        cached = null!;
        if (!lazy.IsValueCreated)
        {
            return false;
        }

        try
        {
            cached = lazy.Value;
            return true;
        }
        catch (Exception)
        {
            // The build failed and never produced a factory, so there is nothing to dispose.
            return false;
        }
    }

    private static void DisposeFactory(IDbContextFactory<TContext> factory)
    {
        if (factory is IDisposable disposable)
        {
            disposable.Dispose();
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
