using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace EfCoreTenantShardRouter;

public static class ServiceCollectionExtensions
{
    /// <summary>
    /// Registers the shard map store, <see cref="ShardedDbContextFactory{TContext}"/>, <see cref="TenantMoveJob{TContext}"/>,
    /// <see cref="FanOutQuery{TContext}"/> and <see cref="ShardMigrator{TContext}"/> as singletons.
    /// </summary>
    public static IServiceCollection AddTenantShards<TContext>(this IServiceCollection services, Action<TenantShardsOptions> configure)
        where TContext : DbContext
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);
        var options = new TenantShardsOptions();
        configure(options);
        options.Validate();

        // Everything per-context is captured here instead of resolved by type, so several contexts can each use
        // their own store and shard key. The non-generic registrations are first-wins and serve single-context apps.
        var store = options.BuildStore();
        var shardKey = options.ShardKeyDescriptor!;
        var interceptor = new ReadOnlyTenantInterceptor(store, shardKey);
        services.TryAddSingleton(options);
        services.TryAddSingleton(shardKey);
        services.TryAddSingleton(interceptor);
        if (options.OwnsStore)
        {
            // The container disposes factory-created singletons but not instance registrations. The lease is registered
            // for every library-built store, since TryAdd below only keeps the first IShardMapStore.
            services.AddSingleton(_ => new OwnedStoreLease(store));
            services.TryAddSingleton<IShardMapStore>(_ => store);
        }
        else
        {
            services.TryAddSingleton(store);
        }

        services.AddSingleton(sp => new ShardedDbContextFactory<TContext>(
            store,
            interceptor,
            options.ProviderConfiguration!,
            options.ContextConfiguration,
            options.PoolSizePerShard));
        services.AddSingleton(sp => new TenantMoveJob<TContext>(
            sp.GetRequiredService<ShardedDbContextFactory<TContext>>(),
            shardKey,
            options.MoveBatchSize,
            tenantColumnIsCaseSensitive: options.TenantColumnIsCaseSensitive)
        {
            DrainTimeout = options.MoveDrainTimeout,
        });
        services.AddSingleton(sp => new FanOutQuery<TContext>(
            sp.GetRequiredService<ShardedDbContextFactory<TContext>>(),
            options.FanOutParallelism));
        services.AddSingleton<ShardMigrator<TContext>>();
        return services;
    }

    private sealed class OwnedStoreLease(IShardMapStore store) : IDisposable
    {
        public void Dispose() => (store as IDisposable)?.Dispose();
    }
}
