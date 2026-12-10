using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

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

        var store = options.BuildStore();
        services.AddSingleton(options);
        services.AddSingleton(store);
        services.AddSingleton(options.ShardKeyDescriptor!);
        services.AddSingleton<ReadOnlyTenantInterceptor>();
        services.AddSingleton(sp => new ShardedDbContextFactory<TContext>(
            sp.GetRequiredService<IShardMapStore>(),
            sp.GetRequiredService<ReadOnlyTenantInterceptor>(),
            options.ProviderConfiguration!,
            options.ContextConfiguration,
            options.PoolSizePerShard));
        services.AddSingleton(sp => new TenantMoveJob<TContext>(
            sp.GetRequiredService<ShardedDbContextFactory<TContext>>(),
            sp.GetRequiredService<ShardKeyDescriptor>(),
            options.MoveBatchSize)
        {
            DrainTimeout = options.MoveDrainTimeout,
        });
        services.AddSingleton(sp => new FanOutQuery<TContext>(
            sp.GetRequiredService<ShardedDbContextFactory<TContext>>(),
            options.FanOutParallelism));
        services.AddSingleton<ShardMigrator<TContext>>();
        return services;
    }
}
