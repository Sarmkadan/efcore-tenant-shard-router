using EfCoreTenantShardRouter.Catalog;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace EfCoreTenantShardRouter.Tests;

public sealed class ServiceCollectionExtensionsTests
{
    [Fact]
    public void CatalogRegistersEfStoreAndAllServices()
    {
        var services = new ServiceCollection();
        services.AddTenantShards<AppDb>(o => o
            .UseProvider((b, cs) => b.UseSqlite(cs))
            .Catalog("Data Source=catalog.db")
            .ShardKey<ITenantOwned>(e => e.TenantId));
        using var sp = services.BuildServiceProvider();

        Assert.IsType<EfShardMapStore>(sp.GetRequiredService<IShardMapStore>());
        Assert.NotNull(sp.GetRequiredService<ShardedDbContextFactory<AppDb>>());
        Assert.NotNull(sp.GetRequiredService<TenantMoveJob<AppDb>>());
        Assert.NotNull(sp.GetRequiredService<FanOutQuery<AppDb>>());
        Assert.NotNull(sp.GetRequiredService<ShardMigrator<AppDb>>());
        Assert.Same(sp.GetRequiredService<ShardedDbContextFactory<AppDb>>(), sp.GetRequiredService<ShardedDbContextFactory<AppDb>>());
    }

    [Fact]
    public void MissingProviderShardKeyOrStoreFailsFast()
    {
        var services = new ServiceCollection();
        Assert.Throws<InvalidOperationException>(() => services.AddTenantShards<AppDb>(o => o
            .Catalog("Data Source=x.db").ShardKey<ITenantOwned>(e => e.TenantId)));
        Assert.Throws<InvalidOperationException>(() => services.AddTenantShards<AppDb>(o => o
            .UseProvider((b, cs) => b.UseSqlite(cs)).Catalog("Data Source=x.db")));
        Assert.Throws<InvalidOperationException>(() => services.AddTenantShards<AppDb>(o => o
            .UseProvider((b, cs) => b.UseSqlite(cs)).ShardKey<ITenantOwned>(e => e.TenantId)));
        Assert.Throws<InvalidOperationException>(() => services.AddTenantShards<AppDb>(o =>
        {
            o.UseProvider((b, cs) => b.UseSqlite(cs)).UseStore(new InMemoryShardMapStore()).ShardKey<ITenantOwned>(e => e.TenantId);
            o.FanOutParallelism = 0;
        }));
    }

    [Fact]
    public async Task MigratorCreatesSchemaOnEveryShardInOrder()
    {
        using var env = await ShardEnvironment.CreateAsync(shardCount: 3);
        var migrator = env.Services.GetRequiredService<ShardMigrator<AppDb>>();
        var done = await migrator.EnsureCreatedAllAsync();
        Assert.Equal(["shard1", "shard2", "shard3"], done);
        foreach (var shard in done)
        {
            Assert.True(File.Exists(Path.Combine(env.Directory, shard + ".db")));
        }
    }

    [Fact]
    public async Task MigratorReportsFailingShard()
    {
        using var env = await ShardEnvironment.CreateAsync(shardCount: 2);
        await env.Store.AddShardAsync(new ShardInfo("shard0", "Data Source=" + Path.Combine(env.Directory, "missing-dir", "x.db")));
        var migrator = env.Services.GetRequiredService<ShardMigrator<AppDb>>();
        var ex = await Assert.ThrowsAsync<ShardRoutingException>(() => migrator.EnsureCreatedAllAsync());
        Assert.Contains("shard0", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void TwoContextsKeepTheirOwnStoreAndShardKey()
    {
        var storeA = new InMemoryShardMapStore();
        var storeB = new InMemoryShardMapStore();
        var services = new ServiceCollection();
        services.AddTenantShards<AppDb>(o => o
            .UseProvider((b, cs) => b.UseSqlite(cs))
            .UseStore(storeA)
            .ShardKey<ITenantOwned>(e => e.TenantId));
        services.AddTenantShards<BrokenDb>(o => o
            .UseProvider((b, cs) => b.UseSqlite(cs))
            .UseStore(storeB)
            .ShardKey<ITenantOwned>(e => e.TenantId));
        using var sp = services.BuildServiceProvider();

        Assert.Same(storeA, sp.GetRequiredService<ShardedDbContextFactory<AppDb>>().Store);
        Assert.Same(storeB, sp.GetRequiredService<ShardedDbContextFactory<BrokenDb>>().Store);
    }

    [Fact]
    public void SingleContextStillResolvesNonGenericServices()
    {
        var store = new InMemoryShardMapStore();
        var services = new ServiceCollection();
        services.AddTenantShards<AppDb>(o => o
            .UseProvider((b, cs) => b.UseSqlite(cs))
            .UseStore(store)
            .ShardKey<ITenantOwned>(e => e.TenantId));
        using var sp = services.BuildServiceProvider();

        Assert.NotNull(sp.GetRequiredService<TenantShardsOptions>());
        Assert.NotNull(sp.GetRequiredService<ShardKeyDescriptor>());
        Assert.NotNull(sp.GetRequiredService<ReadOnlyTenantInterceptor>());
        var resolved = sp.GetRequiredService<IShardMapStore>();
        Assert.Same(store, resolved);
        Assert.Same(resolved, sp.GetRequiredService<ShardedDbContextFactory<AppDb>>().Store);
    }

    [Fact]
    public async Task LibraryBuiltStoreIsDisposedWithProvider()
    {
        var services = new ServiceCollection();
        services.AddTenantShards<AppDb>(o => o
            .UseProvider((b, cs) => b.UseSqlite(cs))
            .Catalog("Data Source=unused-catalog.db")
            .ShardKey<ITenantOwned>(e => e.TenantId));
        var sp = services.BuildServiceProvider();
        var store = sp.GetRequiredService<IShardMapStore>();

        sp.Dispose();

        await Assert.ThrowsAsync<ObjectDisposedException>(() => store.GetMapAsync());
    }

    [Fact]
    public void UserSuppliedStoreIsNotDisposed()
    {
        var store = new DisposeRecordingStore();
        var services = new ServiceCollection();
        services.AddTenantShards<AppDb>(o => o
            .UseProvider((b, cs) => b.UseSqlite(cs))
            .UseStore(store)
            .ShardKey<ITenantOwned>(e => e.TenantId));
        var sp = services.BuildServiceProvider();
        _ = sp.GetRequiredService<IShardMapStore>();

        sp.Dispose();

        Assert.Equal(0, store.DisposeCount);
    }

    private sealed class DisposeRecordingStore : IShardMapStore, IDisposable
    {
        public int DisposeCount { get; private set; }

        public Task<ShardMap> GetMapAsync(CancellationToken cancellationToken = default) => throw new NotSupportedException();

        public Task AddShardAsync(ShardInfo shard, CancellationToken cancellationToken = default) => throw new NotSupportedException();

        public Task AssignTenantAsync(string tenantId, string shardName, CancellationToken cancellationToken = default) => throw new NotSupportedException();

        public Task SetTenantReadOnlyAsync(string tenantId, bool isReadOnly, CancellationToken cancellationToken = default) => throw new NotSupportedException();

        public Task ReassignTenantAsync(string tenantId, string expectedShard, string newShard, CancellationToken cancellationToken = default) => throw new NotSupportedException();

        public Task<bool> RemoveTenantAsync(string tenantId, CancellationToken cancellationToken = default) => throw new NotSupportedException();

        public void Dispose() => DisposeCount++;
    }
}
