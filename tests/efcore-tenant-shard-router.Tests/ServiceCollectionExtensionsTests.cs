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

    [Theory]
    [InlineData(0, 128, 500)]
    [InlineData(4, 0, 500)]
    [InlineData(4, 128, -1)]
    public void NonPositiveNumericOptionsFailFast(int fanOutParallelism, int poolSizePerShard, int moveBatchSize)
    {
        var services = new ServiceCollection();
        var ex = Assert.Throws<InvalidOperationException>(() => services.AddTenantShards<AppDb>(o =>
        {
            o.UseProvider((b, cs) => b.UseSqlite(cs)).UseStore(new InMemoryShardMapStore()).ShardKey<ITenantOwned>(e => e.TenantId);
            o.FanOutParallelism = fanOutParallelism;
            o.PoolSizePerShard = poolSizePerShard;
            o.MoveBatchSize = moveBatchSize;
        }));
        Assert.Equal("FanOutParallelism, PoolSizePerShard and MoveBatchSize must be positive.", ex.Message);
    }

    [Fact]
    public void LastStoreChoiceWins()
    {
        var explicitStore = new InMemoryShardMapStore();
        var catalogThenStore = new ServiceCollection();
        catalogThenStore.AddTenantShards<AppDb>(o => o
            .UseProvider((b, cs) => b.UseSqlite(cs))
            .Catalog("Data Source=unused-catalog.db")
            .UseStore(explicitStore)
            .ShardKey<ITenantOwned>(e => e.TenantId));
        using (var sp = catalogThenStore.BuildServiceProvider())
        {
            Assert.Same(explicitStore, sp.GetRequiredService<IShardMapStore>());
        }

        var storeThenCatalog = new ServiceCollection();
        storeThenCatalog.AddTenantShards<AppDb>(o => o
            .UseProvider((b, cs) => b.UseSqlite(cs))
            .UseStore(new InMemoryShardMapStore())
            .Catalog("Data Source=unused-catalog.db")
            .ShardKey<ITenantOwned>(e => e.TenantId));
        using var sp2 = storeThenCatalog.BuildServiceProvider();
        Assert.IsType<EfShardMapStore>(sp2.GetRequiredService<IShardMapStore>());
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    public void CatalogRejectsBlankConnectionString(string? connectionString)
    {
        var options = new TenantShardsOptions();

        Assert.ThrowsAny<ArgumentException>(() => options.Catalog(connectionString!));
    }

    [Fact]
    public void UseStoreRejectsNull()
    {
        var options = new TenantShardsOptions();

        Assert.Throws<ArgumentNullException>(() => options.UseStore(null!));
    }

    [Fact]
    public void ServicesAreSingletons()
    {
        var services = new ServiceCollection();
        services.AddTenantShards<AppDb>(o => o
            .UseProvider((b, cs) => b.UseSqlite(cs))
            .UseStore(new InMemoryShardMapStore())
            .ShardKey<ITenantOwned>(e => e.TenantId));
        using var sp = services.BuildServiceProvider();

        Assert.Same(sp.GetRequiredService<TenantShardsOptions>(), sp.GetRequiredService<TenantShardsOptions>());
        Assert.Same(sp.GetRequiredService<IShardMapStore>(), sp.GetRequiredService<IShardMapStore>());
        Assert.Same(sp.GetRequiredService<ShardKeyDescriptor>(), sp.GetRequiredService<ShardKeyDescriptor>());
        Assert.Same(sp.GetRequiredService<ReadOnlyTenantInterceptor>(), sp.GetRequiredService<ReadOnlyTenantInterceptor>());
        Assert.Same(sp.GetRequiredService<ShardedDbContextFactory<AppDb>>(), sp.GetRequiredService<ShardedDbContextFactory<AppDb>>());
        Assert.Same(sp.GetRequiredService<TenantMoveJob<AppDb>>(), sp.GetRequiredService<TenantMoveJob<AppDb>>());
        Assert.Same(sp.GetRequiredService<FanOutQuery<AppDb>>(), sp.GetRequiredService<FanOutQuery<AppDb>>());
        Assert.Same(sp.GetRequiredService<ShardMigrator<AppDb>>(), sp.GetRequiredService<ShardMigrator<AppDb>>());
    }

    [Fact]
    public async Task OptionValuesFlowToServices()
    {
        using var env = await ShardEnvironment.CreateAsync(extra: o => o.MoveBatchSize = 7);
        // 2 customers, 6 orders and 12 order lines. Each table is copied in batches of 7 rows, so OrderLines reports a
        // mid-table batch at 7 rows (15 overall, after the 8 rows of the earlier tables) and the final count at 12 (20 overall).
        await env.SeedTenantAsync("acme", "shard1", customers: 2, ordersPerCustomer: 3, linesPerOrder: 2);
        var progress = new ProgressCollector();

        await env.Mover.MoveAsync("acme", "shard2", progress);

        var lineReports = progress.Items
            .Where(p => p.Phase == TenantMovePhase.Copying && p.Table == "OrderLines")
            .Select(p => p.RowsCopied)
            .ToList();
        Assert.Equal([15, 20], lineReports);
    }

    [Fact]
    public async Task FanOutParallelismDefaultIsUsed()
    {
        using var env = await ShardEnvironment.CreateAsync(shardCount: 4, extra: o => o.FanOutParallelism = 1);
        var gate = new object();
        var current = 0;
        var peak = 0;

        await env.FanOut.RunAsync(async (_, ct) =>
        {
            lock (gate)
            {
                current++;
                peak = Math.Max(peak, current);
            }

            try
            {
                await Task.Delay(20, ct);
                return 0;
            }
            finally
            {
                lock (gate)
                {
                    current--;
                }
            }
        });

        Assert.Equal(1, peak);
    }

    [Fact]
    public async Task ConfigureContextAppliesToCatalogFreeStore()
    {
        var configured = 0;
        // The shard's options are built once and cached, and the migrator in CreateAsync builds them, so the callback
        // has already run for shard1 by the time the environment is returned.
        using var env = await ShardEnvironment.CreateAsync(
            shardCount: 1,
            extra: o => o.ConfigureContext(_ => Interlocked.Increment(ref configured)));

        Assert.True(Volatile.Read(ref configured) > 0);
        await using (var db = await env.Factory.CreateForShardAsync("shard1"))
        {
            Assert.NotNull(db);
        }
    }

    private sealed class ProgressCollector : IProgress<TenantMoveProgress>
    {
        public List<TenantMoveProgress> Items { get; } = [];

        public void Report(TenantMoveProgress value)
        {
            lock (Items)
            {
                Items.Add(value);
            }
        }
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
