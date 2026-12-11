using EfCoreTenantShardRouter.Catalog;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace EfCoreTenantShardRouter.Tests;

/// <summary>A set of SQLite files acting as shards plus an optional catalog file.</summary>
public sealed class ShardEnvironment : IDisposable
{
    private readonly ServiceProvider _provider;

    private ShardEnvironment(string directory, ServiceProvider provider)
    {
        Directory = directory;
        _provider = provider;
    }

    public string Directory { get; }

    public IServiceProvider Services => _provider;

    public IShardMapStore Store => Services.GetRequiredService<IShardMapStore>();

    public ShardedDbContextFactory<AppDb> Factory => Services.GetRequiredService<ShardedDbContextFactory<AppDb>>();

    public TenantMoveJob<AppDb> Mover => Services.GetRequiredService<TenantMoveJob<AppDb>>();

    public FanOutQuery<AppDb> FanOut => Services.GetRequiredService<FanOutQuery<AppDb>>();

    public static string NewDirectory()
    {
        var dir = Path.Combine(Path.GetTempPath(), "shard-router-tests", Guid.NewGuid().ToString("N"));
        System.IO.Directory.CreateDirectory(dir);
        return dir;
    }

    public static string FileConnection(string dir, string name) => $"Data Source={Path.Combine(dir, name + ".db")}";

    public static async Task<ShardEnvironment> CreateAsync(
        int shardCount = 3,
        bool efCatalog = false,
        Action<TenantShardsOptions>? extra = null,
        Func<IShardMapStore, IShardMapStore>? wrapStore = null)
    {
        var dir = NewDirectory();
        var services = new ServiceCollection();
        services.AddTenantShards<AppDb>(o =>
        {
            o.UseProvider((b, cs) => b.UseSqlite(cs)).ShardKey<ITenantOwned>(e => e.TenantId);
            if (efCatalog)
            {
                o.Catalog(FileConnection(dir, "catalog"));
            }
            else
            {
                IShardMapStore store = new InMemoryShardMapStore();
                o.UseStore(wrapStore is null ? store : wrapStore(store));
            }

            extra?.Invoke(o);
        });
        var env = new ShardEnvironment(dir, services.BuildServiceProvider());
        for (var i = 1; i <= shardCount; i++)
        {
            await env.Store.AddShardAsync(new ShardInfo($"shard{i}", FileConnection(dir, $"shard{i}")));
        }

        await env.Services.GetRequiredService<ShardMigrator<AppDb>>().EnsureCreatedAllAsync();
        return env;
    }

    public async Task SeedTenantAsync(string tenantId, string shard, int customers = 2, int ordersPerCustomer = 2, int linesPerOrder = 3)
    {
        await Store.AssignTenantAsync(tenantId, shard);
        await using var db = await Factory.CreateForTenantAsync(tenantId);
        for (var c = 0; c < customers; c++)
        {
            var customer = new Customer { TenantId = tenantId, Name = $"{tenantId}-customer-{c}", CountryCode = c % 2 == 0 ? "DE" : "BG" };
            for (var o = 0; o < ordersPerCustomer; o++)
            {
                var order = new Order
                {
                    TenantId = tenantId,
                    Total = 10.25m * (o + 1),
                    PlacedAt = new DateTime(2026, 1, 1, 12, 0, 0, DateTimeKind.Utc).AddDays(o),
                    Attachment = o == 0 ? [1, 2, 3] : null,
                };
                for (var l = 0; l < linesPerOrder; l++)
                {
                    order.Lines.Add(new OrderLine { TenantId = tenantId, Sku = $"PINSA-{l}", Quantity = l + 1, Note = l == 0 ? null : "extra" });
                }

                customer.Orders.Add(order);
            }

            db.Customers.Add(customer);
        }

        await db.SaveChangesAsync();
    }

    public async Task<int> CountRowsAsync(string shard, string tenantId)
    {
        await using var db = await Factory.CreateForShardAsync(shard);
        return await db.Customers.CountAsync(c => c.TenantId == tenantId)
             + await db.Orders.CountAsync(o => o.TenantId == tenantId)
             + await db.OrderLines.CountAsync(l => l.TenantId == tenantId);
    }

    public void Dispose()
    {
        _provider.Dispose();
        SqliteConnection.ClearAllPools();
        try
        {
            System.IO.Directory.Delete(Directory, recursive: true);
        }
        catch (IOException)
        {
        }
    }
}
