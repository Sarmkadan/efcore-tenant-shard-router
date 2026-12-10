using EfCoreTenantShardRouter.Catalog;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;

namespace EfCoreTenantShardRouter.Tests;

public sealed class ComputedColumnMoveTests
{
    [Fact]
    public async Task MoveSucceedsWithStoredComputedColumn()
    {
        var dir = ShardEnvironment.NewDirectory();
        try
        {
            var (store, key, factory) = await CreateShardsAsync(dir);
            await using (var db = await factory.CreateForTenantAsync("t"))
            {
                for (var quantity = 1; quantity <= 5; quantity++)
                {
                    db.Invoices.Add(new Invoice { TenantId = "t", Quantity = quantity });
                }

                await db.SaveChangesAsync();
            }

            var result = await new TenantMoveJob<ComputedDb>(factory, key).MoveAsync("t", "b");

            Assert.Equal(5, result.TotalRows);
            await using (var source = await factory.CreateForShardAsync("a"))
            {
                Assert.Equal(0, await source.Invoices.CountAsync());
            }

            await using var target = await factory.CreateForShardAsync("b");
            var expected = new[] { 2, 4, 6, 8, 10 };
            Assert.Equal(expected, await target.Invoices.OrderBy(i => i.Quantity).Select(i => i.Doubled).ToListAsync());
            Assert.Equal("b", (await store.GetMapAsync()).GetShardForTenant("t").Name);
        }
        finally
        {
            SqliteConnection.ClearAllPools();
            Directory.Delete(dir, recursive: true);
        }
    }

    [Fact]
    public void PlanExcludesComputedColumns()
    {
        using var db = new ComputedDb(new DbContextOptionsBuilder<ComputedDb>().UseSqlite("Data Source=:memory:").Options);
        var key = ShardKeyDescriptor.Create<ITenantOwned>(e => e.TenantId);

        var tables = TenantTablePlan.Build(db, key);

        var table = Assert.Single(tables);
        Assert.Contains("\"Quantity\"", table.QuotedColumns);
        Assert.DoesNotContain("\"Doubled\"", table.QuotedColumns);
    }

    [Fact]
    public void ComputedShardKeyColumnIsRefused()
    {
        using var db = new ComputedTenantDb(new DbContextOptionsBuilder<ComputedTenantDb>().UseSqlite("Data Source=:memory:").Options);
        var key = ShardKeyDescriptor.Create<ITenantOwned>(e => e.TenantId);

        var ex = Assert.Throws<TenantMoveException>(() => TenantTablePlan.Build(db, key));

        Assert.Contains("TenantId", ex.Message, StringComparison.Ordinal);
        Assert.Contains("Receipts", ex.Message, StringComparison.Ordinal);
    }

    private static async Task<(IShardMapStore Store, ShardKeyDescriptor Key, ShardedDbContextFactory<ComputedDb> Factory)> CreateShardsAsync(string dir)
    {
        var store = new InMemoryShardMapStore();
        await store.AddShardAsync(new ShardInfo("a", ShardEnvironment.FileConnection(dir, "a")));
        await store.AddShardAsync(new ShardInfo("b", ShardEnvironment.FileConnection(dir, "b")));
        await store.AssignTenantAsync("t", "a");
        var key = ShardKeyDescriptor.Create<ITenantOwned>(e => e.TenantId);
        var factory = new ShardedDbContextFactory<ComputedDb>(store, new ReadOnlyTenantInterceptor(store, key), (b, cs) => b.UseSqlite(cs));
        await new ShardMigrator<ComputedDb>(factory).EnsureCreatedAllAsync();
        return (store, key, factory);
    }

    public sealed class Invoice : ITenantOwned
    {
        public Guid Id { get; set; } = Guid.NewGuid();

        public string TenantId { get; set; } = "";

        public int Quantity { get; set; }

        public int Doubled { get; set; }
    }

    public sealed class ComputedDb(DbContextOptions<ComputedDb> options) : DbContext(options)
    {
        public DbSet<Invoice> Invoices => Set<Invoice>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<Invoice>().Property(i => i.Doubled).HasComputedColumnSql("\"Quantity\" * 2", stored: true);
        }
    }

    public sealed class Receipt : ITenantOwned
    {
        public Guid Id { get; set; } = Guid.NewGuid();

        public string TenantId { get; set; } = "";

        public string Code { get; set; } = "";
    }

    public sealed class ComputedTenantDb(DbContextOptions<ComputedTenantDb> options) : DbContext(options)
    {
        public DbSet<Receipt> Receipts => Set<Receipt>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<Receipt>().Property(r => r.TenantId).HasComputedColumnSql("upper(\"Code\")", stored: true);
        }
    }
}
