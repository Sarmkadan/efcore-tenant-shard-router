using System.Globalization;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;

namespace EfCoreTenantShardRouter.Tests;

// End-to-end tenant moves whose table names, column names and tenant ids would break hand-built SQL
// if they were not quoted or passed as parameters.
public sealed class HostileNamesMoveTests
{
    private const string Block16 = "0123456789abcdef";
    private const string Long128 = Block16 + Block16 + Block16 + Block16 + Block16 + Block16 + Block16 + Block16;
    private static readonly string[] ExpectedTables = ["order", "ledger entries; DROP TABLE x"];

    public sealed class Account : ITenantOwned
    {
        public Guid Id { get; set; } = Guid.NewGuid();

        public string TenantId { get; set; } = "";

        public string Name { get; set; } = "";
    }

    public sealed class Entry : ITenantOwned
    {
        public Guid Id { get; set; } = Guid.NewGuid();

        public string TenantId { get; set; } = "";

        public Guid AccountId { get; set; }

        public string Text { get; set; } = "";
    }

    public sealed class HostileDb(DbContextOptions<HostileDb> options) : DbContext(options)
    {
        public DbSet<Account> Accounts => Set<Account>();

        public DbSet<Entry> Entries => Set<Entry>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<Account>(b =>
            {
                b.ToTable("order");
                b.HasKey(a => a.Id);
                b.Property(a => a.Name).HasColumnName("select");
                b.HasIndex(a => a.TenantId);
            });
            modelBuilder.Entity<Entry>(b =>
            {
                b.ToTable("ledger entries; DROP TABLE x");
                b.HasKey(e => e.Id);
                b.Property(e => e.Text).HasColumnName("we\"ird col");
                b.Property(e => e.TenantId).HasColumnName("tenant id");
                b.HasOne<Account>().WithMany().HasForeignKey(e => e.AccountId);
                b.HasIndex(e => e.TenantId);
            });
        }
    }

    public sealed record AccountRow(Guid Id, string TenantId, string Name);

    public sealed record EntryRow(Guid Id, string TenantId, Guid AccountId, string Text);

    private sealed class Harness : IDisposable
    {
        private readonly string _dir = ShardEnvironment.NewDirectory();

        private Harness()
        {
            Store = new InMemoryShardMapStore();
            Key = ShardKeyDescriptor.Create<ITenantOwned>(e => e.TenantId);
            Factory = new ShardedDbContextFactory<HostileDb>(Store, new ReadOnlyTenantInterceptor(Store, Key), (b, cs) => b.UseSqlite(cs));
            // SQLite's default BINARY collation compares tenant ids case-sensitively, so 'UPPER' and 'upper' are distinct tenants.
            Mover = new TenantMoveJob<HostileDb>(Factory, Key, tenantColumnIsCaseSensitive: true);
        }

        public InMemoryShardMapStore Store { get; }

        public ShardKeyDescriptor Key { get; }

        public ShardedDbContextFactory<HostileDb> Factory { get; }

        public TenantMoveJob<HostileDb> Mover { get; }

        public static async Task<Harness> CreateAsync()
        {
            var harness = new Harness();
            try
            {
                await harness.Store.AddShardAsync(new ShardInfo("a", ShardEnvironment.FileConnection(harness._dir, "a")));
                await harness.Store.AddShardAsync(new ShardInfo("b", ShardEnvironment.FileConnection(harness._dir, "b")));
                await new ShardMigrator<HostileDb>(harness.Factory).EnsureCreatedAllAsync();
                return harness;
            }
            catch
            {
                harness.Dispose();
                throw;
            }
        }

        public async Task SeedAsync(string tenant, string shard)
        {
            await Store.AssignTenantAsync(tenant, shard);
            await using var db = await Factory.CreateForTenantAsync(tenant);
            for (var i = 0; i < 3; i++)
            {
                var account = new Account { TenantId = tenant, Name = $"{tenant}-account-{i}" };
                db.Accounts.Add(account);
                for (var j = 0; j < 2; j++)
                {
                    db.Entries.Add(new Entry
                    {
                        TenantId = tenant,
                        AccountId = account.Id,
                        Text = $"{tenant}-entry-{i}-{j} \"quoted\" ; --",
                    });
                }
            }

            await db.SaveChangesAsync();
        }

        public async Task<int> CountAsync(string shard, string tenant)
        {
            await using var db = await Factory.CreateForShardAsync(shard);
            return await db.Accounts.CountAsync(a => a.TenantId == tenant)
                 + await db.Entries.CountAsync(e => e.TenantId == tenant);
        }

        public async Task<(List<AccountRow> Accounts, List<EntryRow> Entries)> SnapshotAsync(string shard, string tenant)
        {
            await using var db = await Factory.CreateForShardAsync(shard);
            var accounts = await db.Accounts
                .Where(a => a.TenantId == tenant)
                .OrderBy(a => a.Id)
                .Select(a => new AccountRow(a.Id, a.TenantId, a.Name))
                .ToListAsync();
            var entries = await db.Entries
                .Where(e => e.TenantId == tenant)
                .OrderBy(e => e.Id)
                .Select(e => new EntryRow(e.Id, e.TenantId, e.AccountId, e.Text))
                .ToListAsync();
            return (accounts, entries);
        }

        public async Task<SqliteConnection> OpenShardAsync(string shard)
        {
            var conn = new SqliteConnection(ShardEnvironment.FileConnection(_dir, shard));
            await conn.OpenAsync();
            return conn;
        }

        public async Task<long> ScalarAsync(string shard, string sql)
        {
            await using var conn = await OpenShardAsync(shard);
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = sql;
            return Convert.ToInt64(await cmd.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
        }

        public void Dispose()
        {
            Factory.Dispose();
            SqliteConnection.ClearAllPools();
            Directory.Delete(_dir, recursive: true);
        }
    }

    [Fact]
    public async Task MoveWorksWithReservedAndQuotedIdentifiers()
    {
        using var h = await Harness.CreateAsync();
        await h.SeedAsync("t", "a");
        var before = await h.SnapshotAsync("a", "t");

        var result = await h.Mover.MoveAsync("t", "b");

        Assert.Equal(9, result.TotalRows);
        Assert.Equal(ExpectedTables, result.Tables.Select(t => t.Table));
        var after = await h.SnapshotAsync("b", "t");
        Assert.Equal(before.Accounts, after.Accounts);
        Assert.Equal(before.Entries, after.Entries);
        Assert.Equal(0, await h.CountAsync("a", "t"));
    }

    [Theory]
    [InlineData("o'brien")]
    [InlineData("x' OR '1'='1")]
    [InlineData("t\"; DROP TABLE \"order\"; --")]
    [InlineData("テナント-✓")]
    [InlineData("a%_b")]
    [InlineData("UPPER")]
    [InlineData(Long128)]
    public async Task HostileTenantIdMovesOnlyItsOwnRows(string tenant)
    {
        using var h = await Harness.CreateAsync();
        await h.SeedAsync(tenant, "a");
        await h.SeedAsync("bystander", "a");
        var others = new List<string> { "bystander" };
        if (tenant == "UPPER")
        {
            await h.SeedAsync("upper", "a");
            others.Add("upper");
        }

        var result = await h.Mover.MoveAsync(tenant, "b");

        Assert.Equal(9, result.TotalRows);
        Assert.Equal(9, await h.CountAsync("b", tenant));
        Assert.Equal(0, await h.CountAsync("a", tenant));
        foreach (var other in others)
        {
            Assert.Equal(9, await h.CountAsync("a", other));
            Assert.Equal(0, await h.CountAsync("b", other));
        }

        Assert.Equal(3 * others.Count, await h.ScalarAsync("a", "SELECT COUNT(*) FROM \"order\""));
        Assert.Equal(6 * others.Count, await h.ScalarAsync("a", "SELECT COUNT(*) FROM \"ledger entries; DROP TABLE x\""));
        Assert.Equal(3, await h.ScalarAsync("b", "SELECT COUNT(*) FROM \"order\""));
        Assert.Equal(6, await h.ScalarAsync("b", "SELECT COUNT(*) FROM \"ledger entries; DROP TABLE x\""));

        var map = await h.Store.GetMapAsync();
        Assert.Equal("b", map.GetShardForTenant(tenant).Name);
        Assert.False(map.IsTenantReadOnly(tenant));
    }

    [Fact]
    public async Task PurgeStyleDeleteDoesNotOverMatch()
    {
        using var h = await Harness.CreateAsync();
        await h.SeedAsync("x", "a");
        await h.SeedAsync("y", "a");
        await using var db = await h.Factory.CreateForShardAsync("a");
        var tables = TenantTablePlan.Build(db, h.Key);
        await using var conn = await h.OpenShardAsync("a");

        foreach (var table in tables)
        {
            Assert.True(await TenantRowCopier.CountAsync(conn, table, "x", default) > 0);
            Assert.Equal(0, await TenantRowCopier.CountAsync(conn, table, "%", default));
            Assert.Equal(0, await TenantRowCopier.CountAsync(conn, table, "' OR 1=1 --", default));
        }
    }

    [Fact]
    public async Task WildcardTenantIdsAreLiterals()
    {
        using var h = await Harness.CreateAsync();
        await h.SeedAsync("a_c", "a");
        await h.SeedAsync("abc", "a");

        var first = await h.Mover.MoveAsync("a_c", "b");

        Assert.Equal(9, first.TotalRows);
        Assert.Equal(0, await h.CountAsync("a", "a_c"));
        Assert.Equal(9, await h.CountAsync("b", "a_c"));
        Assert.Equal(9, await h.CountAsync("a", "abc"));
        Assert.Equal(0, await h.CountAsync("b", "abc"));

        var second = await h.Mover.MoveAsync("abc", "b");

        Assert.Equal(9, second.TotalRows);
        Assert.Equal(0, await h.CountAsync("a", "abc"));
        Assert.Equal(9, await h.CountAsync("b", "abc"));
        Assert.Equal(9, await h.CountAsync("b", "a_c"));
    }
}
