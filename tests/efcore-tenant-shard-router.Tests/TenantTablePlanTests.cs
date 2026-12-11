using Microsoft.EntityFrameworkCore;

namespace EfCoreTenantShardRouter.Tests;

public sealed class TenantTablePlanTests
{
    private static readonly ShardKeyDescriptor Key = ShardKeyDescriptor.Create<ITenantOwned>(e => e.TenantId);

    private static readonly string[] AppDbOrder = ["Customers", "Orders", "OrderLines"];

    private static readonly string[] IndependentOrder = ["Alpha", "Zebra", "beta"];

    private static readonly string[] CompositeKeyColumns = ["\"TenantId\"", "\"Number\""];

    private static readonly string[] CustomerColumns = ["\"CountryCode\"", "\"Id\"", "\"Name\"", "\"TenantId\""];

    private static readonly string[] OnlyCustomers = ["Customers"];

    private static DbContextOptions<T> Options<T>() where T : DbContext =>
        new DbContextOptionsBuilder<T>().UseSqlite("Data Source=:memory:").Options;

    [Fact]
    public void AppDbPlanIsCustomersOrdersOrderLines()
    {
        using var db = new AppDb(Options<AppDb>());

        var tables = TenantTablePlan.Build(db, Key);

        Assert.Equal(AppDbOrder, tables.Select(t => t.DisplayName));
        Assert.DoesNotContain(tables, t => t.DisplayName == "Countries");
    }

    [Fact]
    public void IndependentTablesAreOrderedByOrdinalName()
    {
        using var db = new IndependentDb(Options<IndependentDb>());

        var tables = TenantTablePlan.Build(db, Key);

        Assert.Equal(IndependentOrder, tables.Select(t => t.DisplayName));
    }

    [Fact]
    public void CycleBetweenTwoTablesIsReported()
    {
        using var db = new CycleDb(Options<CycleDb>());

        var ex = Assert.Throws<TenantMoveException>(() => TenantTablePlan.Build(db, Key));

        Assert.Contains("cycle", ex.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("CycleA", ex.Message, StringComparison.Ordinal);
        Assert.Contains("CycleB", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void SelfReferenceAloneIsNotACycle()
    {
        using var db = new CategoryDb(Options<CategoryDb>());

        var tables = TenantTablePlan.Build(db, Key);

        var table = Assert.Single(tables);
        Assert.Equal("Categories", table.DisplayName);
    }

    [Fact]
    public void CompositePrimaryKeyDefinesOrderColumns()
    {
        using var db = new InvoiceDb(Options<InvoiceDb>());

        var table = Assert.Single(TenantTablePlan.Build(db, Key));

        Assert.Equal(CompositeKeyColumns, table.QuotedOrderColumns);
    }

    [Fact]
    public void ColumnsAreQuotedAndSortedOrdinally()
    {
        using var db = new AppDb(Options<AppDb>());

        var customers = TenantTablePlan.Build(db, Key).Single(t => t.DisplayName == "Customers");

        Assert.Equal(CustomerColumns, customers.QuotedColumns);
        Assert.Equal("\"TenantId\"", customers.QuotedTenantColumn);
    }

    [Fact]
    public void PropertyNamedTenantIdWithoutMarkerIsNotOwned()
    {
        using var db = new LegacyDb(Options<LegacyDb>());

        var tables = TenantTablePlan.Build(db, Key);

        Assert.Equal(OnlyCustomers, tables.Select(t => t.DisplayName));
    }

    [Fact]
    public void TablePerHierarchyAppearsOnce()
    {
        using var db = new VehicleDb(Options<VehicleDb>());

        var table = Assert.Single(TenantTablePlan.Build(db, Key));

        Assert.Equal("Vehicles", table.DisplayName);
        Assert.Contains("\"Discriminator\"", table.QuotedColumns);
    }

    [Fact]
    public void RenamedTenantColumnIsUsed()
    {
        using var db = new TicketDb(Options<TicketDb>());

        var table = Assert.Single(TenantTablePlan.Build(db, Key));

        Assert.Equal("\"tenant_key\"", table.QuotedTenantColumn);
        Assert.Contains("\"tenant_key\"", table.QuotedColumns);
    }

    [Fact]
    public void DependentWithoutKeyMessageNamesBothTables()
    {
        using var db = new BrokenDb(Options<BrokenDb>());

        var ex = Assert.Throws<TenantMoveException>(() => TenantTablePlan.Build(db, Key));

        Assert.Contains("Tags", ex.Message, StringComparison.Ordinal);
        Assert.Contains("Customers", ex.Message, StringComparison.Ordinal);
    }

    private sealed class ZebraRow : ITenantOwned
    {
        public Guid Id { get; set; }

        public string TenantId { get; set; } = "";
    }

    private sealed class AlphaRow : ITenantOwned
    {
        public Guid Id { get; set; }

        public string TenantId { get; set; } = "";
    }

    private sealed class BetaRow : ITenantOwned
    {
        public Guid Id { get; set; }

        public string TenantId { get; set; } = "";
    }

    private sealed class IndependentDb(DbContextOptions<IndependentDb> options) : DbContext(options)
    {
        public DbSet<ZebraRow> Zebras => Set<ZebraRow>();

        public DbSet<AlphaRow> Alphas => Set<AlphaRow>();

        public DbSet<BetaRow> Betas => Set<BetaRow>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<ZebraRow>(e => { e.HasKey(r => r.Id); e.ToTable("Zebra"); });
            modelBuilder.Entity<AlphaRow>(e => { e.HasKey(r => r.Id); e.ToTable("Alpha"); });
            modelBuilder.Entity<BetaRow>(e => { e.HasKey(r => r.Id); e.ToTable("beta"); });
        }
    }

    private sealed class CycleA : ITenantOwned
    {
        public Guid Id { get; set; }

        public string TenantId { get; set; } = "";

        public Guid? BId { get; set; }
    }

    private sealed class CycleB : ITenantOwned
    {
        public Guid Id { get; set; }

        public string TenantId { get; set; } = "";

        public Guid? AId { get; set; }
    }

    private sealed class CycleDb(DbContextOptions<CycleDb> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<CycleA>().HasOne<CycleB>().WithMany().HasForeignKey(a => a.BId).OnDelete(DeleteBehavior.Restrict);
            modelBuilder.Entity<CycleB>().HasOne<CycleA>().WithMany().HasForeignKey(b => b.AId).OnDelete(DeleteBehavior.Restrict);
        }
    }

    private sealed class Category : ITenantOwned
    {
        public Guid Id { get; set; }

        public string TenantId { get; set; } = "";

        public Guid? ParentId { get; set; }
    }

    private sealed class CategoryDb(DbContextOptions<CategoryDb> options) : DbContext(options)
    {
        public DbSet<Category> Categories => Set<Category>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<Category>().HasOne<Category>().WithMany().HasForeignKey(c => c.ParentId);
        }
    }

    private sealed class Invoice : ITenantOwned
    {
        public string TenantId { get; set; } = "";

        public int Number { get; set; }

        public string Memo { get; set; } = "";
    }

    private sealed class InvoiceDb(DbContextOptions<InvoiceDb> options) : DbContext(options)
    {
        public DbSet<Invoice> Invoices => Set<Invoice>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<Invoice>().HasKey(e => new { e.TenantId, e.Number });
        }
    }

    private sealed class LegacyNote
    {
        public Guid Id { get; set; }

        public string TenantId { get; set; } = "";
    }

    private sealed class LegacyDb(DbContextOptions<LegacyDb> options) : DbContext(options)
    {
        public DbSet<Customer> Customers => Set<Customer>();

        public DbSet<LegacyNote> LegacyNotes => Set<LegacyNote>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<Customer>().Ignore(c => c.Orders);
            modelBuilder.Entity<LegacyNote>().HasKey(n => n.Id);
        }
    }

    private abstract class Vehicle : ITenantOwned
    {
        public Guid Id { get; set; }

        public string TenantId { get; set; } = "";
    }

    private sealed class Car : Vehicle
    {
        public int Doors { get; set; }
    }

    private sealed class Bike : Vehicle
    {
        public bool HasCarrier { get; set; }
    }

    private sealed class VehicleDb(DbContextOptions<VehicleDb> options) : DbContext(options)
    {
        public DbSet<Car> Cars => Set<Car>();

        public DbSet<Bike> Bikes => Set<Bike>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<Vehicle>().ToTable("Vehicles");
        }
    }

    private sealed class Ticket : ITenantOwned
    {
        public Guid Id { get; set; }

        public string TenantId { get; set; } = "";
    }

    private sealed class TicketDb(DbContextOptions<TicketDb> options) : DbContext(options)
    {
        public DbSet<Ticket> Tickets => Set<Ticket>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<Ticket>().Property(e => e.TenantId).HasColumnName("tenant_key");
        }
    }
}
