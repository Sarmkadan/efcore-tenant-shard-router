using Microsoft.EntityFrameworkCore;

namespace EfCoreTenantShardRouter.Tests;

public interface ITenantOwned
{
    string TenantId { get; }
}

public sealed class Country
{
    public string Code { get; set; } = "";

    public string Name { get; set; } = "";
}

public sealed class Customer : ITenantOwned
{
    public Guid Id { get; set; } = Guid.NewGuid();

    public string TenantId { get; set; } = "";

    public string Name { get; set; } = "";

    public string CountryCode { get; set; } = "DE";

    public List<Order> Orders { get; set; } = [];
}

public sealed class Order : ITenantOwned
{
    public Guid Id { get; set; } = Guid.NewGuid();

    public string TenantId { get; set; } = "";

    public Guid CustomerId { get; set; }

    public decimal Total { get; set; }

    public DateTime PlacedAt { get; set; }

    public byte[]? Attachment { get; set; }

    public List<OrderLine> Lines { get; set; } = [];
}

public sealed class OrderLine : ITenantOwned
{
    public Guid Id { get; set; } = Guid.NewGuid();

    public string TenantId { get; set; } = "";

    public Guid OrderId { get; set; }

    public string Sku { get; set; } = "";

    public int Quantity { get; set; }

    public string? Note { get; set; }
}

public sealed class AppDb(DbContextOptions<AppDb> options) : DbContext(options)
{
    public DbSet<Country> Countries => Set<Country>();

    public DbSet<Customer> Customers => Set<Customer>();

    public DbSet<Order> Orders => Set<Order>();

    public DbSet<OrderLine> OrderLines => Set<OrderLine>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<Country>().HasKey(c => c.Code);
        modelBuilder.Entity<Country>().HasData(
            new Country { Code = "DE", Name = "Germany" },
            new Country { Code = "BG", Name = "Bulgaria" });
        modelBuilder.Entity<Customer>().HasOne<Country>().WithMany().HasForeignKey(c => c.CountryCode);
        modelBuilder.Entity<Customer>().HasIndex(c => c.TenantId);
        modelBuilder.Entity<Order>().HasIndex(o => o.TenantId);
        modelBuilder.Entity<OrderLine>().HasIndex(l => l.TenantId);
    }
}

/// <summary>A model where a dependent table lacks the shard key and therefore cannot be moved.</summary>
public sealed class Tag
{
    public int Id { get; set; }

    public Guid CustomerId { get; set; }

    public string Label { get; set; } = "";
}

public sealed class BrokenDb(DbContextOptions<BrokenDb> options) : DbContext(options)
{
    public DbSet<Customer> Customers => Set<Customer>();

    public DbSet<Tag> Tags => Set<Tag>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Ignore<Order>();
        modelBuilder.Entity<Customer>().Ignore(c => c.Orders).Ignore(c => c.CountryCode);
        modelBuilder.Entity<Tag>().HasOne<Customer>().WithMany().HasForeignKey(t => t.CustomerId);
    }
}
