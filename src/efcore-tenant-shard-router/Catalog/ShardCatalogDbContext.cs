using Microsoft.EntityFrameworkCore;

namespace EfCoreTenantShardRouter.Catalog;

/// <summary>
/// EF Core model of the catalog database that stores the shard map.
/// </summary>
public sealed class ShardCatalogDbContext(DbContextOptions<ShardCatalogDbContext> options) : DbContext(options)
{
    public DbSet<ShardRecord> Shards => Set<ShardRecord>();

    public DbSet<TenantAssignmentRecord> Tenants => Set<TenantAssignmentRecord>();

    public DbSet<CatalogVersionRecord> Versions => Set<CatalogVersionRecord>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<ShardRecord>(b =>
        {
            b.ToTable("shard_map_shards");
            b.HasKey(s => s.Name);
            b.Property(s => s.Name).HasMaxLength(ShardMapValidation.MaxIdLength);
            b.Property(s => s.ConnectionString).IsRequired();
        });

        modelBuilder.Entity<TenantAssignmentRecord>(b =>
        {
            b.ToTable("shard_map_tenants");
            b.HasKey(t => t.TenantId);
            b.Property(t => t.TenantId).HasMaxLength(ShardMapValidation.MaxIdLength);
            b.Property(t => t.ShardName).HasMaxLength(ShardMapValidation.MaxIdLength).IsRequired();
            b.HasIndex(t => t.ShardName);
            b.HasOne<ShardRecord>().WithMany().HasForeignKey(t => t.ShardName).OnDelete(DeleteBehavior.Restrict);
        });

        modelBuilder.Entity<CatalogVersionRecord>(b =>
        {
            b.ToTable("shard_map_version");
            b.HasKey(v => v.Id);
            b.Property(v => v.Id).ValueGeneratedNever();
            b.Property(v => v.Version).IsConcurrencyToken();
        });
    }
}

public sealed class ShardRecord
{
    public string Name { get; set; } = "";

    public string ConnectionString { get; set; } = "";
}

public sealed class TenantAssignmentRecord
{
    public string TenantId { get; set; } = "";

    public string ShardName { get; set; } = "";

    public bool IsReadOnly { get; set; }

    public long Version { get; set; }
}

public sealed class CatalogVersionRecord
{
    public int Id { get; set; }

    public long Version { get; set; }
}
