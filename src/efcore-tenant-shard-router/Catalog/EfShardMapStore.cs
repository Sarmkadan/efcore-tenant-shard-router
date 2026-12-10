using Microsoft.EntityFrameworkCore;

namespace EfCoreTenantShardRouter.Catalog;

/// <summary>
/// Shard map store backed by a catalog database through EF Core. Every change bumps a single
/// version row guarded by an optimistic concurrency token, so concurrent writers cannot interleave.
/// </summary>
public sealed class EfShardMapStore : IShardMapStore, IDisposable
{
    private readonly DbContextOptions<ShardCatalogDbContext> _options;
    private readonly SemaphoreSlim _initGate = new(1, 1);
    private volatile bool _initialized;

    public EfShardMapStore(DbContextOptions<ShardCatalogDbContext> options)
    {
        _options = options ?? throw new ArgumentNullException(nameof(options));
    }

    public EfShardMapStore(string connectionString, Action<DbContextOptionsBuilder, string> configureProvider)
        : this(BuildOptions(connectionString, configureProvider))
    {
    }

    private static DbContextOptions<ShardCatalogDbContext> BuildOptions(string connectionString, Action<DbContextOptionsBuilder, string> configureProvider)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        ArgumentNullException.ThrowIfNull(configureProvider);
        var builder = new DbContextOptionsBuilder<ShardCatalogDbContext>();
        configureProvider(builder, connectionString);
        return builder.Options;
    }

    public void Dispose() => _initGate.Dispose();

    /// <summary>Creates the catalog schema if it does not exist yet.</summary>
    public async Task EnsureCreatedAsync(CancellationToken cancellationToken = default)
    {
        if (_initialized)
        {
            return;
        }

        await _initGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_initialized)
            {
                return;
            }

            await using var db = new ShardCatalogDbContext(_options);
            await db.Database.EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
            if (!await db.Versions.AnyAsync(cancellationToken).ConfigureAwait(false))
            {
                db.Versions.Add(new CatalogVersionRecord { Id = 1, Version = 0 });
                await db.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
            }

            _initialized = true;
        }
        finally
        {
            _initGate.Release();
        }
    }

    public async Task<ShardMap> GetMapAsync(CancellationToken cancellationToken = default)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        await using var db = new ShardCatalogDbContext(_options);
        await using var tx = await db.Database.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        var version = await db.Versions.AsNoTracking().Where(v => v.Id == 1).Select(v => v.Version).SingleAsync(cancellationToken).ConfigureAwait(false);
        var shards = await db.Shards.AsNoTracking().ToListAsync(cancellationToken).ConfigureAwait(false);
        var tenants = await db.Tenants.AsNoTracking().ToListAsync(cancellationToken).ConfigureAwait(false);
        await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
        return new ShardMap(
            version,
            shards.Select(s => new ShardInfo(s.Name, s.ConnectionString)),
            tenants.Select(t => new TenantAssignment(t.TenantId, t.ShardName, t.IsReadOnly, t.Version)));
    }

    public Task AddShardAsync(ShardInfo shard, CancellationToken cancellationToken = default)
    {
        ShardMapValidation.ValidateShard(shard);
        return MutateAsync(async (db, _) =>
        {
            var existing = await db.Shards.FindAsync([shard.Name], cancellationToken).ConfigureAwait(false);
            if (existing is null)
            {
                db.Shards.Add(new ShardRecord { Name = shard.Name, ConnectionString = shard.ConnectionString });
            }
            else
            {
                existing.ConnectionString = shard.ConnectionString;
            }
        }, cancellationToken);
    }

    public Task AssignTenantAsync(string tenantId, string shardName, CancellationToken cancellationToken = default)
    {
        ShardMapValidation.ValidateId(tenantId, nameof(tenantId));
        return MutateAsync(async (db, version) =>
        {
            await RequireShardAsync(db, shardName, cancellationToken).ConfigureAwait(false);
            if (await db.Tenants.AnyAsync(t => t.TenantId == tenantId, cancellationToken).ConfigureAwait(false))
            {
                throw new ShardMapConcurrencyException($"Tenant '{tenantId}' is already assigned.");
            }

            db.Tenants.Add(new TenantAssignmentRecord { TenantId = tenantId, ShardName = shardName, Version = version });
        }, cancellationToken);
    }

    public Task SetTenantReadOnlyAsync(string tenantId, bool isReadOnly, CancellationToken cancellationToken = default) =>
        MutateAsync(async (db, version) =>
        {
            var tenant = await RequireTenantAsync(db, tenantId, cancellationToken).ConfigureAwait(false);
            tenant.IsReadOnly = isReadOnly;
            tenant.Version = version;
        }, cancellationToken);

    public Task ReassignTenantAsync(string tenantId, string expectedShard, string newShard, CancellationToken cancellationToken = default) =>
        MutateAsync(async (db, version) =>
        {
            var tenant = await RequireTenantAsync(db, tenantId, cancellationToken).ConfigureAwait(false);
            await RequireShardAsync(db, newShard, cancellationToken).ConfigureAwait(false);
            if (tenant.ShardName != expectedShard)
            {
                throw new ShardMapConcurrencyException(
                    $"Tenant '{tenantId}' is on shard '{tenant.ShardName}', expected '{expectedShard}'.");
            }

            tenant.ShardName = newShard;
            tenant.Version = version;
        }, cancellationToken);

    public async Task<bool> RemoveTenantAsync(string tenantId, CancellationToken cancellationToken = default)
    {
        var removed = false;
        await MutateAsync(async (db, _) =>
        {
            var tenant = await db.Tenants.FindAsync([tenantId], cancellationToken).ConfigureAwait(false);
            if (tenant is not null)
            {
                db.Tenants.Remove(tenant);
                removed = true;
            }
        }, cancellationToken).ConfigureAwait(false);
        return removed;
    }

    private async Task MutateAsync(Func<ShardCatalogDbContext, long, Task> change, CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        await using var db = new ShardCatalogDbContext(_options);
        await using var tx = await db.Database.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        var versionRow = await db.Versions.SingleAsync(v => v.Id == 1, cancellationToken).ConfigureAwait(false);
        versionRow.Version++;
        await change(db, versionRow.Version).ConfigureAwait(false);
        try
        {
            await db.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (DbUpdateConcurrencyException ex)
        {
            throw new ShardMapConcurrencyException("The shard map was modified concurrently; retry the operation. " + ex.Message);
        }

        await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
    }

    private static async Task RequireShardAsync(ShardCatalogDbContext db, string shardName, CancellationToken ct)
    {
        if (!await db.Shards.AnyAsync(s => s.Name == shardName, ct).ConfigureAwait(false))
        {
            throw new UnknownShardException(shardName);
        }
    }

    private static async Task<TenantAssignmentRecord> RequireTenantAsync(ShardCatalogDbContext db, string tenantId, CancellationToken ct) =>
        await db.Tenants.FindAsync([tenantId], ct).ConfigureAwait(false) ?? throw new TenantNotAssignedException(tenantId);
}
