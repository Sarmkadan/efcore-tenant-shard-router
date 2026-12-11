using System.Data.Common;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Storage;

namespace EfCoreTenantShardRouter.Catalog;

/// <summary>
/// Shard map store backed by a catalog database through EF Core. Every change bumps a single
/// version row guarded by an optimistic concurrency token, so concurrent writers cannot interleave.
/// </summary>
public sealed class EfShardMapStore : IShardMapStore, IDisposable
{
    private static readonly string[] TransientMessageMarkers =
    [
        "database is locked",
        "database table is locked",
        "deadlock",
        "could not serialize",
        "serialization failure",
    ];

    private readonly DbContextOptions<ShardCatalogDbContext> _options;
    private readonly SemaphoreSlim _initGate = new(1, 1);
    private volatile bool _initialized;

    /// <summary>
    /// Retry policy for mutations that hit a transient conflict. Each attempt runs the whole mutation again in a
    /// fresh context. Semantic failures such as <see cref="UnknownShardException"/> are never retried.
    /// Defaults to <see cref="ShardMapRetryPolicy()"/>; must not be null.
    /// </summary>
    public ShardMapRetryPolicy RetryPolicy { get; init => field = value ?? throw new ArgumentNullException(nameof(value)); } = new();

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
            await CreateCatalogAsync(db, cancellationToken).ConfigureAwait(false);
            await SeedVersionAsync(db, _options, cancellationToken).ConfigureAwait(false);

            _initialized = true;
        }
        finally
        {
            _initGate.Release();
        }
    }

    private static async Task CreateCatalogAsync(ShardCatalogDbContext db, CancellationToken ct)
    {
        // EnsureCreated only creates tables in a database with no tables at all, so it cannot bootstrap a catalog
        // placed inside an existing admin or identity database. Create the database and the tables separately.
        var creator = db.GetService<IRelationalDatabaseCreator>();
        if (!await creator.ExistsAsync(ct).ConfigureAwait(false))
        {
            await creator.CreateAsync(ct).ConfigureAwait(false);
        }

        if (await CatalogTablesExistAsync(db, ct).ConfigureAwait(false))
        {
            return;
        }

        try
        {
            await creator.CreateTablesAsync(ct).ConfigureAwait(false);
        }
        catch (DbException)
        {
            // Another instance may have created the tables concurrently; accept that if the catalog is now complete.
            if (!await CatalogTablesExistAsync(db, ct).ConfigureAwait(false))
            {
                throw;
            }
        }
    }

    private static async Task SeedVersionAsync(ShardCatalogDbContext db, DbContextOptions<ShardCatalogDbContext> options, CancellationToken ct)
    {
        if (await db.Versions.AnyAsync(v => v.Id == 1, ct).ConfigureAwait(false))
        {
            return;
        }

        db.Versions.Add(new CatalogVersionRecord { Id = 1, Version = 0 });
        try
        {
            await db.SaveChangesAsync(ct).ConfigureAwait(false);
        }
        catch (DbUpdateException)
        {
            // Another instance inserted the seed row after our check; the primary key conflict is expected then.
            // Re-check in a fresh context so the failed insert's tracked state cannot affect the answer.
            db.ChangeTracker.Clear();
            await using var check = new ShardCatalogDbContext(options);
            if (!await check.Versions.AnyAsync(v => v.Id == 1, ct).ConfigureAwait(false))
            {
                throw;
            }
        }
    }

    private static async Task<bool> CatalogTablesExistAsync(ShardCatalogDbContext db, CancellationToken ct)
    {
        try
        {
            _ = await db.Versions.AnyAsync(ct).ConfigureAwait(false);
            _ = await db.Shards.AnyAsync(ct).ConfigureAwait(false);
            _ = await db.Tenants.AnyAsync(ct).ConfigureAwait(false);
            return true;
        }
        catch (DbException)
        {
            return false;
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
                return true;
            }

            if (string.Equals(existing.ConnectionString, shard.ConnectionString, StringComparison.Ordinal))
            {
                return false;
            }

            existing.ConnectionString = shard.ConnectionString;
            return true;
        }, cancellationToken);
    }

    public Task AssignTenantAsync(string tenantId, string shardName, CancellationToken cancellationToken = default)
    {
        ShardMapValidation.ValidateId(tenantId, nameof(tenantId));
        ShardMapValidation.ValidateId(shardName, nameof(shardName));
        return MutateAsync(async (db, version) =>
        {
            await RequireShardAsync(db, shardName, cancellationToken).ConfigureAwait(false);
            if (await db.Tenants.AnyAsync(t => t.TenantId == tenantId, cancellationToken).ConfigureAwait(false))
            {
                throw new ShardMapConcurrencyException($"Tenant '{tenantId}' is already assigned.");
            }

            db.Tenants.Add(new TenantAssignmentRecord { TenantId = tenantId, ShardName = shardName, Version = version });
            return true;
        }, cancellationToken);
    }

    public Task SetTenantReadOnlyAsync(string tenantId, bool isReadOnly, CancellationToken cancellationToken = default)
    {
        ShardMapValidation.ValidateId(tenantId, nameof(tenantId));
        return MutateAsync(async (db, version) =>
        {
            var tenant = await RequireTenantAsync(db, tenantId, cancellationToken).ConfigureAwait(false);
            if (tenant.IsReadOnly == isReadOnly)
            {
                return false;
            }

            tenant.IsReadOnly = isReadOnly;
            tenant.Version = version;
            return true;
        }, cancellationToken);
    }

    public Task ReassignTenantAsync(string tenantId, string expectedShard, string newShard, CancellationToken cancellationToken = default)
    {
        ShardMapValidation.ValidateId(tenantId, nameof(tenantId));
        ShardMapValidation.ValidateId(expectedShard, nameof(expectedShard));
        ShardMapValidation.ValidateId(newShard, nameof(newShard));
        return MutateAsync(async (db, version) =>
        {
            var tenant = await RequireTenantAsync(db, tenantId, cancellationToken).ConfigureAwait(false);
            await RequireShardAsync(db, newShard, cancellationToken).ConfigureAwait(false);
            if (tenant.ShardName != expectedShard)
            {
                throw new ShardMapConcurrencyException(
                    $"Tenant '{tenantId}' is on shard '{tenant.ShardName}', expected '{expectedShard}'.");
            }

            if (tenant.ShardName == newShard)
            {
                return false;
            }

            tenant.ShardName = newShard;
            tenant.Version = version;
            return true;
        }, cancellationToken);
    }

    public Task<bool> RemoveTenantAsync(string tenantId, CancellationToken cancellationToken = default)
    {
        ShardMapValidation.ValidateId(tenantId, nameof(tenantId));
        return MutateAsync(async (db, _) =>
        {
            var tenant = await db.Tenants.FindAsync([tenantId], cancellationToken).ConfigureAwait(false);
            if (tenant is null)
            {
                return false;
            }

            db.Tenants.Remove(tenant);
            return true;
        }, cancellationToken);
    }

    /// <summary>
    /// Runs <paramref name="change"/> in a transaction that bumps the map version. Returns false, with nothing
    /// committed and the version unchanged, when the change reports it modified nothing.
    /// </summary>
    private async Task<bool> MutateAsync(Func<ShardCatalogDbContext, long, Task<bool>> change, CancellationToken cancellationToken)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                return await MutateOnceAsync(change, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (IsTransient(ex))
            {
                if (attempt >= RetryPolicy.MaxAttempts)
                {
                    throw new ShardMapConcurrencyException(
                        $"The shard map was modified concurrently; gave up after {attempt} attempts, retry the operation. " + ex.Message);
                }

                await Task.Delay(RetryPolicy.DelayBefore(attempt), cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private async Task<bool> MutateOnceAsync(Func<ShardCatalogDbContext, long, Task<bool>> change, CancellationToken cancellationToken)
    {
        await EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
        await using var db = new ShardCatalogDbContext(_options);
        await using var tx = await db.Database.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        var versionRow = await db.Versions.SingleAsync(v => v.Id == 1, cancellationToken).ConfigureAwait(false);
        var nextVersion = versionRow.Version + 1;
        if (!await change(db, nextVersion).ConfigureAwait(false))
        {
            // Disposing the uncommitted transaction rolls it back; the version stays where it was.
            return false;
        }

        versionRow.Version = nextVersion;
        await db.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
        await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
        return true;
    }

    private static bool IsTransient(Exception exception)
    {
        for (var current = exception; current is not null; current = current.InnerException)
        {
            if (current is DbUpdateConcurrencyException)
            {
                return true;
            }

            if (current is DbException dbException && (dbException.IsTransient || HasTransientMarker(dbException.Message)))
            {
                return true;
            }
        }

        return false;
    }

    private static bool HasTransientMarker(string message) =>
        TransientMessageMarkers.Any(marker => message.Contains(marker, StringComparison.OrdinalIgnoreCase));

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
