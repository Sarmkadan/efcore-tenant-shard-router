using System.Collections.Concurrent;
using System.Data.Common;
using System.Diagnostics;
using Microsoft.EntityFrameworkCore;

namespace EfCoreTenantShardRouter;

public enum TenantMovePhase
{
    Planning,
    Fencing,
    Copying,
    Verifying,
    Switching,
    CleaningUp,
    Completed,
    RolledBack,
}

/// <summary>Progress notification raised while a tenant is being moved.</summary>
public sealed record TenantMoveProgress(TenantMovePhase Phase, string? Table, long RowsCopied, long TotalRows);

/// <summary>Row count and checksum of one table that was moved.</summary>
public sealed record TableMoveStats(string Table, long Rows, string Checksum);

public sealed record TenantMoveResult(
    string TenantId,
    string SourceShard,
    string TargetShard,
    IReadOnlyList<TableMoveStats> Tables,
    bool SourceCleanedUp,
    Exception? CleanupError,
    TimeSpan Elapsed)
{
    public long TotalRows => Tables.Sum(t => t.Rows);
}

/// <summary>
/// Moves a tenant's rows between shards: fences the tenant read-only, copies rows in FK order,
/// verifies counts and checksums, flips the map entry, lifts the fence and deletes the source rows.
/// </summary>
public sealed class TenantMoveJob<TContext>
    where TContext : DbContext
{
    private readonly ShardedDbContextFactory<TContext> _factory;
    private readonly ShardKeyDescriptor _shardKey;
    private readonly int _batchSize;
    private readonly bool _tenantColumnIsCaseSensitive;
    private readonly ConcurrentDictionary<string, byte> _inFlight = new(StringComparer.Ordinal);

    internal TimeSpan DrainTimeout { get; init; } = TimeSpan.FromSeconds(30);

    // Test hook: runs on the target connection after the copy transaction commits and before verification.
    // An exception thrown here is handled like a verification failure and rolls the move back.
    internal Func<DbConnection, Task>? AfterCopy { get; init; }

    public TenantMoveJob(
        ShardedDbContextFactory<TContext> factory,
        ShardKeyDescriptor shardKey,
        int batchSize = 500,
        bool tenantColumnIsCaseSensitive = false)
    {
        _factory = factory ?? throw new ArgumentNullException(nameof(factory));
        _shardKey = shardKey ?? throw new ArgumentNullException(nameof(shardKey));
        ArgumentOutOfRangeException.ThrowIfLessThan(batchSize, 1);
        _batchSize = batchSize;
        _tenantColumnIsCaseSensitive = tenantColumnIsCaseSensitive;
    }

    public async Task<TenantMoveResult> MoveAsync(
        string tenantId,
        string targetShard,
        IProgress<TenantMoveProgress>? progress = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenantId);
        ArgumentException.ThrowIfNullOrWhiteSpace(targetShard);
        if (!_inFlight.TryAdd(tenantId, 0))
        {
            throw new TenantMoveException($"A move of tenant '{tenantId}' is already in progress.");
        }

        try
        {
            return await MoveCoreAsync(tenantId, targetShard, progress, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _inFlight.TryRemove(tenantId, out _);
        }
    }

    private async Task<TenantMoveResult> MoveCoreAsync(string tenantId, string targetShardName, IProgress<TenantMoveProgress>? progress, CancellationToken ct)
    {
        var watch = Stopwatch.StartNew();
        var store = _factory.Store;
        progress?.Report(new TenantMoveProgress(TenantMovePhase.Planning, null, 0, 0));

        var map = await store.GetMapAsync(ct).ConfigureAwait(false);
        if (!map.TryGetAssignment(tenantId, out var assignment))
        {
            throw new TenantNotAssignedException(tenantId);
        }

        EnsureNoCollidingTenantId(map, tenantId);

        var source = map.GetShard(assignment.ShardName);
        var target = map.GetShard(targetShardName);
        if (source.Name == target.Name)
        {
            throw new TenantMoveException($"Tenant '{tenantId}' is already on shard '{target.Name}'.");
        }

        await using var sourceDb = _factory.CreateForShard(source);
        await using var targetDb = _factory.CreateForShard(target);
        var tables = TenantTablePlan.Build(sourceDb, _shardKey);
        await sourceDb.Database.OpenConnectionAsync(ct).ConfigureAwait(false);
        await targetDb.Database.OpenConnectionAsync(ct).ConfigureAwait(false);
        var sourceConn = sourceDb.Database.GetDbConnection();
        var targetConn = targetDb.Database.GetDbConnection();

        // Probing before the fence means a shard whose schema is missing is reported here, with nothing changed yet.
        try
        {
            if (tables.Count > 0)
            {
                await TenantRowCopier.CountAsync(sourceConn, tables[0], tenantId, ct).ConfigureAwait(false);
            }
        }
        catch (Exception ex) when (ex is System.Data.Common.DbException or InvalidOperationException)
        {
            throw new TenantMoveException(
                $"Source shard '{source.Name}' is not ready: table '{tables[0].DisplayName}' could not be queried ({ex.GetType().Name}). Run ShardMigrator.MigrateAllAsync/EnsureCreatedAllAsync on the shard first.", ex);
        }

        TenantTable? probedTable = null;
        try
        {
            foreach (var table in tables)
            {
                probedTable = table;
                if (await TenantRowCopier.CountAsync(targetConn, table, tenantId, ct).ConfigureAwait(false) > 0)
                {
                    throw new TenantMoveException(
                        $"Target shard '{target.Name}' already contains rows of tenant '{tenantId}' in table '{table.DisplayName}'.");
                }
            }
        }
        catch (Exception ex) when (ex is System.Data.Common.DbException or InvalidOperationException)
        {
            throw new TenantMoveException(
                $"Target shard '{target.Name}' is not ready: table '{probedTable!.DisplayName}' could not be queried ({ex.GetType().Name}). Run ShardMigrator.MigrateAllAsync/EnsureCreatedAllAsync on the shard first.", ex);
        }

        progress?.Report(new TenantMoveProgress(TenantMovePhase.Fencing, null, 0, 0));
        var wasReadOnly = assignment.IsReadOnly;
        await store.SetTenantReadOnlyAsync(tenantId, true, ct).ConfigureAwait(false);

        var stats = new List<TableMoveStats>();
        var copiedAnything = false;
        var flipAttempted = false;
        Exception? committedAfterError = null;
        try
        {
            if (!await _factory.Interceptor.WaitForDrainAsync(tenantId, DrainTimeout, ct).ConfigureAwait(false))
            {
                throw new TenantMoveException(
                    $"Tenant '{tenantId}' still has in-flight saves after {DrainTimeout}; the move was rolled back.");
            }

            var expected = new Dictionary<TenantTable, long>();
            long total = 0;
            foreach (var table in tables)
            {
                var count = await TenantRowCopier.CountAsync(sourceConn, table, tenantId, ct).ConfigureAwait(false);
                expected[table] = count;
                total += count;
            }

            long done = 0;
            await using (var tx = await targetConn.BeginTransactionAsync(ct).ConfigureAwait(false))
            {
                foreach (var table in tables)
                {
                    var before = done;
                    await TenantRowCopier.CopyAsync(sourceConn, targetConn, tx, table, tenantId, _batchSize,
                        n => progress?.Report(new TenantMoveProgress(TenantMovePhase.Copying, table.DisplayName, before + n, total)), ct).ConfigureAwait(false);
                    done += expected[table];
                }

                await tx.CommitAsync(ct).ConfigureAwait(false);
                copiedAnything = true;
            }

            if (AfterCopy is not null)
            {
                await AfterCopy(targetConn).ConfigureAwait(false);
            }

            progress?.Report(new TenantMoveProgress(TenantMovePhase.Verifying, null, done, total));
            foreach (var table in tables)
            {
                var targetCount = await TenantRowCopier.CountAsync(targetConn, table, tenantId, ct).ConfigureAwait(false);
                if (targetCount != expected[table])
                {
                    throw new TenantMoveException(
                        $"Row count mismatch in '{table.DisplayName}': source {expected[table]}, target {targetCount}.");
                }

                var sourceSum = await TenantRowCopier.ChecksumAsync(sourceConn, table, tenantId, ct).ConfigureAwait(false);
                var targetSum = await TenantRowCopier.ChecksumAsync(targetConn, table, tenantId, ct).ConfigureAwait(false);
                if (sourceSum != targetSum)
                {
                    throw new TenantMoveException($"Checksum mismatch in '{table.DisplayName}'.");
                }

                stats.Add(new TableMoveStats(table.DisplayName, targetCount, sourceSum));
            }

            progress?.Report(new TenantMoveProgress(TenantMovePhase.Switching, null, done, total));
            flipAttempted = true;
            await store.ReassignTenantAsync(tenantId, source.Name, target.Name, ct).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            // The flip may have committed even though the call failed (e.g. the commit acknowledgement was lost).
            // Rolling back then would delete the only complete copy while the map routes to the target.
            if (flipAttempted && await IsTenantOnShardAsync(tenantId, target.Name).ConfigureAwait(false))
            {
                committedAfterError = ex;
            }
            else
            {
                var rollbackError = await RollBackAsync(tenantId, tables, targetConn, copiedAnything, wasReadOnly).ConfigureAwait(false);
                if (rollbackError is not null)
                {
                    throw new TenantMoveException(
                        $"Moving tenant '{tenantId}' to shard '{target.Name}' failed and the rollback was incomplete: rows of the tenant may remain on the target shard.",
                        new AggregateException(ex, rollbackError));
                }

                progress?.Report(new TenantMoveProgress(TenantMovePhase.RolledBack, null, 0, 0));
                if (ex is TenantMoveException or OperationCanceledException or ShardMapConcurrencyException)
                {
                    throw;
                }

                throw new TenantMoveException($"Moving tenant '{tenantId}' to shard '{target.Name}' failed and was rolled back.", ex);
            }
        }

        await store.SetTenantReadOnlyAsync(tenantId, wasReadOnly, CancellationToken.None).ConfigureAwait(false);

        // A cancelled caller must not leave the source rows behind once the flip has committed.
        var cleanupToken = committedAfterError is OperationCanceledException ? CancellationToken.None : ct;

        progress?.Report(new TenantMoveProgress(TenantMovePhase.CleaningUp, null, stats.Sum(s => s.Rows), stats.Sum(s => s.Rows)));
        Exception? cleanupError = null;
        try
        {
            await using var tx = await sourceConn.BeginTransactionAsync(cleanupToken).ConfigureAwait(false);
            foreach (var table in tables.Reverse())
            {
                await TenantRowCopier.DeleteAsync(sourceConn, tx, table, tenantId, cleanupToken).ConfigureAwait(false);
            }

            await tx.CommitAsync(cleanupToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            cleanupError = ex;
        }

        progress?.Report(new TenantMoveProgress(TenantMovePhase.Completed, null, stats.Sum(s => s.Rows), stats.Sum(s => s.Rows)));
        return new TenantMoveResult(tenantId, source.Name, target.Name, stats, cleanupError is null, cleanupError, watch.Elapsed);
    }

    // The row predicates compare tenant ids with '=', which is case-insensitive under many collations and ignores trailing
    // spaces on SQL Server. A variant that compares equal would make a move match, copy, count and delete the other tenant's rows.
    private void EnsureNoCollidingTenantId(ShardMap map, string tenantId)
    {
        var movedKey = tenantId.TrimEnd(' ');
        var comparison = _tenantColumnIsCaseSensitive ? StringComparison.Ordinal : StringComparison.OrdinalIgnoreCase;
        foreach (var other in map.Tenants)
        {
            if (other.TenantId == tenantId)
            {
                continue;
            }

            var otherKey = other.TenantId.TrimEnd(' ');
            if (!string.Equals(otherKey, movedKey, comparison))
            {
                continue;
            }

            if (string.Equals(otherKey, movedKey, StringComparison.Ordinal))
            {
                throw new TenantMoveException(
                    $"Tenant '{tenantId}' collides with tenant '{other.TenantId}': the ids differ only by trailing spaces, which SQL Server compares as equal. Moving it could affect the other tenant's rows.");
            }

            throw new TenantMoveException(
                $"Tenant '{tenantId}' collides with tenant '{other.TenantId}' under case-insensitive comparison; moving it could affect the other tenant's rows. Set TenantShardsOptions.TenantColumnIsCaseSensitive = true if the tenant column uses a case-sensitive collation.");
        }
    }

    // Best effort: a failed read counts as "not committed", so the caller falls back to rolling back.
    private async Task<bool> IsTenantOnShardAsync(string tenantId, string shardName)
    {
        try
        {
            var map = await _factory.Store.GetMapAsync(CancellationToken.None).ConfigureAwait(false);
            return map.TryGetAssignment(tenantId, out var assignment) && assignment.ShardName == shardName;
        }
        catch (Exception)
        {
            return false;
        }
    }

    // Both steps always run, so a failing target cleanup cannot leave the tenant fenced. Failures are returned, not thrown,
    // so the caller can report them alongside the original error.
    private async Task<Exception?> RollBackAsync(string tenantId, IReadOnlyList<TenantTable> tables, System.Data.Common.DbConnection targetConn, bool copied, bool wasReadOnly)
    {
        var errors = new List<Exception>(2);
        try
        {
            if (copied && TenantRowCopier.IsOpen(targetConn))
            {
                await using var tx = await targetConn.BeginTransactionAsync(CancellationToken.None).ConfigureAwait(false);
                foreach (var table in tables.Reverse())
                {
                    await TenantRowCopier.DeleteAsync(targetConn, tx, table, tenantId, CancellationToken.None).ConfigureAwait(false);
                }

                await tx.CommitAsync(CancellationToken.None).ConfigureAwait(false);
            }
        }
        catch (Exception ex)
        {
            errors.Add(ex);
        }

        try
        {
            await _factory.Store.SetTenantReadOnlyAsync(tenantId, wasReadOnly, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            errors.Add(ex);
        }

        return errors.Count switch
        {
            0 => null,
            1 => errors[0],
            _ => new AggregateException(errors),
        };
    }
}
