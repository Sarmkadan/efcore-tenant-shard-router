using System.Data.Common;
using EfCoreTenantShardRouter.Catalog;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;

namespace EfCoreTenantShardRouter.Tests;

public sealed class TenantMoveJobTests
{
    private sealed class ListProgress : IProgress<TenantMoveProgress>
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

    [Fact]
    public async Task MovesAllRowsAndFlipsMap()
    {
        using var env = await ShardEnvironment.CreateAsync();
        await env.SeedTenantAsync("acme", "shard1", customers: 3, ordersPerCustomer: 2, linesPerOrder: 2);
        var before = await env.CountRowsAsync("shard1", "acme");

        var result = await env.Mover.MoveAsync("acme", "shard2");

        Assert.Equal(before, result.TotalRows);
        Assert.True(result.SourceCleanedUp);
        Assert.Equal(0, await env.CountRowsAsync("shard1", "acme"));
        Assert.Equal(before, await env.CountRowsAsync("shard2", "acme"));
        var map = await env.Store.GetMapAsync();
        Assert.Equal("shard2", map.GetShardForTenant("acme").Name);
        Assert.False(map.IsTenantReadOnly("acme"));
    }

    [Fact]
    public async Task CopiesTablesInForeignKeyOrder()
    {
        using var env = await ShardEnvironment.CreateAsync();
        await env.SeedTenantAsync("acme", "shard1");

        var result = await env.Mover.MoveAsync("acme", "shard3");

        Assert.Equal(["Customers", "Orders", "OrderLines"], result.Tables.Select(t => t.Table));
    }

    [Fact]
    public async Task MovedDataIsIdenticalIncludingNullsBlobsAndDecimals()
    {
        using var env = await ShardEnvironment.CreateAsync();
        await env.SeedTenantAsync("acme", "shard1", customers: 1, ordersPerCustomer: 2, linesPerOrder: 2);
        List<Order> original;
        await using (var db = await env.Factory.CreateForTenantAsync("acme"))
        {
            original = await db.Orders.AsNoTracking().Include(o => o.Lines).OrderBy(o => o.PlacedAt).ToListAsync();
        }

        await env.Mover.MoveAsync("acme", "shard2");

        await using var moved = await env.Factory.CreateForTenantAsync("acme");
        var copy = await moved.Orders.AsNoTracking().Include(o => o.Lines).OrderBy(o => o.PlacedAt).ToListAsync();
        Assert.Equal(original.Select(o => (o.Id, o.Total, o.PlacedAt)), copy.Select(o => (o.Id, o.Total, o.PlacedAt)));
        Assert.Equal(new byte[] { 1, 2, 3 }, copy[0].Attachment);
        Assert.Null(copy[1].Attachment);
        Assert.Contains(copy.SelectMany(o => o.Lines), l => l.Note is null);
    }

    [Fact]
    public async Task OtherTenantsAndGlobalTablesAreUntouched()
    {
        using var env = await ShardEnvironment.CreateAsync();
        await env.SeedTenantAsync("acme", "shard1");
        await env.SeedTenantAsync("globex", "shard1");

        await env.Mover.MoveAsync("acme", "shard2");

        Assert.Equal(18, await env.CountRowsAsync("shard1", "globex"));
        await using var db = await env.Factory.CreateForShardAsync("shard1");
        Assert.Equal(2, await db.Countries.CountAsync());
    }

    [Fact]
    public async Task TenantCanWriteOnTargetAfterMove()
    {
        using var env = await ShardEnvironment.CreateAsync();
        await env.SeedTenantAsync("acme", "shard1", customers: 1);
        await env.Mover.MoveAsync("acme", "shard2");

        await using var db = await env.Factory.CreateForTenantAsync("acme");
        db.Customers.Add(new Customer { TenantId = "acme", Name = "post-move" });
        await db.SaveChangesAsync();
        Assert.Equal(2, await db.Customers.CountAsync());
    }

    [Fact]
    public async Task ReportsProgressThroughAllPhases()
    {
        using var env = await ShardEnvironment.CreateAsync(extra: o => o.MoveBatchSize = 2);
        await env.SeedTenantAsync("acme", "shard1");
        var progress = new ListProgress();

        await env.Mover.MoveAsync("acme", "shard2", progress);

        var phases = progress.Items.Select(p => p.Phase).Distinct().ToList();
        Assert.Equal(
            [TenantMovePhase.Planning, TenantMovePhase.Fencing, TenantMovePhase.Copying, TenantMovePhase.Verifying,
             TenantMovePhase.Switching, TenantMovePhase.CleaningUp, TenantMovePhase.Completed],
            phases);
        var copying = progress.Items.Where(p => p.Phase == TenantMovePhase.Copying).ToList();
        Assert.True(copying.Count > 3);
        Assert.Equal(18, copying[^1].RowsCopied);
        Assert.All(copying, p => Assert.Equal(18, p.TotalRows));
    }

    [Fact]
    public async Task WritesAreBlockedWhileFenced()
    {
        using var env = await ShardEnvironment.CreateAsync();
        await env.SeedTenantAsync("acme", "shard1", customers: 1, ordersPerCustomer: 1, linesPerOrder: 1);
        Exception? captured = null;
        var progress = new SyncProgress(p =>
        {
            if (p.Phase == TenantMovePhase.Verifying)
            {
                using var db = env.Factory.CreateForTenantAsync("acme").GetAwaiter().GetResult();
                db.Customers.Add(new Customer { TenantId = "acme", Name = "sneaky" });
                captured = Record.Exception(() => db.SaveChanges());
            }
        });

        await env.Mover.MoveAsync("acme", "shard2", progress);

        Assert.IsType<TenantReadOnlyException>(captured);
        Assert.Equal(3, await env.CountRowsAsync("shard2", "acme"));
    }

    [Fact]
    public async Task TargetWithExistingTenantRowsIsRejectedWithoutSideEffects()
    {
        using var env = await ShardEnvironment.CreateAsync();
        await env.SeedTenantAsync("acme", "shard1");
        await using (var target = await env.Factory.CreateForShardAsync("shard2"))
        {
            target.Customers.Add(new Customer { TenantId = "acme", Name = "leftover" });
            await target.SaveChangesAsync();
        }

        await Assert.ThrowsAsync<TenantMoveException>(() => env.Mover.MoveAsync("acme", "shard2"));

        var map = await env.Store.GetMapAsync();
        Assert.Equal("shard1", map.GetShardForTenant("acme").Name);
        Assert.False(map.IsTenantReadOnly("acme"));
        Assert.Equal(18, await env.CountRowsAsync("shard1", "acme"));
    }

    [Fact]
    public async Task FailedSwitchRollsBackTargetAndLiftsFence()
    {
        using var env = await ShardEnvironment.CreateAsync();
        await env.SeedTenantAsync("acme", "shard1");
        var progress = new SyncProgress(p =>
        {
            // Simulate a concurrent operator reassigning the tenant just before the flip.
            if (p.Phase == TenantMovePhase.Switching)
            {
                env.Store.ReassignTenantAsync("acme", "shard1", "shard3").GetAwaiter().GetResult();
            }
        });

        await Assert.ThrowsAsync<ShardMapConcurrencyException>(() => env.Mover.MoveAsync("acme", "shard2", progress));

        Assert.Equal(0, await env.CountRowsAsync("shard2", "acme"));
        Assert.Equal(18, await env.CountRowsAsync("shard1", "acme"));
        Assert.False((await env.Store.GetMapAsync()).IsTenantReadOnly("acme"));
    }

    [Fact]
    public async Task CancellationDuringCopyRollsBack()
    {
        using var env = await ShardEnvironment.CreateAsync(extra: o => o.MoveBatchSize = 1);
        await env.SeedTenantAsync("acme", "shard1");
        using var cts = new CancellationTokenSource();
        var progress = new SyncProgress(p =>
        {
            if (p.Phase == TenantMovePhase.Copying && p.RowsCopied >= 5)
            {
                cts.Cancel();
            }
        });

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => env.Mover.MoveAsync("acme", "shard2", progress, cts.Token));

        Assert.Equal(0, await env.CountRowsAsync("shard2", "acme"));
        var map = await env.Store.GetMapAsync();
        Assert.Equal("shard1", map.GetShardForTenant("acme").Name);
        Assert.False(map.IsTenantReadOnly("acme"));
    }

    [Fact]
    public async Task FenceIsLiftedEvenWhenTargetCleanupFails()
    {
        using var env = await ShardEnvironment.CreateAsync();
        await env.SeedTenantAsync("acme", "shard1");
        var phases = new List<TenantMovePhase>();
        var progress = new SyncProgress(p =>
        {
            phases.Add(p.Phase);
            if (p.Phase == TenantMovePhase.Switching)
            {
                // Make the target cleanup fail: the copied rows cannot be deleted from shard2.
                using (var shard2 = new SqliteConnection(ShardEnvironment.FileConnection(env.Directory, "shard2")))
                {
                    shard2.Open();
                    using var create = shard2.CreateCommand();
                    create.CommandText = "CREATE TRIGGER block_delete BEFORE DELETE ON \"OrderLines\" BEGIN SELECT RAISE(ABORT, 'no delete'); END;";
                    create.ExecuteNonQuery();
                }

                // Simulate a concurrent operator reassigning the tenant just before the flip.
                env.Store.ReassignTenantAsync("acme", "shard1", "shard3").GetAwaiter().GetResult();
            }
        });

        var ex = await Assert.ThrowsAsync<TenantMoveException>(() => env.Mover.MoveAsync("acme", "shard2", progress));

        Assert.Contains("rollback was incomplete", ex.Message, StringComparison.Ordinal);
        var aggregate = Assert.IsType<AggregateException>(ex.InnerException);
        Assert.Contains(aggregate.InnerExceptions, e => e is ShardMapConcurrencyException);
        Assert.Contains(aggregate.InnerExceptions, e => e is SqliteException);
        Assert.False((await env.Store.GetMapAsync()).IsTenantReadOnly("acme"));
        Assert.DoesNotContain(TenantMovePhase.RolledBack, phases);
    }

    [Fact]
    public async Task SuccessfulRollbackBehaviourIsUnchanged()
    {
        using var env = await ShardEnvironment.CreateAsync();
        await env.SeedTenantAsync("acme", "shard1");
        var phases = new List<TenantMovePhase>();
        var progress = new SyncProgress(p =>
        {
            phases.Add(p.Phase);
            if (p.Phase == TenantMovePhase.Switching)
            {
                env.Store.ReassignTenantAsync("acme", "shard1", "shard3").GetAwaiter().GetResult();
            }
        });

        // The original exception is rethrown as is, not wrapped, when the rollback completes.
        await Assert.ThrowsAsync<ShardMapConcurrencyException>(() => env.Mover.MoveAsync("acme", "shard2", progress));

        Assert.Equal(TenantMovePhase.RolledBack, phases[^1]);
        Assert.Equal(0, await env.CountRowsAsync("shard2", "acme"));
        Assert.Equal(18, await env.CountRowsAsync("shard1", "acme"));
        Assert.False((await env.Store.GetMapAsync()).IsTenantReadOnly("acme"));
    }

    [Fact]
    public async Task InvalidMoveRequestsAreRejected()
    {
        using var env = await ShardEnvironment.CreateAsync();
        await env.SeedTenantAsync("acme", "shard1", customers: 1);
        await Assert.ThrowsAsync<TenantMoveException>(() => env.Mover.MoveAsync("acme", "shard1"));
        await Assert.ThrowsAsync<UnknownShardException>(() => env.Mover.MoveAsync("acme", "nowhere"));
        await Assert.ThrowsAsync<TenantNotAssignedException>(() => env.Mover.MoveAsync("ghost", "shard2"));
    }

    [Fact]
    public async Task EmptyTenantMovesCleanly()
    {
        using var env = await ShardEnvironment.CreateAsync();
        await env.Store.AssignTenantAsync("fresh", "shard1");
        var result = await env.Mover.MoveAsync("fresh", "shard2");
        Assert.Equal(0, result.TotalRows);
        Assert.Equal("shard2", (await env.Store.GetMapAsync()).GetShardForTenant("fresh").Name);
    }

    [Fact]
    public async Task MoveRoundTripWithEfCatalog()
    {
        using var env = await ShardEnvironment.CreateAsync(efCatalog: true);
        await env.SeedTenantAsync("acme", "shard1");
        var first = await env.Mover.MoveAsync("acme", "shard2");
        var second = await env.Mover.MoveAsync("acme", "shard1");
        Assert.Equal(first.Tables.Select(t => t.Checksum), second.Tables.Select(t => t.Checksum));
        Assert.Equal(18, await env.CountRowsAsync("shard1", "acme"));
    }

    [Fact]
    public async Task DependentTableWithoutShardKeyIsRefused()
    {
        var dir = ShardEnvironment.NewDirectory();
        try
        {
            var store = new InMemoryShardMapStore();
            await store.AddShardAsync(new ShardInfo("a", ShardEnvironment.FileConnection(dir, "a")));
            await store.AddShardAsync(new ShardInfo("b", ShardEnvironment.FileConnection(dir, "b")));
            await store.AssignTenantAsync("t", "a");
            var key = ShardKeyDescriptor.Create<ITenantOwned>(e => e.TenantId);
            var factory = new ShardedDbContextFactory<BrokenDb>(store, new ReadOnlyTenantInterceptor(store, key), (b, cs) => b.UseSqlite(cs));
            await new ShardMigrator<BrokenDb>(factory).EnsureCreatedAllAsync();

            var ex = await Assert.ThrowsAsync<TenantMoveException>(() => new TenantMoveJob<BrokenDb>(factory, key).MoveAsync("t", "b"));
            Assert.Contains("Tag", ex.Message, StringComparison.Ordinal);
            Assert.False((await store.GetMapAsync()).IsTenantReadOnly("t"));
        }
        finally
        {
            SqliteConnection.ClearAllPools();
            Directory.Delete(dir, recursive: true);
        }
    }

    [Fact]
    public async Task MoveWaitsForInFlightSaveAndCopiesItsRow()
    {
        var gate = new GatedInsertInterceptor();
        using var env = await ShardEnvironment.CreateAsync(extra: o =>
        {
            o.ConfigureContext(b => b.AddInterceptors(gate));
        });
        await env.SeedTenantAsync("acme", "shard1", customers: 1, ordersPerCustomer: 0, linesPerOrder: 0);

        await using var db = await env.Factory.CreateForTenantAsync("acme");
        db.Customers.Add(new Customer { TenantId = "acme", Name = "in-flight" });
        gate.Arm();
        var save = db.SaveChangesAsync();
        await gate.Entered.WaitAsync(TimeSpan.FromSeconds(10));

        var move = env.Mover.MoveAsync("acme", "shard2");
        await WaitUntilFencedAsync(env, "acme");
        Assert.False(move.IsCompleted);

        gate.Release();
        Assert.Equal(1, await save);
        var result = await move;

        Assert.Equal(2, result.TotalRows);
        Assert.Equal(0, await env.CountRowsAsync("shard1", "acme"));
        Assert.Equal(2, await env.CountRowsAsync("shard2", "acme"));
        await using var target = await env.Factory.CreateForShardAsync("shard2");
        Assert.True(await target.Customers.AnyAsync(c => c.Name == "in-flight"));
        Assert.False((await env.Store.GetMapAsync()).IsTenantReadOnly("acme"));
    }

    [Fact]
    public async Task MoveTimesOutWhileSaveIsInFlightAndRollsBackFence()
    {
        var gate = new GatedInsertInterceptor();
        using var env = await ShardEnvironment.CreateAsync(extra: o =>
        {
            o.MoveDrainTimeout = TimeSpan.FromMilliseconds(50);
            o.ConfigureContext(b => b.AddInterceptors(gate));
        });
        await env.SeedTenantAsync("acme", "shard1", customers: 1, ordersPerCustomer: 0, linesPerOrder: 0);

        await using var db = await env.Factory.CreateForTenantAsync("acme");
        db.Customers.Add(new Customer { TenantId = "acme", Name = "in-flight" });
        gate.Arm();
        var save = db.SaveChangesAsync();
        await gate.Entered.WaitAsync(TimeSpan.FromSeconds(10));

        await Assert.ThrowsAsync<TenantMoveException>(() => env.Mover.MoveAsync("acme", "shard2"));

        var map = await env.Store.GetMapAsync();
        Assert.Equal("shard1", map.GetShardForTenant("acme").Name);
        Assert.False(map.IsTenantReadOnly("acme"));
        Assert.Equal(0, await env.CountRowsAsync("shard2", "acme"));

        gate.Release();
        Assert.Equal(1, await save);
        Assert.Equal(2, await env.CountRowsAsync("shard1", "acme"));
    }

    [Fact]
    public async Task TargetValueChangedAfterCopyFailsChecksumAndRollsBack()
    {
        using var env = await ShardEnvironment.CreateAsync();
        await env.SeedTenantAsync("acme", "shard1");
        var job = JobWithAfterCopy(env, async target =>
        {
            await using var cmd = target.CreateCommand();
            cmd.CommandText = "UPDATE \"Customers\" SET \"Name\" = 'tampered' WHERE rowid = (SELECT MIN(rowid) FROM \"Customers\" WHERE \"TenantId\" = 'acme')";
            await cmd.ExecuteNonQueryAsync();
        });

        var ex = await Assert.ThrowsAsync<TenantMoveException>(() => job.MoveAsync("acme", "shard2"));

        Assert.Contains("Checksum mismatch in 'Customers'", ex.Message, StringComparison.Ordinal);
        await AssertMoveRolledBackAsync(env);
    }

    [Fact]
    public async Task TargetRowDeletedAfterCopyFailsRowCountAndRollsBack()
    {
        using var env = await ShardEnvironment.CreateAsync();
        await env.SeedTenantAsync("acme", "shard1");
        var job = JobWithAfterCopy(env, async target =>
        {
            await using var cmd = target.CreateCommand();
            cmd.CommandText = "DELETE FROM \"OrderLines\" WHERE rowid = (SELECT MIN(rowid) FROM \"OrderLines\" WHERE \"TenantId\" = 'acme')";
            await cmd.ExecuteNonQueryAsync();
        });

        var ex = await Assert.ThrowsAsync<TenantMoveException>(() => job.MoveAsync("acme", "shard2"));

        Assert.Contains("Row count mismatch in 'OrderLines'", ex.Message, StringComparison.Ordinal);
        await AssertMoveRolledBackAsync(env);
    }

    private static TenantMoveJob<AppDb> JobWithAfterCopy(ShardEnvironment env, Func<DbConnection, Task> afterCopy) =>
        new(env.Factory, ShardKeyDescriptor.Create<ITenantOwned>(e => e.TenantId)) { AfterCopy = afterCopy };

    private static async Task AssertMoveRolledBackAsync(ShardEnvironment env)
    {
        Assert.Equal(0, await env.CountRowsAsync("shard2", "acme"));
        Assert.Equal(18, await env.CountRowsAsync("shard1", "acme"));
        var map = await env.Store.GetMapAsync();
        Assert.Equal("shard1", map.GetShardForTenant("acme").Name);
        Assert.False(map.IsTenantReadOnly("acme"));
    }

    private static async Task WaitUntilFencedAsync(ShardEnvironment env, string tenantId)
    {
        for (var attempt = 0; attempt < 10_000; attempt++)
        {
            if ((await env.Store.GetMapAsync()).IsTenantReadOnly(tenantId))
            {
                return;
            }

            await Task.Delay(1);
        }

        Assert.Fail($"Tenant '{tenantId}' was never fenced.");
    }

    /// <summary>Holds the next command of a SaveChanges call (its INSERT, executed as a non-query or reader) until released.</summary>
    private sealed class GatedInsertInterceptor : DbCommandInterceptor
    {
        private readonly TaskCompletionSource _entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _release = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _armed;

        public Task Entered => _entered.Task;

        public void Arm() => Interlocked.Exchange(ref _armed, 1);

        public void Release() => _release.TrySetResult();

        public override ValueTask<InterceptionResult<int>> NonQueryExecutingAsync(
            DbCommand command,
            CommandEventData eventData,
            InterceptionResult<int> result,
            CancellationToken cancellationToken = default) =>
            BlockIfArmedAsync(result, cancellationToken);

        public override ValueTask<InterceptionResult<DbDataReader>> ReaderExecutingAsync(
            DbCommand command,
            CommandEventData eventData,
            InterceptionResult<DbDataReader> result,
            CancellationToken cancellationToken = default) =>
            BlockIfArmedAsync(result, cancellationToken);

        private async ValueTask<InterceptionResult<T>> BlockIfArmedAsync<T>(InterceptionResult<T> result, CancellationToken cancellationToken)
        {
            if (Interlocked.Exchange(ref _armed, 0) == 1)
            {
                _entered.TrySetResult();
                await _release.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            }

            return result;
        }
    }

    private sealed class SyncProgress(Action<TenantMoveProgress> handler) : IProgress<TenantMoveProgress>
    {
        public void Report(TenantMoveProgress value) => handler(value);
    }
}
