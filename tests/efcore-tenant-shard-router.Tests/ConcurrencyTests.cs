using EfCoreTenantShardRouter.Catalog;
using Microsoft.EntityFrameworkCore;

namespace EfCoreTenantShardRouter.Tests;

public sealed class ConcurrencyTests
{
    private const int RowsPerTenant = 18;

    [Fact]
    public async Task TenMovesAcrossThreeShardsAllLandOnTargets()
    {
        using var env = await ShardEnvironment.CreateAsync(efCatalog: true);
        var plan = Enumerable.Range(0, 10)
            .Select(i => (Tenant: $"tenant-{i:D2}", Source: $"shard{i % 3 + 1}", Target: $"shard{(i + 1) % 3 + 1}"))
            .ToList();
        foreach (var p in plan)
        {
            await env.SeedTenantAsync(p.Tenant, p.Source);
        }

        var moves = plan.Select(p => env.Mover.MoveAsync(p.Tenant, p.Target)).ToList();
        var results = await Task.WhenAll(moves);

        var map = await env.Store.GetMapAsync();
        for (var i = 0; i < plan.Count; i++)
        {
            var p = plan[i];
            Assert.Equal(p.Target, results[i].TargetShard);
            Assert.Equal(RowsPerTenant, results[i].TotalRows);
            Assert.True(results[i].SourceCleanedUp);

            Assert.Equal(p.Target, map.GetShardForTenant(p.Tenant).Name);
            Assert.False(map.IsTenantReadOnly(p.Tenant));
            for (var s = 1; s <= 3; s++)
            {
                var shard = $"shard{s}";
                var expected = shard == p.Target ? RowsPerTenant : 0;
                Assert.Equal(expected, await env.CountRowsAsync(shard, p.Tenant));
            }
        }
    }

    [Fact]
    public async Task ConcurrentMovesOfSameTenantLetExactlyOneSucceed()
    {
        using var env = await ShardEnvironment.CreateAsync(efCatalog: true);
        await env.SeedTenantAsync("acme", "shard1");
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var attempts = Enumerable.Range(0, 2)
            .Select(_ => Task.Run(async () =>
            {
                await gate.Task;
                await env.Mover.MoveAsync("acme", "shard2");
            }))
            .ToList();

        gate.SetResult();
        var failures = await Task.WhenAll(attempts.Select(CaptureAsync));

        Assert.Single(failures, f => f is null);
        var failure = Assert.Single(failures, f => f is not null);
        Assert.True(
            failure is TenantMoveException or ShardMapConcurrencyException,
            $"Unexpected failure type: {failure?.GetType().FullName}");
        Assert.Equal("shard2", (await env.Store.GetMapAsync()).GetShardForTenant("acme").Name);
        Assert.Equal(0, await env.CountRowsAsync("shard1", "acme"));
        Assert.Equal(RowsPerTenant, await env.CountRowsAsync("shard2", "acme"));
    }

    [Fact]
    public async Task ContextsCreatedDuringAndAfterMoveNeverPointAtEmptyShard()
    {
        using var env = await ShardEnvironment.CreateAsync(efCatalog: true);
        await env.SeedTenantAsync("acme", "shard1");
        var targetDataSource = Path.Combine(env.Directory, "shard2.db");
        var moveFinished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var checkedAfterMove = 0;

        async Task ReadContextsAsync(int rounds)
        {
            for (var i = 0; i < rounds; i++)
            {
                var afterMove = moveFinished.Task.IsCompleted;
                await using var db = await env.Factory.CreateForTenantAsync("acme");
                if (!afterMove)
                {
                    continue;
                }

                Interlocked.Increment(ref checkedAfterMove);
                Assert.Equal(targetDataSource, db.Database.GetDbConnection().DataSource);
                Assert.True(await db.Customers.AnyAsync(c => c.TenantId == "acme"));
            }
        }

        var move = Task.Run(async () =>
        {
            await env.Mover.MoveAsync("acme", "shard2");
            moveFinished.SetResult();
        });
        var duringMove = Enumerable.Range(0, 200).Select(_ => Task.Run(() => ReadContextsAsync(3))).ToList();

        await Task.WhenAll(duringMove.Append(move));
        await Task.WhenAll(Enumerable.Range(0, 100).Select(_ => Task.Run(() => ReadContextsAsync(2))));

        Assert.True(checkedAfterMove >= 200, $"Only {checkedAfterMove} contexts were checked after the move.");
        Assert.Equal(0, await env.CountRowsAsync("shard1", "acme"));
        Assert.Equal(RowsPerTenant, await env.CountRowsAsync("shard2", "acme"));
    }

    [Fact]
    public async Task ConcurrentMutationsFromTwoStoreInstancesSucceedOrConflictAndVersionIncreases()
    {
        using var env = await ShardEnvironment.CreateAsync(efCatalog: true);
        var connection = ShardEnvironment.FileConnection(env.Directory, "catalog") + ";Default Timeout=30";
        using var first = new EfShardMapStore(connection, (b, cs) => b.UseSqlite(cs));
        using var second = new EfShardMapStore(connection, (b, cs) => b.UseSqlite(cs));
        var startVersion = (await first.GetMapAsync()).Version;

        const int tenantCount = 30;
        const int workersPerStore = 2;
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        async Task<int> AssignAllAsync(EfShardMapStore store, int offset)
        {
            await gate.Task;
            var successes = 0;
            for (var j = 0; j < tenantCount; j++)
            {
                var index = (j + offset) % tenantCount;
                var tenant = $"tenant-{index:D2}";
                var shard = $"shard{index % 3 + 1}";
                var before = (await store.GetMapAsync()).Version;
                try
                {
                    await store.AssignTenantAsync(tenant, shard);
                }
                catch (ShardMapConcurrencyException)
                {
                    continue;
                }

                successes++;
                var after = (await store.GetMapAsync()).Version;
                Assert.True(after > before, $"Version did not increase: {before} -> {after}.");
            }

            return successes;
        }

        var workers = new List<Task<int>>();
        for (var w = 0; w < workersPerStore; w++)
        {
            workers.Add(Task.Run(() => AssignAllAsync(first, w * 7)));
            workers.Add(Task.Run(() => AssignAllAsync(second, w * 11 + 5)));
        }

        gate.SetResult();
        var successes = (await Task.WhenAll(workers)).Sum();

        var map = await second.GetMapAsync();
        Assert.True(successes > 0);
        Assert.Equal(successes, map.Tenants.Count);
        Assert.Equal(startVersion + successes, map.Version);
    }

    private static async Task<Exception?> CaptureAsync(Task task)
    {
        try
        {
            await task;
            return null;
        }
        catch (Exception ex)
        {
            return ex;
        }
    }
}
