using Microsoft.EntityFrameworkCore;

namespace EfCoreTenantShardRouter.Tests;

public sealed class TenantMoveFenceStateTests
{
    /// <summary>Blocks the first move inside the Copying phase until the test releases it.</summary>
    private sealed class BlockingCopyProgress(ManualResetEventSlim release, TaskCompletionSource reached) : IProgress<TenantMoveProgress>
    {
        public void Report(TenantMoveProgress value)
        {
            if (value.Phase != TenantMovePhase.Copying)
            {
                return;
            }

            reached.TrySetResult();
            release.Wait(TimeSpan.FromSeconds(30));
        }
    }

    [Fact]
    public async Task PreExistingFenceIsKeptAfterSuccessfulMove()
    {
        using var env = await ShardEnvironment.CreateAsync();
        await env.SeedTenantAsync("acme", "shard1");
        await env.Store.SetTenantReadOnlyAsync("acme", true);

        await env.Mover.MoveAsync("acme", "shard2");

        var map = await env.Store.GetMapAsync();
        Assert.True(map.IsTenantReadOnly("acme"));
        Assert.Equal("shard2", map.GetShardForTenant("acme").Name);
        Assert.Equal(0, await env.CountRowsAsync("shard1", "acme"));
        Assert.Equal(18, await env.CountRowsAsync("shard2", "acme"));
    }

    [Fact]
    public async Task PreExistingFenceIsKeptAfterFailedMove()
    {
        using var env = await ShardEnvironment.CreateAsync();
        await env.SeedTenantAsync("acme", "shard1");
        await using (var target = await env.Factory.CreateForShardAsync("shard2"))
        {
            target.Customers.Add(new Customer
            {
                TenantId = "acme",
                Name = "stray",
                Orders = { new Order { TenantId = "acme", Total = 1m, PlacedAt = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc) } },
            });
            await target.SaveChangesAsync();
        }

        await env.Store.SetTenantReadOnlyAsync("acme", true);

        await Assert.ThrowsAsync<TenantMoveException>(() => env.Mover.MoveAsync("acme", "shard2"));

        var map = await env.Store.GetMapAsync();
        Assert.True(map.IsTenantReadOnly("acme"));
        Assert.Equal("shard1", map.GetShardForTenant("acme").Name);
        Assert.Equal(18, await env.CountRowsAsync("shard1", "acme"));
    }

    [Fact]
    public async Task FenceIsLiftedAfterSuccessWhenNotPreviouslySet()
    {
        using var env = await ShardEnvironment.CreateAsync();
        await env.SeedTenantAsync("acme", "shard1");
        Assert.False((await env.Store.GetMapAsync()).IsTenantReadOnly("acme"));

        await env.Mover.MoveAsync("acme", "shard2");

        Assert.False((await env.Store.GetMapAsync()).IsTenantReadOnly("acme"));
    }

    [Fact]
    public async Task SecondConcurrentMoveOfSameTenantIsRejected()
    {
        using var env = await ShardEnvironment.CreateAsync();
        await env.SeedTenantAsync("acme", "shard1");
        using var release = new ManualResetEventSlim(false);
        var reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        // Run on the thread pool: the progress callback blocks, and the copy reports synchronously on the calling thread.
        var first = Task.Run(() => env.Mover.MoveAsync("acme", "shard2", new BlockingCopyProgress(release, reached)));
        try
        {
            await reached.Task.WaitAsync(TimeSpan.FromSeconds(30));

            var ex = await Assert.ThrowsAsync<TenantMoveException>(() => env.Mover.MoveAsync("acme", "shard3"));
            Assert.Contains("already in progress", ex.Message, StringComparison.Ordinal);
        }
        finally
        {
            release.Set();
        }

        var result = await first;
        Assert.Equal("shard2", result.TargetShard);
        Assert.Equal("shard2", (await env.Store.GetMapAsync()).GetShardForTenant("acme").Name);
        Assert.Equal(18, await env.CountRowsAsync("shard2", "acme"));
    }

    [Fact]
    public async Task GuardIsReleasedAfterFailure()
    {
        using var env = await ShardEnvironment.CreateAsync();
        await env.SeedTenantAsync("acme", "shard1");
        await using (var target = await env.Factory.CreateForShardAsync("shard2"))
        {
            target.Customers.Add(new Customer { TenantId = "acme", Name = "stray" });
            await target.SaveChangesAsync();
        }

        await Assert.ThrowsAsync<TenantMoveException>(() => env.Mover.MoveAsync("acme", "shard2"));

        await using (var target = await env.Factory.CreateForShardAsync("shard2"))
        {
            await target.Customers.Where(c => c.TenantId == "acme").ExecuteDeleteAsync();
        }

        var result = await env.Mover.MoveAsync("acme", "shard2");

        Assert.Equal("shard2", result.TargetShard);
        Assert.Equal("shard2", (await env.Store.GetMapAsync()).GetShardForTenant("acme").Name);
        Assert.Equal(18, await env.CountRowsAsync("shard2", "acme"));
    }

    [Fact]
    public async Task DifferentTenantsMoveConcurrently()
    {
        using var env = await ShardEnvironment.CreateAsync();
        await env.SeedTenantAsync("acme", "shard1");
        await env.SeedTenantAsync("globex", "shard1");

        var results = await Task.WhenAll(
            env.Mover.MoveAsync("acme", "shard2"),
            env.Mover.MoveAsync("globex", "shard3"));

        Assert.Equal(["shard2", "shard3"], results.Select(r => r.TargetShard));
        var map = await env.Store.GetMapAsync();
        Assert.Equal("shard2", map.GetShardForTenant("acme").Name);
        Assert.Equal("shard3", map.GetShardForTenant("globex").Name);
        Assert.Equal(0, await env.CountRowsAsync("shard1", "acme"));
        Assert.Equal(0, await env.CountRowsAsync("shard1", "globex"));
        Assert.Equal(18, await env.CountRowsAsync("shard2", "acme"));
        Assert.Equal(18, await env.CountRowsAsync("shard3", "globex"));
    }
}
