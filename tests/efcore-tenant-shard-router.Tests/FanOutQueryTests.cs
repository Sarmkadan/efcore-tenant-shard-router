using Microsoft.EntityFrameworkCore;

namespace EfCoreTenantShardRouter.Tests;

public sealed class FanOutQueryTests
{
    [Fact]
    public async Task AggregatesAcrossAllShards()
    {
        using var env = await ShardEnvironment.CreateAsync();
        await env.SeedTenantAsync("a", "shard1", customers: 1);
        await env.SeedTenantAsync("b", "shard2", customers: 2);
        await env.SeedTenantAsync("c", "shard3", customers: 3);

        var results = await env.FanOut.RunAsync((db, ct) => db.Customers.CountAsync(ct));

        Assert.Equal(["shard1", "shard2", "shard3"], results.Select(r => r.ShardName));
        Assert.Equal([1, 2, 3], results.Select(r => r.Value));
    }

    [Fact]
    public async Task CollectConcatenatesRows()
    {
        using var env = await ShardEnvironment.CreateAsync();
        await env.SeedTenantAsync("a", "shard1", customers: 1);
        await env.SeedTenantAsync("b", "shard3", customers: 2);

        var names = await env.FanOut.CollectAsync((db, ct) => db.Customers.Select(c => c.TenantId).ToListAsync(ct));

        Assert.Equal(["a", "b", "b"], names.Order());
    }

    [Fact]
    public async Task ParallelismIsBounded()
    {
        using var env = await ShardEnvironment.CreateAsync(shardCount: 6);
        var current = 0;
        var peak = 0;

        await env.FanOut.RunAsync(async (db, ct) =>
        {
            var now = Interlocked.Increment(ref current);
            InterlockedMax(ref peak, now);
            await Task.Delay(50, ct);
            Interlocked.Decrement(ref current);
            return 0;
        }, maxParallelism: 2);

        Assert.InRange(peak, 1, 2);
    }

    [Fact]
    public async Task FailureOnOneShardIsCapturedNotFatal()
    {
        using var env = await ShardEnvironment.CreateAsync();
        var results = await env.FanOut.RunAsync<int>((db, ct) =>
            db.Database.GetConnectionString()!.Contains("shard2", StringComparison.Ordinal)
                ? throw new InvalidOperationException("boom")
                : Task.FromResult(1));

        Assert.Equal(2, results.Count(r => r.Succeeded));
        var failed = Assert.Single(results, r => !r.Succeeded);
        Assert.Equal("shard2", failed.ShardName);
        await Assert.ThrowsAsync<AggregateException>(() => env.FanOut.CollectAsync<int>((db, ct) =>
            db.Database.GetConnectionString()!.Contains("shard2", StringComparison.Ordinal)
                ? throw new InvalidOperationException("boom")
                : Task.FromResult(new List<int> { 1 })));
    }

    [Fact]
    public async Task CancellationPropagates()
    {
        using var env = await ShardEnvironment.CreateAsync();
        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            env.FanOut.RunAsync((db, ct) => db.Customers.CountAsync(ct), cancellationToken: cts.Token));
    }

    [Fact]
    public async Task InvalidParallelismIsRejected()
    {
        using var env = await ShardEnvironment.CreateAsync(shardCount: 1);
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            env.FanOut.RunAsync((db, ct) => Task.FromResult(1), maxParallelism: 0));
    }

    private static void InterlockedMax(ref int target, int value)
    {
        int seen;
        while (value > (seen = Volatile.Read(ref target)))
        {
            Interlocked.CompareExchange(ref target, value, seen);
        }
    }
}
