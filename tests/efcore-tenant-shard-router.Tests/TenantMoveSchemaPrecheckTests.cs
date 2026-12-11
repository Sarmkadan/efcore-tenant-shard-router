using System.Data.Common;
using EfCoreTenantShardRouter.Catalog;
using Microsoft.Extensions.DependencyInjection;

namespace EfCoreTenantShardRouter.Tests;

public sealed class TenantMoveSchemaPrecheckTests
{
    [Fact]
    public async Task UnmigratedTargetGivesActionableErrorAndNoSideEffects()
    {
        using var env = await ShardEnvironment.CreateAsync();
        await env.Store.AddShardAsync(new ShardInfo("shard4", ShardEnvironment.FileConnection(env.Directory, "shard4")));
        await env.SeedTenantAsync("acme", "shard1", customers: 1, ordersPerCustomer: 1, linesPerOrder: 1);
        var before = await env.CountRowsAsync("shard1", "acme");

        var ex = await Assert.ThrowsAsync<TenantMoveException>(() => env.Mover.MoveAsync("acme", "shard4"));

        Assert.Contains("shard4", ex.Message);
        Assert.Contains("MigrateAllAsync", ex.Message);
        Assert.IsAssignableFrom<DbException>(ex.InnerException);
        var map = await env.Store.GetMapAsync();
        Assert.Equal("shard1", map.GetShardForTenant("acme").Name);
        Assert.False(map.IsTenantReadOnly("acme"));
        Assert.Equal(before, await env.CountRowsAsync("shard1", "acme"));
    }

    [Fact]
    public async Task UnmigratedSourceGivesActionableError()
    {
        using var env = await ShardEnvironment.CreateAsync();
        await env.Store.AddShardAsync(new ShardInfo("shard4", ShardEnvironment.FileConnection(env.Directory, "shard4")));
        await env.Store.AssignTenantAsync("acme", "shard4");

        var ex = await Assert.ThrowsAsync<TenantMoveException>(() => env.Mover.MoveAsync("acme", "shard1"));

        Assert.Contains("Source shard 'shard4'", ex.Message);
        Assert.IsAssignableFrom<DbException>(ex.InnerException);
        var map = await env.Store.GetMapAsync();
        Assert.Equal("shard4", map.GetShardForTenant("acme").Name);
        Assert.False(map.IsTenantReadOnly("acme"));
    }

    [Fact]
    public async Task MigratedTargetStillWorks()
    {
        using var env = await ShardEnvironment.CreateAsync();
        await env.Store.AddShardAsync(new ShardInfo("shard4", ShardEnvironment.FileConnection(env.Directory, "shard4")));
        await env.Services.GetRequiredService<ShardMigrator<AppDb>>().EnsureCreatedAllAsync();
        await env.SeedTenantAsync("acme", "shard1", customers: 1, ordersPerCustomer: 1, linesPerOrder: 1);
        var expected = await env.CountRowsAsync("shard1", "acme");

        var result = await env.Mover.MoveAsync("acme", "shard4");

        Assert.Equal(expected, result.TotalRows);
        Assert.Equal(expected, await env.CountRowsAsync("shard4", "acme"));
        Assert.Equal("shard4", (await env.Store.GetMapAsync()).GetShardForTenant("acme").Name);
    }

    [Fact]
    public async Task CancellationIsNotWrapped()
    {
        using var env = await ShardEnvironment.CreateAsync();
        await env.SeedTenantAsync("acme", "shard1", customers: 1, ordersPerCustomer: 1, linesPerOrder: 1);
        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => env.Mover.MoveAsync("acme", "shard2", cancellationToken: cts.Token));

        Assert.False((await env.Store.GetMapAsync()).IsTenantReadOnly("acme"));
    }
}
