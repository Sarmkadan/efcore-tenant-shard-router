using EfCoreTenantShardRouter.Catalog;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;

namespace EfCoreTenantShardRouter.Tests;

public sealed class EfShardMapStoreConcurrencyTests : IDisposable
{
    private readonly string _dir = ShardEnvironment.NewDirectory();

    [Fact]
    public async Task ParallelAssignmentsFromTwoStoreInstancesAllSucceed()
    {
        var connection = ShardEnvironment.FileConnection(_dir, "catalog");
        using var first = new EfShardMapStore(connection, (b, cs) => b.UseSqlite(cs));
        using var second = new EfShardMapStore(connection, (b, cs) => b.UseSqlite(cs));
        await first.EnsureCreatedAsync();
        await second.EnsureCreatedAsync();

        const int shardCount = 3;
        const int tenantCount = 20;
        for (var i = 1; i <= shardCount; i++)
        {
            await first.AddShardAsync(new ShardInfo($"shard{i}", ShardEnvironment.FileConnection(_dir, $"shard{i}")));
        }

        var assignments = Enumerable.Range(0, tenantCount)
            .Select(i => (Store: i % 2 == 0 ? first : second, TenantId: $"tenant-{i:D2}", Shard: $"shard{i % shardCount + 1}"))
            .Select(a => a.Store.AssignTenantAsync(a.TenantId, a.Shard));

        await Task.WhenAll(assignments);

        var map = await second.GetMapAsync();
        Assert.Equal(shardCount + tenantCount, map.Version);
        Assert.Equal(tenantCount, map.Tenants.Count);
        Assert.All(Enumerable.Range(0, tenantCount), i => Assert.True(map.TryGetAssignment($"tenant-{i:D2}", out _)));
    }

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        try
        {
            Directory.Delete(_dir, recursive: true);
        }
        catch (IOException)
        {
        }
    }
}
