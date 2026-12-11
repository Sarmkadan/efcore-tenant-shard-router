using EfCoreTenantShardRouter.Catalog;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;

namespace EfCoreTenantShardRouter.Tests;

// Catalog files are opened with Pooling=False and a 30 second busy timeout. Without them, concurrent connections to
// the same SQLite file return SQLITE_BUSY immediately (pooled connections keep their locks between uses), which would
// make the tests fail on lock contention rather than on the seeding logic under test.
public sealed class EfStoreStartupRaceTests : IDisposable
{
    private readonly string _dir = ShardEnvironment.NewDirectory();

    private string CatalogConnection => ShardEnvironment.FileConnection(_dir, "catalog") + ";Pooling=False;Default Timeout=30";

    [Fact]
    public async Task ManyStoreInstancesInitialiseConcurrently()
    {
        var stores = Enumerable.Range(0, 16).Select(_ => new EfShardMapStore(CatalogConnection, (b, cs) => b.UseSqlite(cs))).ToList();
        try
        {
            var maps = await Task.WhenAll(stores.Select(s => s.GetMapAsync()));

            Assert.All(maps, map => Assert.Equal(0, map.Version));
        }
        finally
        {
            stores.ForEach(s => s.Dispose());
        }
    }

    [Fact]
    public async Task ConcurrentFirstMutationsDoNotLoseVersionRow()
    {
        const int writerCount = 8;
        var stores = Enumerable.Range(0, writerCount).Select(_ => new EfShardMapStore(CatalogConnection, (b, cs) => b.UseSqlite(cs))).ToList();
        try
        {
            var shards = Enumerable.Range(1, writerCount).Select(i => new ShardInfo($"shard{i}", ShardEnvironment.FileConnection(_dir, $"shard{i}"))).ToList();
            var results = await Task.WhenAll(stores.Select((store, i) => AddShardOrCaptureAsync(store, shards[i])));

            // Only the documented retryable outcomes may surface; a DbUpdateException here means the seed row was lost or raced.
            var failures = results.Where(r => r is not null).Select(r => r!).ToList();
            Assert.All(failures, ex => Assert.True(
                ex is ShardMapConcurrencyException || IsSqliteBusy(ex),
                $"Unexpected failure type: {ex.GetType().FullName}: {ex.Message}"));

            // Retry the failed writes sequentially; each of them must now succeed.
            for (var i = 0; i < writerCount; i++)
            {
                if (results[i] is not null)
                {
                    await stores[i].AddShardAsync(shards[i]);
                }
            }

            var map = await stores[0].GetMapAsync();
            Assert.Equal(writerCount, map.Shards.Count);
            Assert.Equal(writerCount, map.Version);
        }
        finally
        {
            stores.ForEach(s => s.Dispose());
        }
    }

    [Fact]
    public async Task SeedIsIdempotentAcrossProcessRestarts()
    {
        using (var first = new EfShardMapStore(CatalogConnection, (b, cs) => b.UseSqlite(cs)))
        {
            await first.AddShardAsync(new ShardInfo("shard1", ShardEnvironment.FileConnection(_dir, "shard1")));
        }

        for (var restart = 0; restart < 3; restart++)
        {
            using var store = new EfShardMapStore(CatalogConnection, (b, cs) => b.UseSqlite(cs));
            var map = await store.GetMapAsync();
            Assert.Equal(1, map.Version);
        }
    }

    [Fact]
    public async Task StrayVersionRowWithOtherIdIsNotMistakenForSeed()
    {
        var options = new DbContextOptionsBuilder<ShardCatalogDbContext>().UseSqlite(CatalogConnection).Options;
        await using (var setup = new ShardCatalogDbContext(options))
        {
            await setup.Database.EnsureCreatedAsync();
            await setup.Database.ExecuteSqlRawAsync("INSERT INTO shard_map_version (Id, Version) VALUES (2, 0)");
        }

        using var store = new EfShardMapStore(CatalogConnection, (b, cs) => b.UseSqlite(cs));
        var map = await store.GetMapAsync();

        Assert.Equal(0, map.Version);
    }

    private static async Task<Exception?> AddShardOrCaptureAsync(EfShardMapStore store, ShardInfo shard)
    {
        try
        {
            await store.AddShardAsync(shard);
            return null;
        }
        catch (Exception ex)
        {
            return ex;
        }
    }

    private static bool IsSqliteBusy(Exception exception) =>
        exception is SqliteException { SqliteErrorCode: 5 or 6 };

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
