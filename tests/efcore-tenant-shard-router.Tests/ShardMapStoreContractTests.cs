using EfCoreTenantShardRouter.Catalog;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;

namespace EfCoreTenantShardRouter.Tests;

public abstract class ShardMapStoreContractTests : IDisposable
{
    protected abstract IShardMapStore Store { get; }

    public virtual void Dispose() => GC.SuppressFinalize(this);

    [Fact]
    public async Task EmptyStoreHasVersionZero()
    {
        var map = await Store.GetMapAsync();
        Assert.Equal(0, map.Version);
        Assert.Empty(map.Shards);
        Assert.Empty(map.Tenants);
    }

    [Fact]
    public async Task EveryChangeIncrementsVersion()
    {
        await Store.AddShardAsync(new ShardInfo("a", "Data Source=a.db"));
        var v1 = (await Store.GetMapAsync()).Version;
        await Store.AssignTenantAsync("t1", "a");
        var v2 = (await Store.GetMapAsync()).Version;
        await Store.SetTenantReadOnlyAsync("t1", true);
        var map = await Store.GetMapAsync();
        Assert.True(v2 > v1);
        Assert.True(map.Version > v2);
        Assert.True(map.TryGetAssignment("t1", out var a));
        Assert.Equal(map.Version, a.Version);
        Assert.True(a.IsReadOnly);
    }

    [Fact]
    public async Task AssignToUnknownShardThrows()
    {
        await Assert.ThrowsAsync<UnknownShardException>(() => Store.AssignTenantAsync("t1", "missing"));
    }

    [Fact]
    public async Task DoubleAssignThrows()
    {
        await Store.AddShardAsync(new ShardInfo("a", "Data Source=a.db"));
        await Store.AssignTenantAsync("t1", "a");
        await Assert.ThrowsAsync<ShardMapConcurrencyException>(() => Store.AssignTenantAsync("t1", "a"));
    }

    [Fact]
    public async Task ReassignIsCompareAndSwap()
    {
        await Store.AddShardAsync(new ShardInfo("a", "Data Source=a.db"));
        await Store.AddShardAsync(new ShardInfo("b", "Data Source=b.db"));
        await Store.AssignTenantAsync("t1", "a");

        await Assert.ThrowsAsync<ShardMapConcurrencyException>(() => Store.ReassignTenantAsync("t1", "b", "a"));
        await Store.ReassignTenantAsync("t1", "a", "b");

        var map = await Store.GetMapAsync();
        Assert.Equal("b", map.GetShardForTenant("t1").Name);
    }

    [Fact]
    public async Task ReadOnlyOnUnknownTenantThrows()
    {
        await Assert.ThrowsAsync<TenantNotAssignedException>(() => Store.SetTenantReadOnlyAsync("ghost", true));
    }

    [Fact]
    public async Task RemoveTenantReportsExistence()
    {
        await Store.AddShardAsync(new ShardInfo("a", "Data Source=a.db"));
        await Store.AssignTenantAsync("t1", "a");
        Assert.True(await Store.RemoveTenantAsync("t1"));
        Assert.False(await Store.RemoveTenantAsync("t1"));
        Assert.False((await Store.GetMapAsync()).TryGetAssignment("t1", out _));
    }

    [Fact]
    public async Task AddShardTwiceUpdatesConnectionString()
    {
        await Store.AddShardAsync(new ShardInfo("a", "Data Source=a.db"));
        await Store.AddShardAsync(new ShardInfo("a", "Data Source=a2.db"));
        var map = await Store.GetMapAsync();
        Assert.Single(map.Shards);
        Assert.Equal("Data Source=a2.db", map.GetShard("a").ConnectionString);
    }

    [Fact]
    public async Task RemovingMissingTenantDoesNotBumpVersion()
    {
        await Store.AddShardAsync(new ShardInfo("a", "Data Source=a.db"));
        await Store.AssignTenantAsync("t1", "a");
        var before = await Store.GetMapAsync();

        Assert.False(await Store.RemoveTenantAsync("ghost"));

        Assert.Equal(before.Version, (await Store.GetMapAsync()).Version);
    }

    [Fact]
    public async Task ReAddingShardWithSameConnectionStringDoesNotBumpVersion()
    {
        await Store.AddShardAsync(new ShardInfo("a", "Data Source=a.db"));
        var before = (await Store.GetMapAsync()).Version;

        await Store.AddShardAsync(new ShardInfo("a", "Data Source=a.db"));

        Assert.Equal(before, (await Store.GetMapAsync()).Version);
    }

    [Fact]
    public async Task ReAddingShardWithNewConnectionStringBumpsOnce()
    {
        await Store.AddShardAsync(new ShardInfo("a", "Data Source=a.db"));
        var before = (await Store.GetMapAsync()).Version;

        await Store.AddShardAsync(new ShardInfo("a", "Data Source=a2.db"));

        var map = await Store.GetMapAsync();
        Assert.Equal(before + 1, map.Version);
        Assert.Equal("Data Source=a2.db", map.GetShard("a").ConnectionString);
    }

    [Fact]
    public async Task SettingSameReadOnlyValueDoesNotBumpVersionOrTenantVersion()
    {
        await Store.AddShardAsync(new ShardInfo("a", "Data Source=a.db"));
        await Store.AssignTenantAsync("t1", "a");
        await Store.SetTenantReadOnlyAsync("t1", true);
        var before = await Store.GetMapAsync();
        var tenantVersion = before.Tenants.Single(t => t.TenantId == "t1").Version;

        await Store.SetTenantReadOnlyAsync("t1", true);
        await Store.SetTenantReadOnlyAsync("t1", true);

        var map = await Store.GetMapAsync();
        Assert.Equal(before.Version, map.Version);
        Assert.Equal(tenantVersion, map.Tenants.Single(t => t.TenantId == "t1").Version);
        Assert.True(map.IsTenantReadOnly("t1"));
    }

    [Fact]
    public async Task ReassignToSameShardIsNoOp()
    {
        await Store.AddShardAsync(new ShardInfo("a", "Data Source=a.db"));
        await Store.AddShardAsync(new ShardInfo("b", "Data Source=b.db"));
        await Store.AssignTenantAsync("t1", "a");
        var before = await Store.GetMapAsync();
        var tenantVersion = before.Tenants.Single(t => t.TenantId == "t1").Version;

        await Store.ReassignTenantAsync("t1", "a", "a");

        var map = await Store.GetMapAsync();
        Assert.Equal(before.Version, map.Version);
        Assert.Equal(tenantVersion, map.Tenants.Single(t => t.TenantId == "t1").Version);
        Assert.Equal("a", map.GetShardForTenant("t1").Name);
        await Assert.ThrowsAsync<ShardMapConcurrencyException>(() => Store.ReassignTenantAsync("t1", "b", "b"));
    }

    [Fact]
    public async Task InvalidShardIsRejected()
    {
        await Assert.ThrowsAsync<ArgumentException>(() => Store.AddShardAsync(new ShardInfo(" ", "x")));
        await Assert.ThrowsAsync<ArgumentException>(() => Store.AddShardAsync(new ShardInfo("a", "")));
    }

    public static TheoryData<string?> InvalidIds => new()
    {
        null,
        "",
        "  ",
        " acme",
        "acme ",
        "a\nb",
        "a\0b",
        new string('x', 129),
    };

    [Theory]
    [MemberData(nameof(InvalidIds))]
    public async Task InvalidIdsAreRejectedEverywhere(string? id)
    {
        await Store.AddShardAsync(new ShardInfo("a", "Data Source=a.db"));
        var before = (await Store.GetMapAsync()).Version;

        await Assert.ThrowsAnyAsync<ArgumentException>(() => Store.AssignTenantAsync(id!, "a"));
        await Assert.ThrowsAnyAsync<ArgumentException>(() => Store.SetTenantReadOnlyAsync(id!, true));
        await Assert.ThrowsAnyAsync<ArgumentException>(() => Store.ReassignTenantAsync(id!, "a", "a"));
        await Assert.ThrowsAnyAsync<ArgumentException>(() => Store.RemoveTenantAsync(id!));
        await Assert.ThrowsAnyAsync<ArgumentException>(() => Store.AddShardAsync(new ShardInfo(id!, "Data Source=x.db")));

        Assert.Equal(before, (await Store.GetMapAsync()).Version);
    }

    [Fact]
    public async Task MaxLengthIdIsAccepted()
    {
        var shard = new string('s', 128);
        var tenant = new string('t', 128);
        await Store.AddShardAsync(new ShardInfo(shard, "Data Source=a.db"));
        await Store.AssignTenantAsync(tenant, shard);

        var map = await Store.GetMapAsync();
        Assert.Equal(shard, map.GetShard(shard).Name);
        Assert.Equal(shard, map.GetShardForTenant(tenant).Name);
    }

    [Fact]
    public async Task UnicodeIdsAreAccepted()
    {
        await Store.AddShardAsync(new ShardInfo("テナント-1", "Data Source=a.db"));
        await Store.AssignTenantAsync("o'brien", "テナント-1");
        await Store.AssignTenantAsync("テナント-1", "テナント-1");

        var map = await Store.GetMapAsync();
        Assert.Equal("テナント-1", map.GetShardForTenant("o'brien").Name);
        Assert.Equal("テナント-1", map.GetShardForTenant("テナント-1").Name);
    }
}

public sealed class InMemoryShardMapStoreTests : ShardMapStoreContractTests
{
    protected override IShardMapStore Store { get; } = new InMemoryShardMapStore();
}

public sealed class EfShardMapStoreTests : ShardMapStoreContractTests
{
    private readonly string _dir = ShardEnvironment.NewDirectory();
    private readonly EfShardMapStore _store;

    public EfShardMapStoreTests()
    {
        _store = new EfShardMapStore(ShardEnvironment.FileConnection(_dir, "catalog"), (b, cs) => b.UseSqlite(cs));
    }

    protected override IShardMapStore Store => _store;

    [Fact]
    public async Task MapSurvivesNewStoreInstance()
    {
        await _store.AddShardAsync(new ShardInfo("a", "Data Source=a.db"));
        await _store.AssignTenantAsync("t1", "a");
        await _store.SetTenantReadOnlyAsync("t1", true);

        using var reopened = new EfShardMapStore(ShardEnvironment.FileConnection(_dir, "catalog"), (b, cs) => b.UseSqlite(cs));
        var map = await reopened.GetMapAsync();
        Assert.Equal("a", map.GetShardForTenant("t1").Name);
        Assert.True(map.IsTenantReadOnly("t1"));
        Assert.Equal((await _store.GetMapAsync()).Version, map.Version);
    }

    public override void Dispose()
    {
        _store.Dispose();
        SqliteConnection.ClearAllPools();
        Directory.Delete(_dir, recursive: true);
        base.Dispose();
    }
}

public sealed class EfShardMapStoreBootstrapTests : IDisposable
{
    private readonly string _dir = ShardEnvironment.NewDirectory();

    [Fact]
    public async Task CatalogIsCreatedInsideDatabaseThatAlreadyHasTables()
    {
        var connection = ShardEnvironment.FileConnection(_dir, "catalog");
        await using (var existing = new SqliteConnection(connection))
        {
            await existing.OpenAsync();
            await using var command = existing.CreateCommand();
            command.CommandText = "CREATE TABLE unrelated (id INTEGER PRIMARY KEY); INSERT INTO unrelated VALUES (1);";
            await command.ExecuteNonQueryAsync();
        }

        using var store = new EfShardMapStore(connection, (b, cs) => b.UseSqlite(cs));
        var map = await store.GetMapAsync();
        Assert.Equal(0, map.Version);
        Assert.Empty(map.Shards);

        await store.AddShardAsync(new ShardInfo("a", "Data Source=a.db"));

        await using var check = new SqliteConnection(connection);
        await check.OpenAsync();
        await using var count = check.CreateCommand();
        count.CommandText = "SELECT COUNT(*) FROM unrelated";
        Assert.Equal(1L, await count.ExecuteScalarAsync());
    }

    [Fact]
    public async Task TwoStoresBootstrappingConcurrentlyBothSucceed()
    {
        var connection = ShardEnvironment.FileConnection(_dir, "catalog") + ";Default Timeout=30";
        var stores = Enumerable.Range(0, 8).Select(_ => new EfShardMapStore(connection, (b, cs) => b.UseSqlite(cs))).ToList();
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
    public async Task EnsureCreatedIsIdempotent()
    {
        var connection = ShardEnvironment.FileConnection(_dir, "catalog");
        using var first = new EfShardMapStore(connection, (b, cs) => b.UseSqlite(cs));
        await first.EnsureCreatedAsync();
        await first.EnsureCreatedAsync();
        await first.EnsureCreatedAsync();
        using var second = new EfShardMapStore(connection, (b, cs) => b.UseSqlite(cs));
        await second.EnsureCreatedAsync();

        await using var check = new SqliteConnection(connection);
        await check.OpenAsync();
        await using var count = check.CreateCommand();
        count.CommandText = "SELECT COUNT(*) FROM shard_map_version";
        Assert.Equal(1L, await count.ExecuteScalarAsync());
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
