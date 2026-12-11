namespace EfCoreTenantShardRouter.Tests;

public sealed class ShardMapTests
{
    private static ShardMap Sample() => new(
        7,
        [new ShardInfo("a", "cs-a"), new ShardInfo("b", "cs-b")],
        [new TenantAssignment("t1", "a", false, 3), new TenantAssignment("t2", "b", true, 5), new TenantAssignment("t3", "a", false, 6)]);

    [Fact]
    public void ResolvesShardForTenant()
    {
        var map = Sample();
        Assert.Equal("cs-b", map.GetShardForTenant("t2").ConnectionString);
        Assert.Equal(7, map.Version);
    }

    [Fact]
    public void UnknownTenantThrowsTypedException()
    {
        var ex = Assert.Throws<TenantNotAssignedException>(() => Sample().GetShardForTenant("nope"));
        Assert.Equal("nope", ex.TenantId);
    }

    [Fact]
    public void DuplicateShardNameIsRejectedWithName()
    {
        var ex = Assert.Throws<ArgumentException>(() => new ShardMap(1, [new ShardInfo("eu-1", "cs-1"), new ShardInfo("eu-1", "cs-2")], []));
        Assert.Equal("shards", ex.ParamName);
        Assert.Contains("eu-1", ex.Message);
    }

    [Fact]
    public void DuplicateTenantIdIsRejectedWithId()
    {
        var ex = Assert.Throws<ArgumentException>(() => new ShardMap(
            1,
            [new ShardInfo("a", "cs-a")],
            [new TenantAssignment("acme", "a", false, 1), new TenantAssignment("acme", "a", true, 2)]));
        Assert.Equal("tenants", ex.ParamName);
        Assert.Contains("acme", ex.Message);
    }

    [Fact]
    public void TenantOnUnknownShardIsRejectedAtConstruction()
    {
        var ex = Assert.Throws<ArgumentException>(() => new ShardMap(
            1,
            [new ShardInfo("eu-1", "cs-1")],
            [new TenantAssignment("acme", "eu-9", false, 1)]));
        Assert.Equal("tenants", ex.ParamName);
        Assert.Contains("acme", ex.Message);
        Assert.Contains("eu-9", ex.Message);
    }

    [Fact]
    public void NullElementIsRejected()
    {
        var shardEx = Assert.Throws<ArgumentException>(() => new ShardMap(1, [new ShardInfo("a", "cs-a"), null!], []));
        Assert.Equal("shards", shardEx.ParamName);

        var tenantEx = Assert.Throws<ArgumentException>(() => new ShardMap(1, [new ShardInfo("a", "cs-a")], [null!]));
        Assert.Equal("tenants", tenantEx.ParamName);
    }

    [Fact]
    public void ShardNamesAreCaseSensitive()
    {
        var map = new ShardMap(1, [new ShardInfo("EU-1", "cs-upper"), new ShardInfo("eu-1", "cs-lower")], []);
        Assert.Equal(2, map.Shards.Count);
        Assert.Equal("cs-upper", map.GetShard("EU-1").ConnectionString);
        Assert.Equal("cs-lower", map.GetShard("eu-1").ConnectionString);
    }

    [Fact]
    public void EmptyMapIsValid()
    {
        var map = new ShardMap(0, [], []);
        Assert.Empty(map.Shards);
        Assert.Empty(map.Tenants);
        Assert.False(map.TryGetShard("any", out _));
        Assert.False(map.TryGetAssignment("any", out _));
    }

    [Fact]
    public void ReportsReadOnlyAndTenantsPerShard()
    {
        var map = Sample();
        Assert.True(map.IsTenantReadOnly("t2"));
        Assert.False(map.IsTenantReadOnly("t1"));
        Assert.False(map.IsTenantReadOnly("unknown"));
        Assert.Equal(["t1", "t3"], map.TenantsOnShard("a"));
    }

    [Fact]
    public void ShardInfoToStringRedactsConnectionString()
    {
        var shard = new ShardInfo("eu-1", "Server=db;User Id=app;Password=hunter2");

        var text = shard.ToString();
        Assert.Contains("eu-1", text);
        Assert.Contains("***", text);
        Assert.DoesNotContain("hunter2", text);
        Assert.DoesNotContain("Server=db", text);

        var interpolated = $"{shard}";
        Assert.DoesNotContain("hunter2", interpolated);
        Assert.DoesNotContain("Server=db", interpolated);

        var map = new ShardMap(1, [shard], []);
        var joined = string.Join(",", map.Shards);
        Assert.Contains("eu-1", joined);
        Assert.Contains("***", joined);
        Assert.DoesNotContain("hunter2", joined);
        Assert.DoesNotContain("Server=db", joined);
    }

    [Fact]
    public void ShardInfoEqualityAndWithStillUseConnectionString()
    {
        var a = new ShardInfo("eu-1", "cs-1");
        var b = new ShardInfo("eu-1", "cs-2");
        Assert.NotEqual(a, b);
        Assert.Equal(new ShardInfo("eu-1", "cs-1"), a);

        var changed = a with { ConnectionString = "x" };
        Assert.Equal("x", changed.ConnectionString);
        Assert.Equal("eu-1", changed.Name);
    }

    [Fact]
    public void ShardKeyMustBeDirectPropertyAccess()
    {
        Assert.Throws<ArgumentException>(() => ShardKeyDescriptor.Create<Customer>(c => c.Name + "x"));
        var key = ShardKeyDescriptor.Create<ITenantOwned>(e => e.TenantId);
        Assert.Equal("TenantId", key.PropertyName);
        Assert.True(key.TryGetTenantId(new Order { TenantId = "t9" }, out var tenant));
        Assert.Equal("t9", tenant);
        Assert.False(key.TryGetTenantId(new Country(), out _));
    }

    [Fact]
    public void ChecksumNormalizationIsCultureInvariant()
    {
        var previous = Thread.CurrentThread.CurrentCulture;
        try
        {
            Thread.CurrentThread.CurrentCulture = new System.Globalization.CultureInfo("de-DE");
            Assert.Equal("d:1.5", TenantRowCopier.Normalize(1.5d));
            Assert.Equal("m:10.25", TenantRowCopier.Normalize(10.25m));
        }
        finally
        {
            Thread.CurrentThread.CurrentCulture = previous;
        }

        Assert.NotEqual(TenantRowCopier.Normalize(DBNull.Value), TenantRowCopier.Normalize(""));
        Assert.NotEqual(TenantRowCopier.Normalize(1L), TenantRowCopier.Normalize("1"));
    }
}
