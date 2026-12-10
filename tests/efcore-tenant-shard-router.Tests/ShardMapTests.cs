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
    public void AssignmentToMissingShardThrows()
    {
        var map = new ShardMap(1, [], [new TenantAssignment("t1", "gone", false, 1)]);
        Assert.Throws<UnknownShardException>(() => map.GetShardForTenant("t1"));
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
