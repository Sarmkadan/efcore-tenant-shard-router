using System.Globalization;

namespace EfCoreTenantShardRouter.Tests;

public sealed class TenantRowCopierTests
{
    [Fact]
    public void NormalizeGuidUsesCanonicalLowercaseForm()
    {
        var upper = Guid.Parse("3F2504E0-4F89-11D3-9A0C-0305E82C3301");

        Assert.Equal("g:3f2504e0-4f89-11d3-9a0c-0305e82c3301", TenantRowCopier.Normalize(upper));
        Assert.Equal(TenantRowCopier.Normalize(upper), TenantRowCopier.Normalize(Guid.Parse("3f2504e0-4f89-11d3-9a0c-0305e82c3301")));
        Assert.NotEqual(TenantRowCopier.Normalize(upper), TenantRowCopier.Normalize(Guid.NewGuid()));
        Assert.NotEqual(TenantRowCopier.Normalize(upper), TenantRowCopier.Normalize(upper.ToString()));
    }

    [Fact]
    public void NormalizeDateTimeOffsetKeepsInstantAndOffset()
    {
        var utc = new DateTimeOffset(2026, 1, 1, 12, 0, 0, TimeSpan.Zero);
        var sameInstantPlusOne = utc.ToOffset(TimeSpan.FromHours(1));

        Assert.Equal("t:2026-01-01T12:00:00.0000000+00:00", TenantRowCopier.Normalize(utc));
        Assert.Equal("t:2026-01-01T13:00:00.0000000+01:00", TenantRowCopier.Normalize(sameInstantPlusOne));
        Assert.NotEqual(TenantRowCopier.Normalize(utc), TenantRowCopier.Normalize(sameInstantPlusOne));
    }

    [Fact]
    public void NormalizeDateTimeOffsetIsCultureInvariant()
    {
        var value = new DateTimeOffset(2026, 1, 1, 12, 0, 0, TimeSpan.Zero);
        var previous = Thread.CurrentThread.CurrentCulture;
        try
        {
            Thread.CurrentThread.CurrentCulture = new CultureInfo("de-DE");
            Assert.Equal("t:2026-01-01T12:00:00.0000000+00:00", TenantRowCopier.Normalize(value));
        }
        finally
        {
            Thread.CurrentThread.CurrentCulture = previous;
        }
    }

    [Fact]
    public void NormalizeBoolUsesIntegerEncoding()
    {
        Assert.Equal("i:1", TenantRowCopier.Normalize(true));
        Assert.Equal("i:0", TenantRowCopier.Normalize(false));
        Assert.NotEqual(TenantRowCopier.Normalize(true), TenantRowCopier.Normalize(false));
        Assert.NotEqual(TenantRowCopier.Normalize(false), TenantRowCopier.Normalize(DBNull.Value));
    }

    [Fact]
    public void NormalizeByteArrayUsesBase64()
    {
        Assert.Equal("b:AQID", TenantRowCopier.Normalize(new byte[] { 1, 2, 3 }));
        Assert.Equal("b:", TenantRowCopier.Normalize(Array.Empty<byte>()));
        Assert.NotEqual(TenantRowCopier.Normalize(new byte[] { 1, 2, 3 }), TenantRowCopier.Normalize(new byte[] { 1, 2, 4 }));
        Assert.NotEqual(TenantRowCopier.Normalize(new byte[] { 1, 2, 3 }), TenantRowCopier.Normalize("AQID"));
        Assert.NotEqual(TenantRowCopier.Normalize(Array.Empty<byte>()), TenantRowCopier.Normalize(null));
    }
}
