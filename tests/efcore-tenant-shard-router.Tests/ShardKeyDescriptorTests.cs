namespace EfCoreTenantShardRouter.Tests;

public sealed class ShardKeyDescriptorTests
{
    public interface IOwned
    {
        string TenantId { get; }
    }

    public class Base : IOwned
    {
        public string TenantId { get; set; } = string.Empty;
    }

    public sealed class Derived : Base
    {
    }

    public sealed class Unrelated
    {
        public string TenantId { get; set; } = string.Empty;
    }

    public sealed class Owner
    {
        public string TenantId { get; set; } = string.Empty;
    }

    public sealed class Nested : IOwned
    {
        public Owner Owner { get; set; } = new();

        public string TenantId { get; set; } = string.Empty;
    }

    public sealed class FieldHolder
    {
        [System.Diagnostics.CodeAnalysis.SuppressMessage("Design", "CA1051:Do not declare visible instance fields", Justification = "A public field is the input under test; the descriptor must refuse it.")]
        public string TenantId = string.Empty;
    }

    public sealed class Flagged : IOwned
    {
        public bool IsPrimary { get; set; }

        public string TenantId { get; set; } = string.Empty;
    }

    [Fact]
    public void InterfaceSelectorExposesPropertyNameAndOwnerType()
    {
        var key = ShardKeyDescriptor.Create<IOwned>(e => e.TenantId);

        Assert.Equal("TenantId", key.PropertyName);
        Assert.Equal(typeof(IOwned), key.OwnerType);
    }

    [Fact]
    public void SelectorOnConcreteTypeWorks()
    {
        var key = ShardKeyDescriptor.Create<Base>(e => e.TenantId);

        Assert.Equal("TenantId", key.PropertyName);
        Assert.Equal(typeof(Base), key.OwnerType);
        Assert.True(key.TryGetTenantId(new Base { TenantId = "t1" }, out var tenant));
        Assert.Equal("t1", tenant);
    }

    [Fact]
    public void NestedPropertyIsRejected()
    {
        var ex = Assert.Throws<ArgumentException>(() => ShardKeyDescriptor.Create<Nested>(e => e.Owner.TenantId));

        Assert.Equal("selector", ex.ParamName);
        Assert.Equal("The shard key must be a direct property access such as e => e.TenantId. (Parameter 'selector')", ex.Message);
    }

    [Fact]
    public void MethodCallIsRejected()
    {
        var ex = Assert.Throws<ArgumentException>(() => ShardKeyDescriptor.Create<IOwned>(e => e.TenantId.ToLowerInvariant()));

        Assert.Equal("selector", ex.ParamName);
    }

    [Fact]
    public void ConstantAndCapturedVariableAreRejected()
    {
        var captured = "tenant";

        var constant = Assert.Throws<ArgumentException>(() => ShardKeyDescriptor.Create<IOwned>(e => "tenant"));
        var variable = Assert.Throws<ArgumentException>(() => ShardKeyDescriptor.Create<IOwned>(e => captured));

        Assert.Equal("selector", constant.ParamName);
        Assert.Equal("selector", variable.ParamName);
    }

    [Fact]
    public void FieldAccessIsRejected()
    {
        // Current behaviour: only PropertyInfo members are accepted, so a public field is refused.
        var ex = Assert.Throws<ArgumentException>(() => ShardKeyDescriptor.Create<FieldHolder>(e => e.TenantId));

        Assert.Equal("selector", ex.ParamName);
    }

    [Fact]
    public void ConditionalExpressionIsRejected()
    {
        var ex = Assert.Throws<ArgumentException>(() => ShardKeyDescriptor.Create<Flagged>(e => e.IsPrimary ? e.TenantId : "fallback"));

        Assert.Equal("selector", ex.ParamName);
    }

    [Fact]
    public void AppliesIsTrueForDerivedTypesAndFalseForUnrelated()
    {
        var key = ShardKeyDescriptor.Create<IOwned>(e => e.TenantId);

        Assert.True(key.Applies(typeof(Derived)));
        Assert.True(key.Applies(typeof(Base)));
        Assert.False(key.Applies(typeof(Unrelated)));
        Assert.False(key.Applies(typeof(object)));
    }

    [Fact]
    public void TryGetTenantIdReadsValueFromDerivedInstance()
    {
        var key = ShardKeyDescriptor.Create<Base>(e => e.TenantId);

        var applied = key.TryGetTenantId(new Derived { TenantId = "derived-tenant" }, out var tenant);

        Assert.True(applied);
        Assert.Equal("derived-tenant", tenant);
    }

    [Fact]
    public void TryGetTenantIdReturnsFalseForUnrelatedEntity()
    {
        var key = ShardKeyDescriptor.Create<IOwned>(e => e.TenantId);

        var applied = key.TryGetTenantId(new Unrelated { TenantId = "ignored" }, out var tenant);

        Assert.False(applied);
        Assert.Null(tenant);
    }

    [Fact]
    public void NullTenantIdIsReportedAsTrueWithNull()
    {
        var key = ShardKeyDescriptor.Create<IOwned>(e => e.TenantId);
        var entity = new Base { TenantId = null! };

        var applied = key.TryGetTenantId(entity, out var tenant);

        Assert.True(applied);
        Assert.Null(tenant);
    }

    [Fact]
    public void NullEntityThrows()
    {
        var key = ShardKeyDescriptor.Create<IOwned>(e => e.TenantId);

        Assert.Throws<ArgumentNullException>(() => key.TryGetTenantId(null!, out _));
        Assert.Throws<ArgumentNullException>(() => ShardKeyDescriptor.Create<IOwned>(null!));
    }

    [Fact]
    public void DescriptorIsSafeToShareAcrossThreads()
    {
        var key = ShardKeyDescriptor.Create<IOwned>(e => e.TenantId);
        var entities = Enumerable.Range(0, 10_000)
            .Select(i => (Entity: (IOwned)new Base { TenantId = $"t{i}" }, Expected: $"t{i}"))
            .ToArray();
        var mismatches = 0;

        Parallel.For(0, entities.Length, i =>
        {
            var (entity, expected) = entities[i];
            if (!key.TryGetTenantId(entity, out var tenant) || tenant != expected)
            {
                Interlocked.Increment(ref mismatches);
            }
        });

        Assert.Equal(0, mismatches);
    }
}
