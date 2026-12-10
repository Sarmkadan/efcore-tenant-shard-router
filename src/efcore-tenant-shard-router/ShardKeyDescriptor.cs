using System.Linq.Expressions;
using System.Reflection;

namespace EfCoreTenantShardRouter;

/// <summary>
/// Describes how to read the tenant id from tenant-owned entities: the marker type
/// (usually an interface such as <c>ITenantOwned</c>) and the property holding the id.
/// </summary>
public sealed class ShardKeyDescriptor
{
    private readonly Func<object, string?> _getter;

    private ShardKeyDescriptor(Type ownerType, string propertyName, Func<object, string?> getter)
    {
        OwnerType = ownerType;
        PropertyName = propertyName;
        _getter = getter;
    }

    public Type OwnerType { get; }

    public string PropertyName { get; }

    public static ShardKeyDescriptor Create<T>(Expression<Func<T, string>> selector)
    {
        ArgumentNullException.ThrowIfNull(selector);
        var body = selector.Body is UnaryExpression { NodeType: ExpressionType.Convert } u ? u.Operand : selector.Body;
        if (body is not MemberExpression { Member: PropertyInfo property } member || member.Expression != selector.Parameters[0])
        {
            throw new ArgumentException("The shard key must be a direct property access such as e => e.TenantId.", nameof(selector));
        }

        var compiled = selector.Compile();
        return new ShardKeyDescriptor(typeof(T), property.Name, o => compiled((T)o));
    }

    public bool Applies(Type clrType) => OwnerType.IsAssignableFrom(clrType);

    public bool TryGetTenantId(object entity, out string? tenantId)
    {
        ArgumentNullException.ThrowIfNull(entity);
        if (!Applies(entity.GetType()))
        {
            tenantId = null;
            return false;
        }

        tenantId = _getter(entity);
        return true;
    }
}
