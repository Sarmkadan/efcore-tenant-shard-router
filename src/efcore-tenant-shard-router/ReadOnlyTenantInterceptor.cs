using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;

namespace EfCoreTenantShardRouter;

/// <summary>
/// Rejects <c>SaveChanges</c> calls that would write rows of a tenant currently fenced read-only.
/// </summary>
public sealed class ReadOnlyTenantInterceptor(IShardMapStore store, ShardKeyDescriptor shardKey) : SaveChangesInterceptor
{
    public override InterceptionResult<int> SavingChanges(DbContextEventData eventData, InterceptionResult<int> result)
    {
        ArgumentNullException.ThrowIfNull(eventData);
        var tenants = CollectTenants(eventData.Context);
        if (tenants.Count > 0)
        {
            var map = store.GetMapAsync().GetAwaiter().GetResult();
            Check(map, tenants);
        }

        return result;
    }

    public override async ValueTask<InterceptionResult<int>> SavingChangesAsync(
        DbContextEventData eventData,
        InterceptionResult<int> result,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(eventData);
        var tenants = CollectTenants(eventData.Context);
        if (tenants.Count > 0)
        {
            var map = await store.GetMapAsync(cancellationToken).ConfigureAwait(false);
            Check(map, tenants);
        }

        return result;
    }

    private static void Check(ShardMap map, HashSet<string> tenants)
    {
        foreach (var tenant in tenants)
        {
            if (map.IsTenantReadOnly(tenant))
            {
                throw new TenantReadOnlyException(tenant);
            }
        }
    }

    private HashSet<string> CollectTenants(DbContext? context)
    {
        var tenants = new HashSet<string>(StringComparer.Ordinal);
        if (context is null)
        {
            return tenants;
        }

        foreach (var entry in context.ChangeTracker.Entries())
        {
            if (entry.State is not (EntityState.Added or EntityState.Modified or EntityState.Deleted))
            {
                continue;
            }

            if (!shardKey.TryGetTenantId(entry.Entity, out var tenant))
            {
                continue;
            }

            if (tenant is not null)
            {
                tenants.Add(tenant);
            }

            if (entry.State == EntityState.Modified &&
                entry.Metadata.FindProperty(shardKey.PropertyName) is { } prop &&
                entry.OriginalValues[prop] is string original)
            {
                tenants.Add(original);
            }
        }

        return tenants;
    }
}
