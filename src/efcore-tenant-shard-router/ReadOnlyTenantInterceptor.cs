using System.Runtime.CompilerServices;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;

namespace EfCoreTenantShardRouter;

/// <summary>
/// Rejects <c>SaveChanges</c> calls that would write rows of a tenant currently fenced read-only.
/// Tracks saves that passed the check so a tenant move can wait for them to finish before copying.
/// </summary>
public sealed class ReadOnlyTenantInterceptor(IShardMapStore store, ShardKeyDescriptor shardKey) : SaveChangesInterceptor
{
    private readonly InFlightSaves _inFlight = new();
    private readonly ConditionalWeakTable<DbContext, string[]> _pending = new();

    public override InterceptionResult<int> SavingChanges(DbContextEventData eventData, InterceptionResult<int> result)
    {
        ArgumentNullException.ThrowIfNull(eventData);
        var tenants = CollectTenants(eventData.Context);
        if (tenants.Count > 0)
        {
            BeginTrackedSave(eventData.Context!, tenants);
            try
            {
                // Run on the thread pool so a store continuation cannot be posted to a blocked caller's SynchronizationContext.
                var map = Task.Run(() => store.GetMapAsync()).GetAwaiter().GetResult();
                Check(map, tenants);
            }
            catch
            {
                EndTrackedSave(eventData.Context);
                throw;
            }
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
            BeginTrackedSave(eventData.Context!, tenants);
            try
            {
                var map = await store.GetMapAsync(cancellationToken).ConfigureAwait(false);
                Check(map, tenants);
            }
            catch
            {
                EndTrackedSave(eventData.Context);
                throw;
            }
        }

        return result;
    }

    public override int SavedChanges(SaveChangesCompletedEventData eventData, int result)
    {
        EndTrackedSave(eventData.Context);
        return result;
    }

    public override ValueTask<int> SavedChangesAsync(
        SaveChangesCompletedEventData eventData,
        int result,
        CancellationToken cancellationToken = default)
    {
        EndTrackedSave(eventData.Context);
        return ValueTask.FromResult(result);
    }

    public override void SaveChangesFailed(DbContextErrorEventData eventData)
    {
        EndTrackedSave(eventData.Context);
    }

    public override Task SaveChangesFailedAsync(DbContextErrorEventData eventData, CancellationToken cancellationToken = default)
    {
        EndTrackedSave(eventData.Context);
        return Task.CompletedTask;
    }

    /// <summary>
    /// Waits until no tracked <c>SaveChanges</c> call for <paramref name="tenantId"/> is in flight.
    /// Returns <c>false</c> if the tenant still has in-flight saves when <paramref name="timeout"/> elapses.
    /// </summary>
    /// <remarks>Only saves that passed the read-only check after the tenant was fenced need draining; callers must fence first.</remarks>
    internal Task<bool> WaitForDrainAsync(string tenantId, TimeSpan timeout, CancellationToken ct) =>
        _inFlight.WaitForDrainAsync(tenantId, timeout, ct);

    private void BeginTrackedSave(DbContext context, HashSet<string> tenants)
    {
        // A save that never reported completion (for example one aborted by another interceptor) must not hold the tenant forever.
        EndTrackedSave(context);
        var tenantList = tenants.ToArray();
        _inFlight.Enter(tenantList);
        _pending.AddOrUpdate(context, tenantList);
    }

    private void EndTrackedSave(DbContext? context)
    {
        if (context is not null && _pending.TryGetValue(context, out var tenants))
        {
            _pending.Remove(context);
            _inFlight.Exit(tenants);
        }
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

    private sealed class InFlightSaves
    {
        private readonly object _gate = new();
        private readonly Dictionary<string, TenantDrain> _drains = new(StringComparer.Ordinal);

        public void Enter(IEnumerable<string> tenants)
        {
            lock (_gate)
            {
                foreach (var tenant in tenants)
                {
                    if (!_drains.TryGetValue(tenant, out var drain))
                    {
                        drain = new TenantDrain();
                        _drains.Add(tenant, drain);
                    }

                    drain.Count++;
                }
            }
        }

        public void Exit(IEnumerable<string> tenants)
        {
            lock (_gate)
            {
                foreach (var tenant in tenants)
                {
                    if (!_drains.TryGetValue(tenant, out var drain))
                    {
                        continue;
                    }

                    if (--drain.Count == 0)
                    {
                        _drains.Remove(tenant);
                        drain.Idle.TrySetResult();
                    }
                }
            }
        }

        public async Task<bool> WaitForDrainAsync(string tenantId, TimeSpan timeout, CancellationToken ct)
        {
            Task idle;
            lock (_gate)
            {
                if (!_drains.TryGetValue(tenantId, out var drain))
                {
                    return true;
                }

                idle = drain.Idle.Task;
            }

            var delay = Task.Delay(timeout, ct);
            if (await Task.WhenAny(idle, delay).ConfigureAwait(false) == idle)
            {
                return true;
            }

            ct.ThrowIfCancellationRequested();
            return false;
        }

        private sealed class TenantDrain
        {
            public int Count;

            public TaskCompletionSource Idle { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        }
    }
}
