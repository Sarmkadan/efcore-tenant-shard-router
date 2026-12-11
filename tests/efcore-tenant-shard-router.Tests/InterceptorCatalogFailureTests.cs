using System.Collections.Concurrent;
using System.Runtime.ExceptionServices;
using Microsoft.EntityFrameworkCore;

namespace EfCoreTenantShardRouter.Tests;

public sealed class InterceptorCatalogFailureTests
{
    [Fact]
    public async Task CatalogFailureSurfacesFromSaveChangesAsyncAndWritesNothing()
    {
        var faulty = new FaultyStore(new InMemoryShardMapStore());
        using var env = await ShardEnvironment.CreateAsync(shardCount: 1, wrapStore: _ => faulty);
        await env.Store.AssignTenantAsync("acme", "shard1");

        await using (var db = await env.Factory.CreateForTenantAsync("acme"))
        {
            db.Customers.Add(new Customer { TenantId = "acme", Name = "lost" });
            faulty.FailNext = true;
            var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => db.SaveChangesAsync());
            Assert.Equal("catalog down", ex.Message);
        }

        faulty.FailNext = false;
        Assert.Equal(0, await env.CountRowsAsync("shard1", "acme"));
    }

    [Fact]
    public async Task ChangeTrackerKeepsPendingEntitiesAfterFailure()
    {
        var faulty = new FaultyStore(new InMemoryShardMapStore());
        using var env = await ShardEnvironment.CreateAsync(shardCount: 1, wrapStore: _ => faulty);
        await env.Store.AssignTenantAsync("acme", "shard1");

        await using var db = await env.Factory.CreateForTenantAsync("acme");
        db.Customers.Add(new Customer { TenantId = "acme", Name = "retried" });

        faulty.FailNext = true;
        await Assert.ThrowsAsync<InvalidOperationException>(() => db.SaveChangesAsync());
        Assert.Equal(EntityState.Added, Assert.Single(db.ChangeTracker.Entries<Customer>()).State);

        faulty.FailNext = false;
        Assert.Equal(1, await db.SaveChangesAsync());
        Assert.Equal(EntityState.Unchanged, Assert.Single(db.ChangeTracker.Entries<Customer>()).State);
        Assert.Equal(1, await env.CountRowsAsync("shard1", "acme"));
    }

    [Fact]
    public async Task CancelledTokenIsHonouredByInterceptor()
    {
        var faulty = new FaultyStore(new InMemoryShardMapStore());
        using var env = await ShardEnvironment.CreateAsync(shardCount: 1, wrapStore: _ => faulty);
        await env.Store.AssignTenantAsync("acme", "shard1");

        await using var db = await env.Factory.CreateForTenantAsync("acme");
        db.Customers.Add(new Customer { TenantId = "acme", Name = "cancelled" });

        faulty.GateEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        faulty.Gate = new TaskCompletionSource();
        using var cts = new CancellationTokenSource();
        var save = db.SaveChangesAsync(cts.Token);

        await faulty.GateEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        cts.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => save);

        faulty.Gate = null;
        Assert.Equal(0, await env.CountRowsAsync("shard1", "acme"));
    }

    [Fact]
    public async Task SyncSaveChangesDoesNotDeadlockOnSingleThreadedContext()
    {
        var faulty = new FaultyStore(new InMemoryShardMapStore()) { YieldOnGetMap = true };
        using var env = await ShardEnvironment.CreateAsync(shardCount: 1, wrapStore: _ => faulty);
        await env.Store.AssignTenantAsync("acme", "shard1");

        await using var db = await env.Factory.CreateForTenantAsync("acme");
        db.Customers.Add(new Customer { TenantId = "acme", Name = "sync" });

        Exception? failure = null;
        var worker = new Thread(() =>
        {
            try
            {
                using var context = new SingleThreadSynchronizationContext();
                context.Run(() => db.SaveChanges());
            }
            catch (Exception ex)
            {
                failure = ex;
            }
        })
        {
            IsBackground = true,
        };

        worker.Start();
        Assert.True(worker.Join(TimeSpan.FromSeconds(5)), "Sync SaveChanges did not complete within 5 s; the interceptor deadlocked.");
        Assert.Null(failure);
        Assert.Equal(1, await env.CountRowsAsync("shard1", "acme"));
    }

    [Fact]
    public async Task ContextWithOnlyGlobalEntitiesNeverCallsTheStore()
    {
        var faulty = new FaultyStore(new InMemoryShardMapStore());
        using var env = await ShardEnvironment.CreateAsync(shardCount: 1, wrapStore: _ => faulty);

        await using var db = await env.Factory.CreateForShardAsync("shard1");
        db.Countries.Add(new Country { Code = "FR", Name = "France" });
        var before = faulty.GetMapCalls;
        Assert.Equal(1, await db.SaveChangesAsync());
        Assert.Equal(0, faulty.GetMapCalls - before);
    }

    [Fact]
    public async Task StoreIsCalledOncePerSaveChanges()
    {
        var faulty = new FaultyStore(new InMemoryShardMapStore());
        using var env = await ShardEnvironment.CreateAsync(shardCount: 1, wrapStore: _ => faulty);
        await env.Store.AssignTenantAsync("acme", "shard1");
        await env.Store.AssignTenantAsync("globex", "shard1");
        await env.Store.AssignTenantAsync("initech", "shard1");

        await using var db = await env.Factory.CreateForShardAsync("shard1");
        db.Customers.Add(new Customer { TenantId = "acme", Name = "a" });
        db.Customers.Add(new Customer { TenantId = "globex", Name = "g" });
        db.Customers.Add(new Customer { TenantId = "initech", Name = "i" });

        var before = faulty.GetMapCalls;
        Assert.Equal(3, await db.SaveChangesAsync());
        Assert.Equal(1, faulty.GetMapCalls - before);
    }

    /// <summary>
    /// A store decorator that can fail, stall or yield inside <see cref="GetMapAsync"/>.
    /// <see cref="FailNext"/> stays set until the test clears it.
    /// </summary>
    private sealed class FaultyStore(IShardMapStore inner) : IShardMapStore
    {
        public int GetMapCalls { get; private set; }

        public bool FailNext { get; set; }

        /// <summary>When set, the call waits on this source (honouring the caller's token) before delegating.</summary>
        public TaskCompletionSource? Gate { get; set; }

        /// <summary>Completed when a call reaches <see cref="Gate"/>.</summary>
        public TaskCompletionSource? GateEntered { get; set; }

        /// <summary>Yields through the caller's SynchronizationContext before delegating.</summary>
        public bool YieldOnGetMap { get; set; }

        public async Task<ShardMap> GetMapAsync(CancellationToken cancellationToken = default)
        {
            GetMapCalls++;
            if (FailNext)
            {
                throw new InvalidOperationException("catalog down");
            }

            if (Gate is { } gate)
            {
                GateEntered?.TrySetResult();
                await gate.Task.WaitAsync(cancellationToken);
            }

            if (YieldOnGetMap)
            {
                await Task.Yield();
            }

            return await inner.GetMapAsync(cancellationToken);
        }

        public Task AddShardAsync(ShardInfo shard, CancellationToken cancellationToken = default) =>
            inner.AddShardAsync(shard, cancellationToken);

        public Task AssignTenantAsync(string tenantId, string shardName, CancellationToken cancellationToken = default) =>
            inner.AssignTenantAsync(tenantId, shardName, cancellationToken);

        public Task SetTenantReadOnlyAsync(string tenantId, bool isReadOnly, CancellationToken cancellationToken = default) =>
            inner.SetTenantReadOnlyAsync(tenantId, isReadOnly, cancellationToken);

        public Task ReassignTenantAsync(string tenantId, string expectedShard, string newShard, CancellationToken cancellationToken = default) =>
            inner.ReassignTenantAsync(tenantId, expectedShard, newShard, cancellationToken);

        public Task<bool> RemoveTenantAsync(string tenantId, CancellationToken cancellationToken = default) =>
            inner.RemoveTenantAsync(tenantId, cancellationToken);
    }

    /// <summary>
    /// Runs posted work on the thread that calls <see cref="Run"/>. A blocking wait on that thread
    /// therefore starves any continuation posted back to it, as a UI or single-threaded app would.
    /// </summary>
    private sealed class SingleThreadSynchronizationContext : SynchronizationContext, IDisposable
    {
        private readonly BlockingCollection<(SendOrPostCallback Callback, object? State)> _queue = new();

        public override void Post(SendOrPostCallback d, object? state) => _queue.Add((d, state));

        public void Dispose() => _queue.Dispose();

        public void Run(Action work)
        {
            Exception? error = null;
            Post(_ =>
            {
                try
                {
                    work();
                }
                catch (Exception ex)
                {
                    error = ex;
                }
                finally
                {
                    _queue.CompleteAdding();
                }
            }, null);

            var previous = Current;
            SetSynchronizationContext(this);
            try
            {
                foreach (var (callback, state) in _queue.GetConsumingEnumerable())
                {
                    callback(state);
                }
            }
            finally
            {
                SetSynchronizationContext(previous);
            }

            if (error is not null)
            {
                ExceptionDispatchInfo.Throw(error);
            }
        }
    }
}
