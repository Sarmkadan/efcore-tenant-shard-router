using Microsoft.EntityFrameworkCore;

namespace EfCoreTenantShardRouter;

/// <summary>
/// Applies the schema to every shard sequentially. Stops at the first failing shard.
/// </summary>
public sealed class ShardMigrator<TContext>(ShardedDbContextFactory<TContext> factory)
    where TContext : DbContext
{
    /// <summary>Runs EF Core migrations on every shard in name order; returns the shards processed.</summary>
    public Task<IReadOnlyList<string>> MigrateAllAsync(CancellationToken cancellationToken = default) =>
        ForEachShardAsync((db, ct) => db.Database.MigrateAsync(ct), cancellationToken);

    /// <summary>Creates the schema with <c>EnsureCreated</c> on every shard (for apps without migrations).</summary>
    public Task<IReadOnlyList<string>> EnsureCreatedAllAsync(CancellationToken cancellationToken = default) =>
        ForEachShardAsync((db, ct) => db.Database.EnsureCreatedAsync(ct), cancellationToken);

    private async Task<IReadOnlyList<string>> ForEachShardAsync(Func<TContext, CancellationToken, Task> action, CancellationToken cancellationToken)
    {
        var map = await factory.Store.GetMapAsync(cancellationToken).ConfigureAwait(false);
        var done = new List<string>();
        foreach (var shard in map.Shards.OrderBy(s => s.Name, StringComparer.Ordinal))
        {
            cancellationToken.ThrowIfCancellationRequested();
            await using var db = factory.CreateForShard(shard);
            try
            {
                await action(db, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                throw new ShardRoutingException($"Schema update failed on shard '{shard.Name}' after {done.Count} shard(s) succeeded.", ex);
            }

            done.Add(shard.Name);
        }

        return done;
    }
}
