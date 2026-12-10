using Microsoft.EntityFrameworkCore;

namespace EfCoreTenantShardRouter;

/// <summary>Result of a fan-out query against one shard.</summary>
public sealed record ShardResult<T>(string ShardName, T? Value, Exception? Error)
{
    public bool Succeeded => Error is null;
}

/// <summary>
/// Runs a query against every shard with bounded parallelism, for admin reports and maintenance.
/// </summary>
public sealed class FanOutQuery<TContext>(ShardedDbContextFactory<TContext> factory, int defaultParallelism = 4)
    where TContext : DbContext
{
    /// <summary>
    /// Executes <paramref name="query"/> on every shard. Per-shard failures are captured in the results
    /// rather than aborting the other shards; cancellation still propagates.
    /// </summary>
    public async Task<IReadOnlyList<ShardResult<T>>> RunAsync<T>(
        Func<TContext, CancellationToken, Task<T>> query,
        int? maxParallelism = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        var parallelism = maxParallelism ?? defaultParallelism;
        ArgumentOutOfRangeException.ThrowIfLessThan(parallelism, 1, nameof(maxParallelism));

        var map = await factory.Store.GetMapAsync(cancellationToken).ConfigureAwait(false);
        var shards = map.Shards.OrderBy(s => s.Name, StringComparer.Ordinal).ToList();
        var results = new ShardResult<T>[shards.Count];

        await Parallel.ForEachAsync(
            Enumerable.Range(0, shards.Count),
            new ParallelOptions { MaxDegreeOfParallelism = parallelism, CancellationToken = cancellationToken },
            async (i, ct) =>
            {
                var shard = shards[i];
                try
                {
                    await using var db = factory.CreateForShard(shard);
                    var value = await query(db, ct).ConfigureAwait(false);
                    results[i] = new ShardResult<T>(shard.Name, value, null);
                }
                catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
                {
                    results[i] = new ShardResult<T>(shard.Name, default, ex);
                }
            }).ConfigureAwait(false);

        return results;
    }

    /// <summary>
    /// Runs a query on all shards and concatenates the rows. A null list from a shard counts as no rows.
    /// Throws an <see cref="AggregateException"/> if any shard failed; each inner exception carries its shard
    /// name in <c>Data["ShardName"]</c>.
    /// </summary>
    public async Task<IReadOnlyList<T>> CollectAsync<T>(
        Func<TContext, CancellationToken, Task<List<T>>> query,
        int? maxParallelism = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        var results = await RunAsync(query, maxParallelism, cancellationToken).ConfigureAwait(false);
        var failures = results.Where(r => !r.Succeeded).ToList();
        if (failures.Count > 0)
        {
            var inner = new List<Exception>(failures.Count);
            var parts = new List<string>(failures.Count);
            foreach (var failure in failures)
            {
                var error = failure.Error!;
                TagShard(error, failure.ShardName);
                inner.Add(error);

                var message = error.Message.Length > MaxInnerMessageLength
                    ? error.Message[..MaxInnerMessageLength]
                    : error.Message;
                parts.Add($"{failure.ShardName} ({error.GetType().Name}: {message})");
            }

            throw new AggregateException(
                $"Fan-out query failed on {failures.Count} of {results.Count} shard(s): " + string.Join("; ", parts),
                inner);
        }

        return results.SelectMany(r => r.Value ?? []).ToList();
    }

    private const int MaxInnerMessageLength = 200;

    private static void TagShard(Exception error, string shardName)
    {
        try
        {
            error.Data["ShardName"] = shardName;
        }
        catch (NotSupportedException)
        {
            // Exception.Data is read-only for some exception instances; the shard is then only in the outer message.
        }
    }
}
