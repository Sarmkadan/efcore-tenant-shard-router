namespace EfCoreTenantShardRouter.Catalog;

/// <summary>
/// Bounded retry policy for mutations of <see cref="EfShardMapStore"/> that fail with a transient
/// database conflict (lock contention, deadlock, serialization failure or a lost optimistic-concurrency race).
/// </summary>
public sealed class ShardMapRetryPolicy
{
    private const int MaxBackoffDoublings = 10;

    /// <summary>Creates the default policy: 5 attempts, starting at a 10 ms backoff.</summary>
    public ShardMapRetryPolicy()
        : this(maxAttempts: 5, baseDelay: TimeSpan.FromMilliseconds(10))
    {
    }

    /// <summary>Creates a policy with the given attempt budget and backoff.</summary>
    /// <param name="maxAttempts">Total number of attempts including the first one. Must be at least 1; 1 disables retries.</param>
    /// <param name="baseDelay">Delay before the second attempt. Each further retry doubles it (capped at 1024x) and adds up to one base delay of random jitter. Must not be negative.</param>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxAttempts"/> is less than 1 or <paramref name="baseDelay"/> is negative.</exception>
    public ShardMapRetryPolicy(int maxAttempts, TimeSpan baseDelay)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maxAttempts, 1);
        ArgumentOutOfRangeException.ThrowIfLessThan(baseDelay, TimeSpan.Zero);
        MaxAttempts = maxAttempts;
        BaseDelay = baseDelay;
    }

    /// <summary>Total number of attempts per mutation, including the first one.</summary>
    public int MaxAttempts { get; }

    /// <summary>Backoff unit used between attempts.</summary>
    public TimeSpan BaseDelay { get; }

    internal TimeSpan DelayBefore(int failedAttempt)
    {
        var doublings = Math.Min(failedAttempt - 1, MaxBackoffDoublings);
        var backoff = TimeSpan.FromTicks(BaseDelay.Ticks << doublings);
        var jitter = TimeSpan.FromTicks(Random.Shared.NextInt64(0, BaseDelay.Ticks + 1));
        return backoff + jitter;
    }
}
