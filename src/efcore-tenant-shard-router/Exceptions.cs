namespace EfCoreTenantShardRouter;

public class ShardRoutingException : Exception
{
    public ShardRoutingException()
    {
    }

    public ShardRoutingException(string message) : base(message)
    {
    }

    public ShardRoutingException(string message, Exception innerException) : base(message, innerException)
    {
    }
}

public sealed class TenantNotAssignedException(string tenantId)
    : ShardRoutingException($"Tenant '{tenantId}' is not assigned to any shard.")
{
    public string TenantId { get; } = tenantId;
}

public sealed class UnknownShardException(string shardName)
    : ShardRoutingException($"Shard '{shardName}' is not registered in the shard map.")
{
    public string ShardName { get; } = shardName;
}

/// <summary>Thrown when a write is attempted for a tenant that is fenced read-only (for example during a move).</summary>
public sealed class TenantReadOnlyException(string tenantId)
    : ShardRoutingException($"Tenant '{tenantId}' is read-only; writes are blocked while it is being moved.")
{
    public string TenantId { get; } = tenantId;
}

/// <summary>Thrown when a compare-and-swap update of the shard map fails because the map changed concurrently.</summary>
public sealed class ShardMapConcurrencyException(string message) : ShardRoutingException(message);

public sealed class TenantMoveException(string message, Exception? inner = null)
    : ShardRoutingException(message, inner ?? new InvalidOperationException(message));
