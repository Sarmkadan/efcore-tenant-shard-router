# efcore-tenant-shard-router

Route EF Core `DbContext`s to the correct physical database per tenant, across a versioned shard map that can be rebalanced, with online tenant moves between shards.

## What

- **ShardMap** - an immutable, versioned snapshot of shards and tenant to shard assignments, stored in a catalog database.
- **IShardMapStore** - catalog storage. `EfShardMapStore` keeps the map in any EF Core relational database with optimistic concurrency on a single version row; `InMemoryShardMapStore` is for tests and single-node setups.
- **ShardedDbContextFactory&lt;TContext&gt;** - resolves the shard for a tenant and hands out contexts from a pooled factory cached per shard (rebuilt automatically when a shard's connection string changes).
- **TenantMoveJob&lt;TContext&gt;** - moves a tenant online: fences it read-only, copies its rows table by table in foreign-key order, verifies row counts and SHA-256 checksums, flips the map entry with a compare-and-swap, lifts the fence and deletes the source rows. Any failure before the flip rolls the target back and lifts the fence.
- **ReadOnlyTenantInterceptor** - a `SaveChanges` interceptor that rejects writes for fenced tenants with `TenantReadOnlyException`.
- **FanOutQuery&lt;TContext&gt;** - runs admin/report queries against every shard with bounded parallelism, capturing per-shard failures.
- **ShardMigrator&lt;TContext&gt;** - sequential "migrate all" / "ensure created all" helper.

## Why

SaaS products usually start with one database and row-level tenant isolation. When one database is no longer enough, the next step is often placing tenants on several databases - without adopting a distributed SQL engine. This library handles **physical placement** and **moving tenants between shards**. It complements row-level isolation (global query filters, RLS) rather than replacing it.

## Install

```bash
dotnet add package EfCoreTenantShardRouter
```

Targets .NET 10 and EF Core 10. It depends only on `Microsoft.EntityFrameworkCore.Relational`; bring your own provider.

## Quick start

```csharp
public interface ITenantOwned { string TenantId { get; } }

services.AddTenantShards<AppDb>(o => o
    .UseProvider((builder, cs) => builder.UseSqlServer(cs))
    .Catalog(configuration.GetConnectionString("Catalog")!)
    .ShardKey<ITenantOwned>(e => e.TenantId));

// Register shards and place tenants (once, e.g. in an admin tool)
var store = sp.GetRequiredService<IShardMapStore>();
await store.AddShardAsync(new ShardInfo("eu-1", euConnectionString));
await store.AddShardAsync(new ShardInfo("eu-2", eu2ConnectionString));
await store.AssignTenantAsync("acme", "eu-1");
await sp.GetRequiredService<ShardMigrator<AppDb>>().MigrateAllAsync();

// Per request
var factory = sp.GetRequiredService<ShardedDbContextFactory<AppDb>>();
await using var db = await factory.CreateForTenantAsync("acme");
var orders = await db.Orders.Where(o => o.TenantId == "acme").ToListAsync();

// Move a tenant online
var mover = sp.GetRequiredService<TenantMoveJob<AppDb>>();
var result = await mover.MoveAsync("acme", "eu-2",
    new Progress<TenantMoveProgress>(p => Console.WriteLine($"{p.Phase} {p.Table} {p.RowsCopied}/{p.TotalRows}")));

// Report across all shards
var fanOut = sp.GetRequiredService<FanOutQuery<AppDb>>();
var counts = await fanOut.RunAsync((db, ct) => db.Orders.CountAsync(ct), maxParallelism: 4);
```

### Requirements on your model

- Every tenant-owned entity exposes the shard key (for example via `ITenantOwned`). Tables whose rows belong to a tenant but lack the key, and reference a tenant-owned table, are refused by the mover with a clear error.
- Primary keys must be unique across tenants (GUIDs, ULIDs or a global sequence); identity values that collide between shards cannot be moved.
- Global/reference tables (no shard key) are expected to exist on every shard; they are not copied.

## How a move works

1. Plan tables from the EF relational model and sort by foreign keys.
2. Refuse if the target already holds rows for the tenant.
3. Set the tenant read-only in the map (the interceptor blocks writes).
4. Copy rows in a single target transaction.
5. Verify row counts and checksums per table.
6. Compare-and-swap the map entry to the target shard, then lift the fence.
7. Delete the source rows in reverse FK order (a failure here is reported in `TenantMoveResult.CleanupError`, the move itself stands).

## Building and testing

```bash
dotnet build
dotnet test
```

The tests use several SQLite files as shards and run offline in a few seconds.

### Provider matrix tests

`ProviderMatrixTests` runs the move, fence, fan-out and migrator behaviour against real SQL Server and PostgreSQL servers. They are opt-in: each provider runs only when its environment variable holds a server connection string **without a database**. Without the variable the case is reported as skipped, so `dotnet test` stays offline.

| Variable | Example connection string |
|----------|---------------------------|
| `TENANT_SHARDS_SQLSERVER` | `Server=127.0.0.1,14331;User Id=sa;Password=<password>;TrustServerCertificate=True` |
| `TENANT_SHARDS_POSTGRES` | `Host=127.0.0.1;Port=15432;Username=postgres;Password=<password>` |

Start throwaway servers, bound to localhost only, with one command each. Stop them with Ctrl+C; `--rm` removes the container.

```bash
docker run --rm -e ACCEPT_EULA=Y -e MSSQL_SA_PASSWORD='<password>' -p 127.0.0.1:14331:1433 mcr.microsoft.com/mssql/server:2022-latest
docker run --rm -e POSTGRES_PASSWORD='<password>' -p 127.0.0.1:15432:5432 postgres:17
```

Then run the matrix with whichever servers you have:

```bash
TENANT_SHARDS_SQLSERVER='Server=127.0.0.1,14331;User Id=sa;Password=<password>;TrustServerCertificate=True' \
TENANT_SHARDS_POSTGRES='Host=127.0.0.1;Port=15432;Username=postgres;Password=<password>' \
dotnet test tests/efcore-tenant-shard-router.Tests --filter "FullyQualifiedName~ProviderMatrixTests"
```

Each test creates three databases named `shardtest_<guid>_1..3` and drops them afterwards. Known gap: the SQL Server cases of `MoveRoundTripPreservesAllRows`, `ChecksumsMatchAfterMove` and `FenceBlocksWritesDuringMove` are skipped. The mover binds `varbinary` columns through an nvarchar parameter there, so a move with a non-null `byte[]` value fails on SQL Server. The TODO in `ProviderMatrixTests.cs` describes the cause.

## Roadmap

- v0.1 (this release): shard map with versioning, EF and in-memory stores, sharded pooled factory, online tenant moves with verification, read-only fence, fan-out queries, sequential migrate-all.
- v0.2: map snapshot caching with change notification, draining in-flight writes before copying, multi-row insert batching, self-referencing tables, resumable moves, move audit log.
- Later: rebalancing suggestions based on tenant size, parallel migrations with health checks, provider-specific bulk copy (SqlBulkCopy, COPY).

Out of scope: cross-shard transactions and distributed queries beyond fan-out.

## Security

Connection strings are stored in plain text in the catalog table `shard_map_shards`, so restrict read access to that database. `ShardInfo.ToString()` redacts the connection string (it prints `***`), so logging or interpolating a shard does not leak credentials.

## License

MIT - see [LICENSE](LICENSE).
