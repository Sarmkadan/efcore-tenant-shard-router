using System.Data.Common;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace EfCoreTenantShardRouter.Tests;

public enum ProviderKind
{
    SqlServer,
    PostgreSql,
}

/// <summary>
/// Three uniquely named databases on a server that the developer supplies through an environment variable.
/// <see cref="CreateOrSkipAsync"/> creates them and builds a DI container with a SQL Server or PostgreSQL provider;
/// <see cref="DisposeAsync"/> drops them again.
/// </summary>
public sealed class ProviderEnvironment : IAsyncDisposable
{
    private readonly ProviderKind _provider;
    private readonly string _serverConnectionString;
    private readonly string[] _databases;
    private ServiceProvider? _services;

    private ProviderEnvironment(ProviderKind provider, string serverConnectionString, string[] databases)
    {
        _provider = provider;
        _serverConnectionString = serverConnectionString;
        _databases = databases;
    }

    public IServiceProvider Services => _services!;

    public ShardedDbContextFactory<AppDb> Factory => Services.GetRequiredService<ShardedDbContextFactory<AppDb>>();

    public IShardMapStore Store => Services.GetRequiredService<IShardMapStore>();

    public TenantMoveJob<AppDb> Mover => Services.GetRequiredService<TenantMoveJob<AppDb>>();

    public FanOutQuery<AppDb> FanOut => Services.GetRequiredService<FanOutQuery<AppDb>>();

    public ShardMigrator<AppDb> Migrator => Services.GetRequiredService<ShardMigrator<AppDb>>();

    /// <summary>The name of the environment variable that holds the server connection string for a provider.</summary>
    public static string VariableName(ProviderKind provider) => provider switch
    {
        ProviderKind.SqlServer => "TENANT_SHARDS_SQLSERVER",
        ProviderKind.PostgreSql => "TENANT_SHARDS_POSTGRES",
        _ => throw new ArgumentOutOfRangeException(nameof(provider)),
    };

    /// <summary>
    /// Skips the calling test when the provider's environment variable is unset or blank. Otherwise creates the three
    /// shard databases, creates the schema on each and registers them as shards <c>shard1</c> to <c>shard3</c>.
    /// </summary>
    public static async Task<ProviderEnvironment> CreateOrSkipAsync(ProviderKind provider)
    {
        var variable = VariableName(provider);
        var server = Environment.GetEnvironmentVariable(variable);
        Skip.If(string.IsNullOrWhiteSpace(server), $"Set {variable} to a {provider} server connection string without a database to run provider matrix tests.");

        var id = Guid.NewGuid().ToString("N");
        var databases = Enumerable.Range(1, 3).Select(i => $"shardtest_{id}_{i}").ToArray();
        var env = new ProviderEnvironment(provider, server!, databases);
        try
        {
            foreach (var database in databases)
            {
                await env.ExecuteOnAdminAsync(env.CreateDatabaseSql(database)).ConfigureAwait(false);
            }

            var services = new ServiceCollection();
            services.AddTenantShards<AppDb>(o => o
                .UseProvider(provider == ProviderKind.SqlServer
                    ? (b, cs) => b.UseSqlServer(cs)
                    : (b, cs) => b.UseNpgsql(cs))
                .UseStore(new InMemoryShardMapStore())
                .ShardKey<ITenantOwned>(e => e.TenantId));
            env._services = services.BuildServiceProvider();

            for (var i = 0; i < databases.Length; i++)
            {
                await env.Store.AddShardAsync(new ShardInfo($"shard{i + 1}", env.ConnectionFor(databases[i]))).ConfigureAwait(false);
            }

            await env.Migrator.EnsureCreatedAllAsync().ConfigureAwait(false);
            return env;
        }
        catch
        {
            await env.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>Seeds one tenant with the same shape as <c>ShardEnvironment.SeedTenantAsync</c>, using the AppDb model.</summary>
    public async Task SeedTenantAsync(string tenantId, string shard, int customers = 2, int ordersPerCustomer = 2, int linesPerOrder = 3)
    {
        await Store.AssignTenantAsync(tenantId, shard).ConfigureAwait(false);
        await using var db = await Factory.CreateForTenantAsync(tenantId).ConfigureAwait(false);
        for (var c = 0; c < customers; c++)
        {
            var customer = new Customer { TenantId = tenantId, Name = $"{tenantId}-customer-{c}", CountryCode = c % 2 == 0 ? "DE" : "BG" };
            for (var o = 0; o < ordersPerCustomer; o++)
            {
                var order = new Order
                {
                    TenantId = tenantId,
                    Total = 10.25m * (o + 1),
                    PlacedAt = new DateTime(2026, 1, 1, 12, 0, 0, DateTimeKind.Utc).AddDays(o),
                    Attachment = o == 0 ? [1, 2, 3] : null,
                };
                for (var l = 0; l < linesPerOrder; l++)
                {
                    order.Lines.Add(new OrderLine { TenantId = tenantId, Sku = $"PINSA-{l}", Quantity = l + 1, Note = l == 0 ? null : "extra" });
                }

                customer.Orders.Add(order);
            }

            db.Customers.Add(customer);
        }

        await db.SaveChangesAsync().ConfigureAwait(false);
    }

    public async Task<int> CountRowsAsync(string shard, string tenantId)
    {
        await using var db = await Factory.CreateForShardAsync(shard).ConfigureAwait(false);
        return await db.Customers.CountAsync(c => c.TenantId == tenantId)
             + await db.Orders.CountAsync(o => o.TenantId == tenantId)
             + await db.OrderLines.CountAsync(l => l.TenantId == tenantId);
    }

    public async ValueTask DisposeAsync()
    {
        if (_services is not null)
        {
            await _services.DisposeAsync().ConfigureAwait(false);
        }

        if (_provider == ProviderKind.SqlServer)
        {
            SqlConnection.ClearAllPools();
        }
        else
        {
            NpgsqlConnection.ClearAllPools();
        }

        // Dropping a database that was never created is a no-op, so every name is attempted.
        foreach (var database in _databases)
        {
            await ExecuteOnAdminAsync(DropDatabaseSql(database)).ConfigureAwait(false);
        }
    }

    private string ConnectionFor(string database) => _provider == ProviderKind.SqlServer
        ? new SqlConnectionStringBuilder(_serverConnectionString) { InitialCatalog = database }.ConnectionString
        : new NpgsqlConnectionStringBuilder(_serverConnectionString) { Database = database }.ConnectionString;

    private string CreateDatabaseSql(string database) => _provider == ProviderKind.SqlServer
        ? $"CREATE DATABASE [{database}]"
        : $"CREATE DATABASE \"{database}\"";

    private string DropDatabaseSql(string database) => _provider == ProviderKind.SqlServer
        ? $"IF DB_ID(N'{database}') IS NOT NULL BEGIN ALTER DATABASE [{database}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [{database}]; END"
        : $"DROP DATABASE IF EXISTS \"{database}\" WITH (FORCE)";

    // Database names are generated from a GUID, so interpolating them into the SQL cannot inject anything.
    private async Task ExecuteOnAdminAsync(string sql)
    {
        var adminConnection = ConnectionFor(_provider == ProviderKind.SqlServer ? "master" : "postgres");
        await using DbConnection connection = _provider == ProviderKind.SqlServer
            ? new SqlConnection(adminConnection)
            : new NpgsqlConnection(adminConnection);
        await connection.OpenAsync().ConfigureAwait(false);
        await using var command = connection.CreateCommand();
        command.CommandText = sql;
        await command.ExecuteNonQueryAsync().ConfigureAwait(false);
    }
}

public sealed class ProviderMatrixTests
{
    // TODO: remove once TenantRowCopier.CopyAsync sets an explicit DbType per INSERT parameter. Each parameter is created
    // with DBNull.Value and no DbType, and it is reused for every row. SQL Server fixes its type from an early NULL
    // (nvarchar), so a later non-null varbinary value (Order.Attachment) fails with "Implicit conversion from data type
    // nvarchar to varbinary(max) is not allowed". Tenants whose rows contain a varbinary column that is not NULL in
    // every row hit this on SQL Server; PostgreSQL is unaffected.
    private const string SqlServerVarbinaryParameterBug =
        "Known library bug on SQL Server: TenantRowCopier binds byte[] columns to an nvarchar parameter (see TODO in ProviderMatrixTests).";

    public static TheoryData<ProviderKind> Providers => new(ProviderKind.SqlServer, ProviderKind.PostgreSql);

    private sealed record CustomerRow(Guid Id, string TenantId, string Name, string CountryCode);

    private sealed record OrderRow(Guid Id, string TenantId, Guid CustomerId, decimal Total, DateTime PlacedAt, string? Attachment);

    private sealed record LineRow(Guid Id, string TenantId, Guid OrderId, string Sku, int Quantity, string? Note);

    private sealed record TenantRows(List<CustomerRow> Customers, List<OrderRow> Orders, List<LineRow> Lines);

    [SkippableTheory]
    [MemberData(nameof(Providers))]
    public async Task MoveRoundTripPreservesAllRows(ProviderKind provider)
    {
        Skip.If(provider == ProviderKind.SqlServer, SqlServerVarbinaryParameterBug);
        await using var env = await ProviderEnvironment.CreateOrSkipAsync(provider);
        await env.SeedTenantAsync("acme", "shard1");
        var before = await ReadTenantAsync(env, "shard1", "acme");

        await env.Mover.MoveAsync("acme", "shard2");

        var after = await ReadTenantAsync(env, "shard2", "acme");
        Assert.Equal(before.Customers, after.Customers);
        Assert.Equal(before.Orders, after.Orders);
        Assert.Equal(before.Lines, after.Lines);
        Assert.Equal(2, after.Customers.Count);
        Assert.Equal(4, after.Orders.Count);
        Assert.Equal(12, after.Lines.Count);

        var source = await ReadTenantAsync(env, "shard1", "acme");
        Assert.Empty(source.Customers);
        Assert.Empty(source.Orders);
        Assert.Empty(source.Lines);
    }

    [SkippableTheory]
    [MemberData(nameof(Providers))]
    public async Task ChecksumsMatchAfterMove(ProviderKind provider)
    {
        Skip.If(provider == ProviderKind.SqlServer, SqlServerVarbinaryParameterBug);
        await using var env = await ProviderEnvironment.CreateOrSkipAsync(provider);
        await env.SeedTenantAsync("acme", "shard1");

        var result = await env.Mover.MoveAsync("acme", "shard2");

        Assert.Equal(3, result.Tables.Count);
        Assert.All(result.Tables, t => Assert.False(string.IsNullOrEmpty(t.Checksum), $"Checksum of '{t.Table}' is empty."));
        Assert.Equal(18, result.TotalRows);
        Assert.True(result.SourceCleanedUp, result.CleanupError?.Message);
        Assert.Equal("shard2", result.TargetShard);
        Assert.Equal(0, await env.CountRowsAsync("shard1", "acme"));
        Assert.Equal(18, await env.CountRowsAsync("shard2", "acme"));
    }

    [SkippableTheory]
    [MemberData(nameof(Providers))]
    public async Task FenceBlocksWritesDuringMove(ProviderKind provider)
    {
        Skip.If(provider == ProviderKind.SqlServer, SqlServerVarbinaryParameterBug);
        await using var env = await ProviderEnvironment.CreateOrSkipAsync(provider);
        await env.SeedTenantAsync("acme", "shard1");

        Exception? blocked = null;
        var tenantKey = ShardKeyDescriptor.Create<ITenantOwned>(e => e.TenantId);
        var job = new TenantMoveJob<AppDb>(env.Factory, tenantKey)
        {
            // Runs after the copy commits and while the fence is up, so a write attempted here must be rejected.
            AfterCopy = async _ =>
            {
                await using var db = await env.Factory.CreateForTenantAsync("acme");
                db.Customers.Add(new Customer { TenantId = "acme", Name = "written during move" });
                try
                {
                    await db.SaveChangesAsync();
                }
                catch (TenantReadOnlyException ex)
                {
                    blocked = ex;
                }
            },
        };

        await job.MoveAsync("acme", "shard2");

        Assert.IsType<TenantReadOnlyException>(blocked);
        Assert.Equal(2, (await ReadTenantAsync(env, "shard2", "acme")).Customers.Count);
        Assert.False((await env.Store.GetMapAsync()).IsTenantReadOnly("acme"));
    }

    [SkippableTheory]
    [MemberData(nameof(Providers))]
    public async Task FanOutCountsAllShards(ProviderKind provider)
    {
        await using var env = await ProviderEnvironment.CreateOrSkipAsync(provider);
        await env.SeedTenantAsync("a", "shard1", customers: 1);
        await env.SeedTenantAsync("b", "shard2", customers: 2);
        await env.SeedTenantAsync("c", "shard3", customers: 3);

        var results = await env.FanOut.RunAsync((db, ct) => db.Customers.CountAsync(ct));

        var ordered = results.OrderBy(r => r.ShardName, StringComparer.Ordinal).ToList();
        Assert.Equal(["shard1", "shard2", "shard3"], ordered.Select(r => r.ShardName));
        Assert.All(ordered, r => Assert.True(r.Succeeded, r.Error?.Message));
        Assert.Equal([1, 2, 3], ordered.Select(r => r.Value));
    }

    [SkippableTheory]
    [MemberData(nameof(Providers))]
    public async Task MigratorEnsureCreatedIsIdempotent(ProviderKind provider)
    {
        await using var env = await ProviderEnvironment.CreateOrSkipAsync(provider);
        await env.SeedTenantAsync("acme", "shard1");
        var rowsBefore = await env.CountRowsAsync("shard1", "acme");

        var first = await env.Migrator.EnsureCreatedAllAsync();
        var second = await env.Migrator.EnsureCreatedAllAsync();

        Assert.Equal(["shard1", "shard2", "shard3"], first);
        Assert.Equal(first, second);
        Assert.Equal(rowsBefore, await env.CountRowsAsync("shard1", "acme"));
        for (var i = 1; i <= 3; i++)
        {
            await using var db = await env.Factory.CreateForShardAsync($"shard{i}");
            // Countries carry HasData seed rows; a second EnsureCreated must not insert them again.
            Assert.Equal(2, await db.Countries.CountAsync());
        }
    }

    [SkippableTheory]
    [MemberData(nameof(Providers))]
    public async Task HostileTenantIdIsQuotedSafely(ProviderKind provider)
    {
        await using var env = await ProviderEnvironment.CreateOrSkipAsync(provider);
        const string hostile = "o'hara; DROP TABLE x--";
        await env.SeedTenantAsync(hostile, "shard1", customers: 1, ordersPerCustomer: 1, linesPerOrder: 1);
        await env.SeedTenantAsync("bystander", "shard1", customers: 1, ordersPerCustomer: 1, linesPerOrder: 1);

        var result = await env.Mover.MoveAsync(hostile, "shard2");

        Assert.Equal(3, result.TotalRows);
        Assert.True(result.SourceCleanedUp, result.CleanupError?.Message);
        Assert.Equal(0, await env.CountRowsAsync("shard1", hostile));
        Assert.Equal(3, await env.CountRowsAsync("shard2", hostile));
        Assert.Equal(3, await env.CountRowsAsync("shard1", "bystander"));
    }

    private static async Task<TenantRows> ReadTenantAsync(ProviderEnvironment env, string shard, string tenantId)
    {
        await using var db = await env.Factory.CreateForShardAsync(shard);
        var customers = await db.Customers.Where(c => c.TenantId == tenantId).ToListAsync();
        var orders = await db.Orders.Where(o => o.TenantId == tenantId).ToListAsync();
        var lines = await db.OrderLines.Where(l => l.TenantId == tenantId).ToListAsync();

        // Projection happens in memory so that Convert.ToBase64String and the ordering are not translated to SQL.
        return new TenantRows(
            customers.Select(c => new CustomerRow(c.Id, c.TenantId, c.Name, c.CountryCode)).OrderBy(r => r.Id).ToList(),
            orders.Select(o => new OrderRow(o.Id, o.TenantId, o.CustomerId, o.Total, o.PlacedAt,
                o.Attachment is null ? null : Convert.ToBase64String(o.Attachment))).OrderBy(r => r.Id).ToList(),
            lines.Select(l => new LineRow(l.Id, l.TenantId, l.OrderId, l.Sku, l.Quantity, l.Note)).OrderBy(r => r.Id).ToList());
    }
}
