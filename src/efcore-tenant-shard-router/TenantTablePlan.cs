using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Metadata;
using Microsoft.EntityFrameworkCore.Storage;

namespace EfCoreTenantShardRouter;

/// <summary>A table holding tenant-owned rows, with SQL fragments needed to copy it.</summary>
internal sealed record TenantTable(
    string DisplayName,
    string QuotedName,
    IReadOnlyList<string> QuotedColumns,
    string QuotedTenantColumn,
    IReadOnlyList<string> QuotedOrderColumns);

/// <summary>
/// Derives, from the relational model of a context, the tenant-owned tables in foreign-key order
/// (principals before dependents).
/// </summary>
internal static class TenantTablePlan
{
    public static IReadOnlyList<TenantTable> Build(DbContext context, ShardKeyDescriptor shardKey)
    {
        var sql = context.GetService<ISqlGenerationHelper>();
        var model = context.Model.GetRelationalModel();

        var owned = new Dictionary<ITable, IColumn>();
        foreach (var table in model.Tables)
        {
            var tenantColumn = table.Columns.FirstOrDefault(c => c.PropertyMappings.Any(pm =>
                pm.Property.Name == shardKey.PropertyName && shardKey.Applies(pm.TableMapping.TypeBase.ClrType)));
            if (tenantColumn is not null)
            {
                owned[table] = tenantColumn;
            }
        }

        foreach (var table in model.Tables.Where(t => !owned.ContainsKey(t)))
        {
            var offending = table.ForeignKeyConstraints.FirstOrDefault(fk => owned.ContainsKey(fk.PrincipalTable));
            if (offending is not null)
            {
                throw new TenantMoveException(
                    $"Table '{Display(table)}' references tenant-owned table '{Display(offending.PrincipalTable)}' but has no shard key column; " +
                    "its rows cannot be moved with the tenant.");
            }
        }

        return Sort(owned.Keys).Select(t => Describe(t, owned[t], sql)).ToList();
    }

    private static List<ITable> Sort(IEnumerable<ITable> tables)
    {
        var set = tables.ToHashSet();
        var pending = set.ToDictionary(
            t => t,
            t => t.ForeignKeyConstraints.Select(fk => fk.PrincipalTable).Where(p => p != t && set.Contains(p)).ToHashSet());
        var ordered = new List<ITable>();
        while (pending.Count > 0)
        {
            var ready = pending.Where(kv => kv.Value.Count == 0).Select(kv => kv.Key).OrderBy(Display, StringComparer.Ordinal).ToList();
            if (ready.Count == 0)
            {
                throw new TenantMoveException(
                    "Foreign keys between tenant tables form a cycle: " + string.Join(", ", pending.Keys.Select(Display)));
            }

            foreach (var table in ready)
            {
                ordered.Add(table);
                pending.Remove(table);
                foreach (var deps in pending.Values)
                {
                    deps.Remove(table);
                }
            }
        }

        return ordered;
    }

    private static TenantTable Describe(ITable table, IColumn tenantColumn, ISqlGenerationHelper sql)
    {
        EnsureNotComputed(table, tenantColumn, "shard key");
        var allColumns = table.Columns.OrderBy(c => c.Name, StringComparer.Ordinal).ToList();
        var orderColumns = table.PrimaryKey?.Columns.ToList() ?? allColumns;
        foreach (var column in orderColumns)
        {
            EnsureNotComputed(table, column, "primary-key or ordering");
        }

        // Computed columns are recomputed by the target, so they are neither read nor inserted.
        var copied = allColumns.Where(c => c.ComputedColumnSql is null).ToList();
        if (copied.Count == 0)
        {
            throw new TenantMoveException(
                $"Table '{Display(table)}' has no columns besides computed ones, so there is nothing to copy for a tenant move.");
        }

        return new TenantTable(
            Display(table),
            sql.DelimitIdentifier(table.Name, table.Schema),
            copied.Select(c => sql.DelimitIdentifier(c.Name)).ToList(),
            sql.DelimitIdentifier(tenantColumn.Name),
            orderColumns.Select(c => sql.DelimitIdentifier(c.Name)).ToList());
    }

    private static void EnsureNotComputed(ITable table, IColumn column, string role)
    {
        if (column.ComputedColumnSql is not null)
        {
            throw new TenantMoveException(
                $"Table '{Display(table)}' cannot be moved: computed column '{column.Name}' is its {role} column, " +
                "so its rows cannot be copied deterministically.");
        }
    }

    private static string Display(ITable table) => table.Schema is null ? table.Name : table.Schema + "." + table.Name;
}
