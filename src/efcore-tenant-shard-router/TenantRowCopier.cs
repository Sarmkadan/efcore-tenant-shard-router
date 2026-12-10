using System.Data;
using System.Data.Common;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;

namespace EfCoreTenantShardRouter;

/// <summary>
/// Low-level ADO.NET operations on tenant rows: count, checksum, copy and delete.
/// </summary>
internal static class TenantRowCopier
{
    public static async Task<long> CountAsync(DbConnection connection, TenantTable table, string tenantId, CancellationToken ct)
    {
        await using var cmd = connection.CreateCommand();
        cmd.CommandText = $"SELECT COUNT(*) FROM {table.QuotedName} WHERE {table.QuotedTenantColumn} = @tenant";
        AddParameter(cmd, "@tenant", tenantId);
        var value = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return Convert.ToInt64(value, CultureInfo.InvariantCulture);
    }

    public static async Task<string> ChecksumAsync(DbConnection connection, TenantTable table, string tenantId, CancellationToken ct)
    {
        using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        await using var cmd = SelectCommand(connection, table, tenantId);
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        var buffer = new StringBuilder();
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            buffer.Clear();
            for (var i = 0; i < reader.FieldCount; i++)
            {
                buffer.Append(Normalize(reader.GetValue(i))).Append('\u001f');
            }

            buffer.Append('\u001e');
            hash.AppendData(Encoding.UTF8.GetBytes(buffer.ToString()));
        }

        return Convert.ToHexString(hash.GetHashAndReset());
    }

    public static async Task<long> CopyAsync(
        DbConnection source,
        DbConnection target,
        DbTransaction targetTransaction,
        TenantTable table,
        string tenantId,
        int batchSize,
        Action<long> onBatch,
        CancellationToken ct)
    {
        var columnList = string.Join(", ", table.QuotedColumns);
        var placeholders = string.Join(", ", table.QuotedColumns.Select((_, i) => "@c" + i.ToString(CultureInfo.InvariantCulture)));
        await using var insert = target.CreateCommand();
        insert.Transaction = targetTransaction;
        insert.CommandText = $"INSERT INTO {table.QuotedName} ({columnList}) VALUES ({placeholders})";
        var parameters = new DbParameter[table.QuotedColumns.Count];
        for (var i = 0; i < parameters.Length; i++)
        {
            parameters[i] = AddParameter(insert, "@c" + i.ToString(CultureInfo.InvariantCulture), DBNull.Value);
        }

        await using var select = SelectCommand(source, table, tenantId);
        await using var reader = await select.ExecuteReaderAsync(ct).ConfigureAwait(false);
        long copied = 0;
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            for (var i = 0; i < parameters.Length; i++)
            {
                parameters[i].Value = reader.GetValue(i);
            }

            await insert.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            copied++;
            if (copied % batchSize == 0)
            {
                onBatch(copied);
            }
        }

        onBatch(copied);
        return copied;
    }

    public static async Task<long> DeleteAsync(DbConnection connection, DbTransaction transaction, TenantTable table, string tenantId, CancellationToken ct)
    {
        await using var cmd = connection.CreateCommand();
        cmd.Transaction = transaction;
        cmd.CommandText = $"DELETE FROM {table.QuotedName} WHERE {table.QuotedTenantColumn} = @tenant";
        AddParameter(cmd, "@tenant", tenantId);
        return await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static DbCommand SelectCommand(DbConnection connection, TenantTable table, string tenantId)
    {
        var cmd = connection.CreateCommand();
        cmd.CommandText =
            $"SELECT {string.Join(", ", table.QuotedColumns)} FROM {table.QuotedName} " +
            $"WHERE {table.QuotedTenantColumn} = @tenant ORDER BY {string.Join(", ", table.QuotedOrderColumns)}";
        AddParameter(cmd, "@tenant", tenantId);
        return cmd;
    }

    private static DbParameter AddParameter(DbCommand cmd, string name, object value)
    {
        var p = cmd.CreateParameter();
        p.ParameterName = name;
        p.Value = value;
        cmd.Parameters.Add(p);
        return p;
    }

    internal static string Normalize(object? value) => value switch
    {
        null or DBNull => "\u0000N",
        string s => "s:" + s,
        byte[] b => "b:" + Convert.ToBase64String(b),
        bool b => b ? "i:1" : "i:0",
        double d => "d:" + d.ToString("R", CultureInfo.InvariantCulture),
        float f => "d:" + ((double)f).ToString("R", CultureInfo.InvariantCulture),
        decimal m => "m:" + m.ToString(CultureInfo.InvariantCulture),
        DateTime dt => "t:" + dt.ToString("O", CultureInfo.InvariantCulture),
        DateTimeOffset dto => "t:" + dto.ToString("O", CultureInfo.InvariantCulture),
        Guid g => "g:" + g.ToString("D"),
        sbyte or byte or short or ushort or int or uint or long or ulong => "i:" + Convert.ToString(value, CultureInfo.InvariantCulture),
        IFormattable f => "o:" + f.ToString(null, CultureInfo.InvariantCulture),
        _ => "o:" + value,
    };

    internal static bool IsOpen(DbConnection connection) => connection.State == ConnectionState.Open;
}
