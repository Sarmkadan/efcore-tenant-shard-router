using System.Globalization;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.ChangeTracking;

namespace EfCoreTenantShardRouter.Tests;

// Moves rows whose columns hold types that are fragile when copied as untyped ADO.NET parameters.
// Every value is compared after the move with the value read from the source before it.
public sealed class TypeFidelityMoveTests
{
    public enum Kind
    {
        Low = 0,
        High = 1,
    }

    public enum Level
    {
        Debug,
        Warning,
        Error,
    }

    public sealed class Wide : ITenantOwned
    {
        public Guid Id { get; set; }

        public string TenantId { get; set; } = "";

        public long BigNumber { get; set; }

        public int? MaybeInt { get; set; }

        public bool Flag { get; set; }

        public double Ratio { get; set; }

        [System.Diagnostics.CodeAnalysis.SuppressMessage("Naming", "CA1720:Identifier contains type name", Justification = "Name fixed by the fidelity matrix; System.Single is not referenced by name.")]
        public float Single { get; set; }

        public decimal Money { get; set; }

        public DateTime Utc { get; set; }

        public DateTimeOffset Offset { get; set; }

        public TimeSpan Duration { get; set; }

        public DateOnly Day { get; set; }

        public TimeOnly Clock { get; set; }

        public Kind Kind { get; set; }

        public Level Severity { get; set; }

        public Guid? OptionalRef { get; set; }

        public string Text { get; set; } = "";

        public string? MaybeText { get; set; }

        public byte[] Blob { get; set; } = [];

        public byte[]? MaybeBlob { get; set; }

        public List<string> Tags { get; set; } = [];
    }

    public sealed class WideDb(DbContextOptions<WideDb> options) : DbContext(options)
    {
        public DbSet<Wide> Wides => Set<Wide>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<Wide>(b =>
            {
                b.HasKey(w => w.Id);
                b.HasIndex(w => w.TenantId);
                b.Property(w => w.Severity).HasConversion<string>();
                b.Property(w => w.Tags).HasConversion(
                    tags => string.Join(';', tags),
                    text => text.Length == 0 ? new List<string>() : text.Split(';').ToList(),
                    new ValueComparer<List<string>>(
                        (x, y) => x!.SequenceEqual(y!),
                        tags => tags.Aggregate(0, (hash, tag) => HashCode.Combine(hash, tag)),
                        tags => tags.ToList()));
            });
        }
    }

    private sealed class Harness : IDisposable
    {
        private readonly string _dir = ShardEnvironment.NewDirectory();

        private Harness()
        {
            Store = new InMemoryShardMapStore();
            Key = ShardKeyDescriptor.Create<ITenantOwned>(e => e.TenantId);
            Factory = new ShardedDbContextFactory<WideDb>(Store, new ReadOnlyTenantInterceptor(Store, Key), (b, cs) => b.UseSqlite(cs));
            Mover = new TenantMoveJob<WideDb>(Factory, Key, batchSize: 7);
        }

        public InMemoryShardMapStore Store { get; }

        public ShardKeyDescriptor Key { get; }

        public ShardedDbContextFactory<WideDb> Factory { get; }

        public TenantMoveJob<WideDb> Mover { get; }

        public static async Task<Harness> CreateAsync()
        {
            var harness = new Harness();
            try
            {
                await harness.Store.AddShardAsync(new ShardInfo("a", ShardEnvironment.FileConnection(harness._dir, "a")));
                await harness.Store.AddShardAsync(new ShardInfo("b", ShardEnvironment.FileConnection(harness._dir, "b")));
                await new ShardMigrator<WideDb>(harness.Factory).EnsureCreatedAllAsync();
                return harness;
            }
            catch
            {
                harness.Dispose();
                throw;
            }
        }

        public async Task SeedAsync(string tenant, string shard, IEnumerable<Wide> rows)
        {
            await Store.AssignTenantAsync(tenant, shard);
            await using var db = await Factory.CreateForTenantAsync(tenant);
            db.Wides.AddRange(rows);
            await db.SaveChangesAsync();
        }

        public async Task<List<Wide>> SnapshotAsync(string shard, string tenant)
        {
            await using var db = await Factory.CreateForShardAsync(shard);
            return await db.Wides
                .AsNoTracking()
                .Where(w => w.TenantId == tenant)
                .OrderBy(w => w.Id)
                .ToListAsync();
        }

        public async Task<int> CountAsync(string shard, string tenant)
        {
            await using var db = await Factory.CreateForShardAsync(shard);
            return await db.Wides.CountAsync(w => w.TenantId == tenant);
        }

        public void Dispose()
        {
            Factory.Dispose();
            SqliteConnection.ClearAllPools();
            Directory.Delete(_dir, recursive: true);
        }
    }

    [Fact]
    public async Task EveryValueSurvivesTheMove()
    {
        using var h = await Harness.CreateAsync();
        var seeded = BuildRows();
        await h.SeedAsync("t", "a", seeded);
        var before = await h.SnapshotAsync("a", "t");
        // The source read is the reference, so check the extremes really reached it and were not truncated at seed time.
        Assert.Contains(before, w => w.Text == "a\0b");
        Assert.Contains(before, w => w.Text == "x\u001fy\u001ez");
        Assert.Contains(before, w => w.Blob.Length == 1 << 20);
        Assert.Contains(before, w => w.BigNumber == long.MinValue);
        Assert.Contains(before, w => w.Offset.Offset == TimeSpan.FromHours(-8));

        var result = await h.Mover.MoveAsync("t", "b");

        Assert.Equal(seeded.Count, result.TotalRows);
        Assert.Equal(0, await h.CountAsync("a", "t"));
        Assert.Empty(Differences(before, await h.SnapshotAsync("b", "t")));
    }

    [Fact]
    public async Task RoundTripRestoresIdenticalChecksums()
    {
        using var h = await Harness.CreateAsync();
        var seeded = BuildRows();
        await h.SeedAsync("t", "a", seeded);
        var before = await h.SnapshotAsync("a", "t");

        var first = await h.Mover.MoveAsync("t", "b");
        var second = await h.Mover.MoveAsync("t", "a");

        Assert.Equal(first.Tables, second.Tables);
        Assert.Equal(seeded.Count, second.TotalRows);
        Assert.Empty(Differences(before, await h.SnapshotAsync("a", "t")));
    }

    [Fact]
    public async Task MoveIsCultureIndependent()
    {
        var original = CultureInfo.CurrentCulture;
        CultureInfo.CurrentCulture = new CultureInfo("tr-TR");
        try
        {
            using var h = await Harness.CreateAsync();
            var seeded = BuildRows();
            await h.SeedAsync("t", "a", seeded);
            var before = await h.SnapshotAsync("a", "t");

            var result = await h.Mover.MoveAsync("t", "b");

            Assert.Equal(seeded.Count, result.TotalRows);
            Assert.Empty(Differences(before, await h.SnapshotAsync("b", "t")));
        }
        finally
        {
            CultureInfo.CurrentCulture = original;
        }
    }

    // Seven extreme rows, each column rotating through its values, followed by 40 random rows.
    // Every fixed list has at most seven entries, so the rotation covers each extreme value at least once.
    private static List<Wide> BuildRows()
    {
        var longs = new long[] { long.MinValue, long.MaxValue, 0 };
        // NOTE: -0.0 is not stored: SQLite keeps REAL values with an integral value as integers, so -0.0 is read back as 0.0.
        var doubles = new[] { 0d, double.Epsilon, 1e308, 0.1 + 0.2 };
        var singles = new[] { 1.1f };
        // NOTE: SQLite's NUMERIC affinity stores -10.250m as the REAL -10.25, so its trailing zero is not kept.
        // The move is compared against what the source shard returns, so this storage normalisation is not a move loss.
        var money = new[] { 0.0000000001m, 79228162514264337593543950335m, -10.250m };
        var utcs = new[]
        {
            new DateTime(2026, 6, 1, 12, 0, 0, DateTimeKind.Utc).AddTicks(1),
            DateTime.SpecifyKind(DateTime.MaxValue, DateTimeKind.Utc),
        };
        var offsets = new[]
        {
            new DateTimeOffset(2026, 6, 1, 12, 0, 0, TimeSpan.FromMinutes(345)).AddTicks(1),
            new DateTimeOffset(2026, 6, 1, 12, 0, 0, TimeSpan.FromHours(-8)),
        };
        var durations = new[] { TimeSpan.FromTicks(1), TimeSpan.FromHours(25), TimeSpan.FromHours(-3) };
        var days = new[] { DateOnly.MinValue, DateOnly.MaxValue };
        var clocks = new[] { new TimeOnly(123_456_789), TimeOnly.MaxValue };
        var kinds = new[] { Kind.Low, Kind.High };
        var levels = new[] { Level.Debug, Level.Warning, Level.Error };
        var maybeInts = new int?[] { null, int.MinValue, int.MaxValue };
        var optionalRefs = new Guid?[] { null, IdOf(1000) };
        var texts = new[]
        {
            "",
            " ",
            "a\0b",
            "x\u001fy\u001ez",
            "\U0001F600 surrogate pair",
            "مرحبا שלום",
            string.Concat(Enumerable.Repeat("0123456789", 10_000)),
        };
        var maybeTexts = new[] { null, "", "a\0b" };
        var blobs = new[] { Array.Empty<byte>(), new byte[] { 0x7F }, LargeBlob() };
        var maybeBlobs = new byte[]?[] { null, new byte[] { 0x00 } };
        var tags = new[] { new List<string>(), new List<string> { "alpha", "β-γ" }, new List<string> { "solo" } };

        var rows = new List<Wide>();
        for (var i = 0; i < texts.Length; i++)
        {
            rows.Add(new Wide
            {
                Id = IdOf(i + 1),
                TenantId = "t",
                BigNumber = Pick(longs, i),
                MaybeInt = Pick(maybeInts, i),
                Flag = i % 2 == 0,
                Ratio = Pick(doubles, i),
                Single = Pick(singles, i),
                Money = Pick(money, i),
                Utc = Pick(utcs, i),
                Offset = Pick(offsets, i),
                Duration = Pick(durations, i),
                Day = Pick(days, i),
                Clock = Pick(clocks, i),
                Kind = Pick(kinds, i),
                Severity = Pick(levels, i),
                OptionalRef = Pick(optionalRefs, i),
                Text = Pick(texts, i),
                MaybeText = Pick(maybeTexts, i),
                Blob = Pick(blobs, i),
                MaybeBlob = Pick(maybeBlobs, i),
                Tags = Pick(tags, i),
            });
        }

        var random = new Random(42);
        for (var i = 0; i < 40; i++)
        {
            rows.Add(RandomRow(random));
        }

        return rows;
    }

    private static Wide RandomRow(Random rng)
    {
        return new Wide
        {
            Id = RandomGuid(rng),
            TenantId = "t",
            BigNumber = rng.NextInt64(),
            MaybeInt = rng.Next(4) == 0 ? null : rng.Next(),
            Flag = rng.Next(2) == 0,
            Ratio = rng.NextDouble() * 2e6 - 1e6,
            Single = (float)(rng.NextDouble() * 1e6),
            Money = new decimal(rng.Next(), rng.Next(), rng.Next(), rng.Next() % 2 == 0, (byte)rng.Next(0, 29)),
            Utc = new DateTime(rng.NextInt64(DateTime.MinValue.Ticks, DateTime.MaxValue.Ticks), DateTimeKind.Utc),
            Offset = new DateTimeOffset(rng.NextInt64(new DateTime(1900, 1, 1).Ticks, new DateTime(2200, 1, 1).Ticks), TimeSpan.FromMinutes(rng.Next(-14 * 60, 14 * 60 + 1))),
            Duration = new TimeSpan(rng.NextInt64(-TimeSpan.TicksPerDay * 400, TimeSpan.TicksPerDay * 400)),
            Day = DateOnly.FromDayNumber(rng.Next(0, DateOnly.MaxValue.DayNumber + 1)),
            Clock = new TimeOnly(rng.NextInt64(0, TimeSpan.TicksPerDay)),
            Kind = (Kind)rng.Next(2),
            Severity = (Level)rng.Next(3),
            OptionalRef = rng.Next(3) == 0 ? null : RandomGuid(rng),
            Text = RandomText(rng),
            MaybeText = rng.Next(3) == 0 ? null : RandomText(rng),
            Blob = RandomBytes(rng, rng.Next(0, 64)),
            MaybeBlob = rng.Next(2) == 0 ? null : RandomBytes(rng, rng.Next(0, 64)),
            Tags = Enumerable.Range(0, rng.Next(0, 4)).Select(_ => RandomWord(rng)).ToList(),
        };
    }

    // Shared by the source snapshot and the target read so both sides are compared the same way.
    private static List<string> Differences(List<Wide> expected, List<Wide> actual)
    {
        var diffs = new List<string>();
        if (expected.Count != actual.Count)
        {
            diffs.Add($"row count {expected.Count} != {actual.Count}");
        }

        var byId = actual.ToDictionary(w => w.Id);
        foreach (var e in expected)
        {
            if (!byId.TryGetValue(e.Id, out var a))
            {
                diffs.Add($"{e.Id} missing");
                continue;
            }

            void Check(string property, bool same)
            {
                if (!same)
                {
                    diffs.Add($"{e.Id}.{property}");
                }
            }

            Check(nameof(Wide.TenantId), e.TenantId == a.TenantId);
            Check(nameof(Wide.BigNumber), e.BigNumber == a.BigNumber);
            Check(nameof(Wide.MaybeInt), e.MaybeInt == a.MaybeInt);
            Check(nameof(Wide.Flag), e.Flag == a.Flag);
            Check(nameof(Wide.Ratio), BitConverter.DoubleToInt64Bits(e.Ratio) == BitConverter.DoubleToInt64Bits(a.Ratio));
            Check(nameof(Wide.Single), BitConverter.SingleToInt32Bits(e.Single) == BitConverter.SingleToInt32Bits(a.Single));
            Check(nameof(Wide.Money), decimal.GetBits(e.Money).SequenceEqual(decimal.GetBits(a.Money)));
            Check(nameof(Wide.Utc), e.Utc.Ticks == a.Utc.Ticks);
            Check(nameof(Wide.Offset), e.Offset.UtcTicks == a.Offset.UtcTicks && e.Offset.Offset == a.Offset.Offset);
            Check(nameof(Wide.Duration), e.Duration.Ticks == a.Duration.Ticks);
            Check(nameof(Wide.Day), e.Day == a.Day);
            Check(nameof(Wide.Clock), e.Clock.Ticks == a.Clock.Ticks);
            Check(nameof(Wide.Kind), e.Kind == a.Kind);
            Check(nameof(Wide.Severity), e.Severity == a.Severity);
            Check(nameof(Wide.OptionalRef), e.OptionalRef == a.OptionalRef);
            Check(nameof(Wide.Text), e.Text == a.Text);
            Check(nameof(Wide.MaybeText), e.MaybeText == a.MaybeText);
            Check(nameof(Wide.Blob), SameBytes(e.Blob, a.Blob));
            Check(nameof(Wide.MaybeBlob), SameBytes(e.MaybeBlob, a.MaybeBlob));
            Check(nameof(Wide.Tags), e.Tags.SequenceEqual(a.Tags));
        }

        return diffs;
    }

    private static bool SameBytes(byte[]? x, byte[]? y) =>
        x is null || y is null ? x is null && y is null : x.AsSpan().SequenceEqual(y);

    private static T Pick<T>(IReadOnlyList<T> values, int index) => values[index % values.Count];

    private static Guid IdOf(int n) => new(n, 0, 0, new byte[8]);

    private static Guid RandomGuid(Random rng)
    {
        var bytes = new byte[16];
        rng.NextBytes(bytes);
        return new Guid(bytes);
    }

    private static byte[] LargeBlob()
    {
        var bytes = new byte[1 << 20];
        new Random(7).NextBytes(bytes);
        return bytes;
    }

    private static byte[] RandomBytes(Random rng, int length)
    {
        var bytes = new byte[length];
        rng.NextBytes(bytes);
        return bytes;
    }

    // Characters 0x01-0x7E include the checksum separators \u001e and \u001f.
    private static string RandomText(Random rng)
    {
        return new string(Enumerable.Range(0, rng.Next(0, 24)).Select(_ => (char)rng.Next(1, 0x7F)).ToArray());
    }

    private static string RandomWord(Random rng)
    {
        return new string(Enumerable.Range(0, rng.Next(1, 8)).Select(_ => (char)rng.Next('a', 'z' + 1)).ToArray());
    }
}
