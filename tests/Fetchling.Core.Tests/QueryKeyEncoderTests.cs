namespace Fetchling.Core.Tests;

public class QueryKeyEncoderTests
{
    private enum Color
    {
        Red = 1,
    }

    private enum Size
    {
        Small = 1,
    }

    private static string? Encode(QueryKey key) => QueryKeyEncoder.TryEncode(key, out var encoded) ? encoded : null;

    [Test]
    public async Task TryEncode_DifferentKeys_NeverCollide()
    {
        QueryKey[] keys =
        [
            ["a", "b"],
            ["a:b"],
            ["ab"],
            ["a", "b", ""],
            ["a;string:1:b"],
            ["1"],
            [1],
            [1L],
            [1u],
            [1.0],
            [1m],
            [(byte)1],
            [true],
            ['1'],
            ['a'],
            ["a"],
            [Color.Red],
            [Size.Small],
            [new DateTime(1)],
            [new TimeSpan(1)],
            [new TimeOnly(1)],
            [new DateTimeOffset(1, TimeSpan.Zero)],
            [DateOnly.FromDayNumber(1)],
            [Guid.Empty],
        ];

        var encoded = keys.Select(Encode).ToList();

        using var _ = Assert.Multiple();
        await Assert.That(encoded).DoesNotContain((string?)null);
        await Assert.That(encoded.Distinct().Count()).IsEqualTo(keys.Length);
    }

    [Test]
    public async Task TryEncode_EqualKeys_EncodeTheSame()
    {
        var instant = new DateTimeOffset(2026, 1, 1, 12, 0, 0, TimeSpan.Zero);
        (QueryKey, QueryKey)[] pairs =
        [
            ([1.0m], [1.00m]),
            ([instant], [instant.ToOffset(TimeSpan.FromHours(2))]),
            ([instant.UtcDateTime], [DateTime.SpecifyKind(instant.UtcDateTime, DateTimeKind.Local)]),
        ];

        using var _ = Assert.Multiple();

        foreach (var (left, right) in pairs)
        {
            await Assert.That(left).IsEqualTo(right);
            await Assert.That(Encode(left)).IsEqualTo(Encode(right));
        }
    }

    [Test]
    public async Task TryEncode_UnsupportedPart_ReturnsFalse()
    {
        await Assert.That(Encode(["users", new Version(1, 0)])).IsNull();
    }
}
