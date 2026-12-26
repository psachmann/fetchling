using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Text;

namespace Fetchling.Core.Internals;

/// <summary>
/// Turns a <see cref="QueryKey"/> into a string that two processes agree on and that differs whenever the keys do.
/// <see cref="QueryKey.ToString"/> is only for display: <c>["a:b"]</c> and <c>["a", "b"]</c> look the same there,
/// as do <c>1</c> and <c>"1"</c>, so using it could hand one query's data to another.
/// </summary>
internal static class QueryKeyEncoder
{
    /// <summary>
    /// Encodes <paramref name="key"/>. Returns <c>false</c> when a part has a type whose text isn't known to
    /// identify its value, such as a custom record or class.
    /// </summary>
    public static bool TryEncode(QueryKey key, [NotNullWhen(true)] out string? encoded)
    {
        var builder = new StringBuilder();

        foreach (var part in key.Parts)
        {
            if (Describe(part) is not (var type, var value))
            {
                encoded = null;
                return false;
            }

            // The length keeps a value that contains separators from reading as several parts.
            builder.Append(CultureInfo.InvariantCulture, $"{type}:{value.Length}:{value};");
        }

        encoded = builder.ToString();
        return true;
    }

    // Values that are equal must get the same text: DateTime ignores its kind, DateTimeOffset compares the
    // instant, and decimal ignores trailing zeros.
    private static (string Type, string Value)? Describe(object part) =>
        part switch
        {
            string value => ("string", value),
            // Before the numbers, which an enum value would not match anyway, but its type must be part of the text.
            Enum value => ($"enum {value.GetType().FullName}", value.ToString("D")),
            bool value => ("bool", value ? "1" : "0"),
            char value => ("char", Text((int)value)),
            Guid value => ("guid", value.ToString("N")),
            sbyte value => ("sbyte", Text(value)),
            byte value => ("byte", Text(value)),
            short value => ("short", Text(value)),
            ushort value => ("ushort", Text(value)),
            int value => ("int", Text(value)),
            uint value => ("uint", Text(value)),
            long value => ("long", Text(value)),
            ulong value => ("ulong", Text(value)),
            float value => ("float", Text(value)),
            double value => ("double", Text(value)),
            decimal value => ("decimal", value.ToString("G29", CultureInfo.InvariantCulture)),
            DateTime value => ("datetime", Text(value.Ticks)),
            DateTimeOffset value => ("datetimeoffset", Text(value.UtcTicks)),
            DateOnly value => ("date", Text(value.DayNumber)),
            TimeOnly value => ("time", Text(value.Ticks)),
            TimeSpan value => ("timespan", Text(value.Ticks)),
            _ => null,
        };

    private static string Text<T>(T value)
        where T : IFormattable => value.ToString(null, CultureInfo.InvariantCulture);
}
