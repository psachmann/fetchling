using System.Buffers;
using System.Text.Json;

namespace Fetchling.Core.Internals;

/// <summary>
/// The format of <see cref="Hydration.IQueryCachePersistence"/> payloads. The two sides can come from different
/// deployments, so a payload carries a version, and one that can't be read throws <see cref="JsonException"/>.
/// </summary>
internal static class HydrationPayload
{
    private const int Version = 1;

    // The default of Utf8JsonWriter. The reader's own default of 64 would reject data the writer accepted.
    private const int MaxDepth = 1000;

    public static byte[] Write(IEnumerable<(string Key, DehydratedEntry Entry)> entries)
    {
        var buffer = new ArrayBufferWriter<byte>();

        using (var writer = new Utf8JsonWriter(buffer))
        {
            writer.WriteStartObject();
            writer.WriteNumber("version", Version);
            writer.WriteStartArray("queries");

            foreach (var (key, entry) in entries)
            {
                writer.WriteStartObject();
                writer.WriteString("key", key);
                writer.WriteBoolean("infinite", entry.IsInfinite);
                writer.WriteString("updatedAt", entry.UpdatedAt);
                writer.WritePropertyName("data");
                writer.WriteRawValue(entry.Data, skipInputValidation: true);
                writer.WriteEndObject();
            }

            writer.WriteEndArray();
            writer.WriteEndObject();
        }

        return buffer.WrittenSpan.ToArray();
    }

    public static IReadOnlyList<(string Key, SerializedHydration Data)> Read(ReadOnlyMemory<byte> payload)
    {
        using var document = JsonDocument.Parse(payload, new JsonDocumentOptions { MaxDepth = MaxDepth });

        try
        {
            var root = document.RootElement;
            var version = root.GetProperty("version").GetInt32();

            if (version != Version)
            {
                throw new JsonException($"Unsupported payload version {version}; expected {Version}.");
            }

            var result = new List<(string, SerializedHydration)>();

            foreach (var query in root.GetProperty("queries").EnumerateArray())
            {
                var key = query.GetProperty("key").GetString() ?? throw new JsonException("A key is null.");

                result.Add(
                    (
                        key,
                        new SerializedHydration(
                            query.GetProperty("infinite").GetBoolean(),
                            // Detached from the document, which is disposed here.
                            query.GetProperty("data").Clone(),
                            query.GetProperty("updatedAt").GetDateTimeOffset()
                        )
                    )
                );
            }

            return result;
        }
        catch (Exception ex) when (ex is InvalidOperationException or KeyNotFoundException or FormatException)
        {
            throw new JsonException("The payload does not have the expected structure.", ex);
        }
    }
}
