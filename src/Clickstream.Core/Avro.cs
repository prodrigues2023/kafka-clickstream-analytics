using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Avro;
using Avro.Generic;
using Avro.IO;

namespace Clickstream.Core;

/// <summary>Schema Registry wire format: byte 0, 4-byte big-endian schema id, Avro binary.</summary>
public static class AvroCodec
{
    public static readonly string SchemaJson = LoadSchema();
    public static readonly RecordSchema Schema = (RecordSchema)global::Avro.Schema.Parse(SchemaJson);

    private static string LoadSchema()
    {
        using var stream = typeof(AvroCodec).Assembly.GetManifestResourceStream("clickstream-event.avsc")
            ?? throw new InvalidOperationException("schema resource missing");
        using var reader = new StreamReader(stream);
        return reader.ReadToEnd();
    }

    public static byte[] Encode(ClickEvent e, int schemaId)
    {
        var record = new GenericRecord(Schema);
        record.Add("event_id", e.EventId);
        record.Add("run_id", e.RunId);
        record.Add("event_type", e.EventType);
        record.Add("session_id", e.SessionId);
        record.Add("visitor_id", e.VisitorId);
        record.Add("sequence", e.Sequence);
        record.Add("occurred_at", e.OccurredAt);
        record.Add("page", e.Page);
        record.Add("product_id", e.ProductId);
        record.Add("quantity", e.Quantity);
        record.Add("amount_cents", e.AmountCents);
        record.Add("order_id", e.OrderId);

        var buffer = new MemoryStream(256);
        buffer.WriteByte(0);
        Span<byte> id = stackalloc byte[4];
        BinaryPrimitives.WriteInt32BigEndian(id, schemaId);
        buffer.Write(id);
        new GenericDatumWriter<GenericRecord>(Schema).Write(record, new BinaryEncoder(buffer));
        return buffer.ToArray();
    }

    public static bool TryReadSchemaId(byte[]? value, out int schemaId)
    {
        schemaId = 0;
        if (value is null || value.Length < 5 || value[0] != 0) return false;
        schemaId = BinaryPrimitives.ReadInt32BigEndian(value.AsSpan(1, 4));
        return true;
    }

    public static ClickEvent Decode(byte[] value, global::Avro.Schema writerSchema)
    {
        using var stream = new MemoryStream(value, 5, value.Length - 5, writable: false);
        var reader = new GenericDatumReader<GenericRecord>(writerSchema, Schema);
        var r = reader.Read(null!, new BinaryDecoder(stream));
        return new ClickEvent(
            (string)r["event_id"], (string)r["run_id"], (string)r["event_type"],
            (string)r["session_id"], (string)r["visitor_id"], (long)r["sequence"],
            (DateTime)r["occurred_at"], (string)r["page"],
            r["product_id"] as string, r["quantity"] as int?, r["amount_cents"] as long?, r["order_id"] as string);
    }
}

/// <summary>A dependency is unavailable. Retry; never treat this as a bad record.</summary>
public sealed class TransientException(string message, Exception? inner = null) : Exception(message, inner);

public interface ISchemaSource
{
    /// <returns>null when the registry answers that the id does not exist.</returns>
    ValueTask<global::Avro.Schema?> GetAsync(int schemaId, CancellationToken ct);
}

public sealed class SchemaRegistry(HttpClient http) : ISchemaSource
{
    private readonly ConcurrentDictionary<int, global::Avro.Schema> _cache = new();

    public async ValueTask<global::Avro.Schema?> GetAsync(int schemaId, CancellationToken ct)
    {
        if (_cache.TryGetValue(schemaId, out var cached)) return cached;
        try
        {
            using var response = await http.GetAsync($"schemas/ids/{schemaId}", ct);
            if (response.StatusCode == HttpStatusCode.NotFound) return null;
            response.EnsureSuccessStatusCode();
            var body = await response.Content.ReadFromJsonAsync<JsonElement>(ct);
            var schema = global::Avro.Schema.Parse(body.GetProperty("schema").GetString()!);
            _cache[schemaId] = schema;
            return schema;
        }
        catch (Exception ex) when (ex is HttpRequestException || (ex is TaskCanceledException && !ct.IsCancellationRequested))
        {
            throw new TransientException("schema registry unavailable", ex);
        }
    }

    public async Task SetCompatibilityAsync(string subject, string level, CancellationToken ct)
    {
        using var response = await http.PutAsJsonAsync($"config/{subject}", new { compatibility = level }, ct);
        response.EnsureSuccessStatusCode();
    }

    public Task<int> RegisterAsync(string subject, CancellationToken ct) => PostSchemaAsync($"subjects/{subject}/versions", ct);

    public Task<int> LookupIdAsync(string subject, CancellationToken ct) => PostSchemaAsync($"subjects/{subject}", ct);

    private async Task<int> PostSchemaAsync(string path, CancellationToken ct)
    {
        try
        {
            using var response = await http.PostAsJsonAsync(path, new { schema = AvroCodec.SchemaJson }, ct);
            if ((int)response.StatusCode >= 500)
                throw new TransientException($"schema registry returned {(int)response.StatusCode}");
            response.EnsureSuccessStatusCode(); // a 4xx answer will not change by asking again
            var body = await response.Content.ReadFromJsonAsync<JsonElement>(ct);
            return body.GetProperty("id").GetInt32();
        }
        catch (Exception ex) when (ex is HttpRequestException { StatusCode: null }
            || (ex is TaskCanceledException && !ct.IsCancellationRequested))
        {
            throw new TransientException("schema registry unavailable", ex);
        }
    }
}

public sealed record DecodeResult(ClickEvent? Event, string? RejectReason, string? Detail)
{
    public bool Ok => RejectReason is null;
}

public static class RejectReasons
{
    public const string Deserialization = "DESERIALIZATION_FAILED";
    public const string Validation = "VALIDATION_FAILED";
}

/// <summary>Decides between "use it" and "reject it". Dependency failures throw instead.</summary>
public sealed class RecordDecoder(ISchemaSource schemas)
{
    public async ValueTask<DecodeResult> DecodeAsync(byte[]? value, DateTime nowUtc, CancellationToken ct)
    {
        if (!AvroCodec.TryReadSchemaId(value, out var schemaId))
            return new(null, RejectReasons.Deserialization, "value is not in the schema registry wire format");

        var schema = await schemas.GetAsync(schemaId, ct);
        if (schema is null) return new(null, RejectReasons.Deserialization, $"unknown schema id {schemaId}");

        ClickEvent decoded;
        try
        {
            decoded = AvroCodec.Decode(value!, schema);
        }
        catch (Exception ex)
        {
            return new(null, RejectReasons.Deserialization, ex.Message);
        }

        var error = EventValidator.Validate(decoded, nowUtc);
        return error is null ? new(decoded, null, null) : new(decoded, RejectReasons.Validation, error);
    }
}
