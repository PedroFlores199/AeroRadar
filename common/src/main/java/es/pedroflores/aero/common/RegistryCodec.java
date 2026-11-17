package es.pedroflores.aero.common;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.*;
import java.net.URI;
import java.net.http.*;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.avro.Schema;
import org.apache.avro.generic.*;
import org.apache.avro.io.*;

public class RegistryCodec implements Serializable {
  public static final ObjectMapper JSON = new ObjectMapper();
  public static final Schema POSITION = schema("position");
  public static final Schema ALERT = schema("alert");
  private final String base;
  private transient HttpClient client;
  private transient Map<Integer, Schema> cache;
  private transient Map<String, Integer> identifiers;

  public RegistryCodec(String base) {
    this.base = base.replaceAll("/$", "");
  }

  private static Schema schema(String name) {
    try (var stream = RegistryCodec.class.getResourceAsStream("/schemas/" + name + ".avsc")) {
      return new Schema.Parser().parse(Objects.requireNonNull(stream));
    } catch (IOException exception) {
      throw new UncheckedIOException(exception);
    }
  }

  private synchronized void initialize() {
    if (client == null) {
      client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
      cache = new ConcurrentHashMap<>();
      identifiers = new ConcurrentHashMap<>();
    }
  }

  public int register(String subject, Schema schema) throws IOException {
    initialize();
    Integer existing = identifiers.get(subject);
    if (existing != null) return existing;
    request(
        "/config/" + subject, "PUT", JSON.writeValueAsString(Map.of("compatibility", "BACKWARD")));
    var response =
        JSON.readTree(
            request(
                "/subjects/" + subject + "/versions",
                "POST",
                JSON.writeValueAsString(
                    Map.of("schemaType", "AVRO", "schema", schema.toString()))));
    int id = response.get("id").asInt();
    cache.put(id, schema);
    identifiers.put(subject, id);
    return id;
  }

  private String request(String path, String method, String body) throws IOException {
    initialize();
    var builder =
        HttpRequest.newBuilder(URI.create(base + path))
            .timeout(Duration.ofSeconds(10))
            .header("Content-Type", "application/vnd.schemaregistry.v1+json");
    builder.method(
        method,
        body == null
            ? HttpRequest.BodyPublishers.noBody()
            : HttpRequest.BodyPublishers.ofString(body));
    try {
      var response = client.send(builder.build(), HttpResponse.BodyHandlers.ofString());
      if (response.statusCode() < 200 || response.statusCode() >= 300)
        throw new IOException("Schema Registry HTTP " + response.statusCode());
      return response.body();
    } catch (InterruptedException exception) {
      Thread.currentThread().interrupt();
      throw new IOException(exception);
    }
  }

  public byte[] writePosition(FlightEvent event) throws IOException {
    if (!event.valid()) throw new IOException("Posición no válida");
    return write(event, POSITION, register("flight-positions-value", POSITION));
  }

  public byte[] writeAlert(AirAlert alert) throws IOException {
    return write(alert, ALERT, register("flight-alerts-value", ALERT));
  }

  private byte[] write(Object object, Schema schema, int id) throws IOException {
    Map<String, Object> values =
        JSON.convertValue(object, new TypeReference<Map<String, Object>>() {});
    var record = new GenericData.Record(schema);
    for (var field : schema.getFields()) record.put(field.name(), values.get(field.name()));
    var output = new ByteArrayOutputStream();
    output.write(0);
    output.write(ByteBuffer.allocate(4).putInt(id).array());
    var encoder = EncoderFactory.get().binaryEncoder(output, null);
    new GenericDatumWriter<GenericRecord>(schema).write(record, encoder);
    encoder.flush();
    return output.toByteArray();
  }

  public FlightEvent readPosition(byte[] bytes) throws IOException {
    return JSON.convertValue(read(bytes, POSITION), FlightEvent.class);
  }

  public AirAlert readAlert(byte[] bytes) throws IOException {
    return JSON.convertValue(read(bytes, ALERT), AirAlert.class);
  }

  private Map<String, Object> read(byte[] bytes, Schema reader) throws IOException {
    initialize();
    if (bytes == null || bytes.length < 5 || bytes[0] != 0)
      throw new IOException("Cabecera Avro no válida");
    int id = ByteBuffer.wrap(bytes, 1, 4).getInt();
    Schema writer = cache.get(id);
    if (writer == null) {
      writer =
          new Schema.Parser()
              .parse(
                  JSON.readTree(request("/schemas/ids/" + id, "GET", null)).get("schema").asText());
      cache.put(id, writer);
    }
    var record =
        new GenericDatumReader<GenericRecord>(writer, reader)
            .read(null, DecoderFactory.get().binaryDecoder(bytes, 5, bytes.length - 5, null));
    var values = new LinkedHashMap<String, Object>();
    for (var field : reader.getFields()) {
      Object value = record.get(field.name());
      values.put(field.name(), value instanceof CharSequence ? value.toString() : value);
    }
    return values;
  }
}
