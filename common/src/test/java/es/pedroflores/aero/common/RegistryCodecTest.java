package es.pedroflores.aero.common;

import static org.junit.jupiter.api.Assertions.*;

import com.sun.net.httpserver.HttpServer;
import java.io.*;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.avro.Schema;
import org.apache.avro.SchemaCompatibility;
import org.apache.avro.generic.*;
import org.apache.avro.io.EncoderFactory;
import org.junit.jupiter.api.*;

class RegistryCodecTest {
  private HttpServer server;
  private String url;
  private final AtomicInteger registrations = new AtomicInteger();
  private Schema old;

  @BeforeEach
  void registry() throws Exception {
    var schema = RegistryCodec.JSON.readTree(RegistryCodec.POSITION.toString());
    var fields = (com.fasterxml.jackson.databind.node.ArrayNode) schema.get("fields");
    for (int i = fields.size() - 1; i >= 0; i--)
      if (Set.of("source", "publishedAt").contains(fields.get(i).get("name").asText()))
        fields.remove(i);
    old = new Schema.Parser().parse(schema.toString());
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/",
        exchange -> {
          String path = exchange.getRequestURI().getPath();
          String response = "{}";
          if (path.startsWith("/subjects/")) {
            registrations.incrementAndGet();
            response = "{\"id\":1}";
          }
          if (path.equals("/schemas/ids/1"))
            response =
                RegistryCodec.JSON.writeValueAsString(
                    Map.of("schema", RegistryCodec.POSITION.toString()));
          if (path.equals("/schemas/ids/2"))
            response = RegistryCodec.JSON.writeValueAsString(Map.of("schema", old.toString()));
          byte[] bytes = response.getBytes(java.nio.charset.StandardCharsets.UTF_8);
          exchange.getRequestBody().readAllBytes();
          exchange.sendResponseHeaders(200, bytes.length);
          exchange.getResponseBody().write(bytes);
          exchange.close();
        });
    server.start();
    url = "http://127.0.0.1:" + server.getAddress().getPort();
  }

  @AfterEach
  void stop() {
    server.stop(0);
  }

  private FlightEvent position() {
    var e = new FlightEvent();
    e.icao = "abc123";
    e.latitude = 37.8;
    e.longitude = -3.7;
    e.eventTime = 1794300000000L;
    e.altitudeM = 2500.;
    e.velocityMps = 180.;
    e.trackDeg = 350.;
    e.verticalRateMps = -4.;
    e.source = "synthetic test";
    return e;
  }

  @Test
  void real_avro_wire_roundtrip_preserves_nulls_and_schema_identifier() throws Exception {
    var codec = new RegistryCodec(url);
    var original = position();
    byte[] bytes = codec.writePosition(original);
    assertEquals(0, bytes[0]);
    assertEquals(1, ByteBuffer.wrap(bytes, 1, 4).getInt());
    var decoded = new RegistryCodec(url).readPosition(bytes);
    assertEquals(original.icao, decoded.icao);
    assertEquals(original.eventTime, decoded.eventTime);
    assertEquals(original.latitude, decoded.latitude);
    assertNull(decoded.callsign);
    assertNull(decoded.onGround);
    codec.writePosition(original);
    assertEquals(1, registrations.get());
  }

  @Test
  void current_reader_accepts_old_writer_and_applies_defaults() throws Exception {
    assertEquals(
        SchemaCompatibility.SchemaCompatibilityType.COMPATIBLE,
        SchemaCompatibility.checkReaderWriterCompatibility(RegistryCodec.POSITION, old).getType());
    var record = new GenericData.Record(old);
    var values =
        RegistryCodec.JSON.convertValue(
            position(),
            new com.fasterxml.jackson.core.type.TypeReference<Map<String, Object>>() {});
    for (var field : old.getFields()) record.put(field.name(), values.get(field.name()));
    var bytes = new ByteArrayOutputStream();
    bytes.write(0);
    bytes.write(ByteBuffer.allocate(4).putInt(2).array());
    var encoder = EncoderFactory.get().binaryEncoder(bytes, null);
    new GenericDatumWriter<GenericRecord>(old).write(record, encoder);
    encoder.flush();
    var decoded = new RegistryCodec(url).readPosition(bytes.toByteArray());
    assertEquals("unknown", decoded.source);
    assertEquals(0, decoded.publishedAt);
  }

  @Test
  void rejects_invalid_and_truncated_frames() throws Exception {
    var codec = new RegistryCodec(url);
    assertThrows(IOException.class, () -> codec.readPosition(new byte[] {1, 2, 3}));
    byte[] bytes = codec.writePosition(position());
    assertThrows(IOException.class, () -> codec.readPosition(Arrays.copyOf(bytes, 6)));
    var invalid = position();
    invalid.latitude = Double.NaN;
    assertThrows(IOException.class, () -> codec.writePosition(invalid));
  }

  @Test
  void heading_wrap_and_distance_are_consistent() {
    assertEquals(20, FlightMath.headingChange(350, 10));
    assertEquals(-20, FlightMath.headingChange(10, 350));
    assertEquals(0, FlightMath.distanceMeters(37, -3, 37, -3), 1e-9);
    assertEquals(111195, FlightMath.distanceMeters(0, 0, 1, 0), 100);
  }
}
