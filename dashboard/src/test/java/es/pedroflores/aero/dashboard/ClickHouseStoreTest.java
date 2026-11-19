package es.pedroflores.aero.dashboard;

import static org.junit.jupiter.api.Assertions.*;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.*;

class ClickHouseStoreTest {
  private HttpServer server;
  private ClickHouseStore store;
  private final List<String> queries = new CopyOnWriteArrayList<>();
  private final List<String> bodies = new CopyOnWriteArrayList<>();
  private volatile int status = 200;
  private volatile String response = "";

  @BeforeEach
  void clickhouse() throws IOException {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/",
        exchange -> {
          queries.add(
              URLDecoder.decode(exchange.getRequestURI().getRawQuery(), StandardCharsets.UTF_8));
          bodies.add(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
          byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
          exchange.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
          if (bytes.length > 0) exchange.getResponseBody().write(bytes);
          exchange.close();
        });
    server.start();
    store =
        new ClickHouseStore(
            "http://127.0.0.1:" + server.getAddress().getPort(), "radar", "local-radar-demo");
  }

  @AfterEach
  void stop() {
    server.stop(0);
  }

  @Test
  void inserts_one_json_row_per_line_and_refuses_unknown_columns() throws Exception {
    store.insert("positions", List.of(Map.of("icao", "abcdef"), Map.of("icao", "123456")));
    assertTrue(
        queries.getFirst().startsWith("query=INSERT INTO aero.positions FORMAT JSONEachRow"));
    assertTrue(queries.getFirst().contains("input_format_skip_unknown_fields=0"));
    assertEquals("{\"icao\":\"abcdef\"}\n{\"icao\":\"123456\"}\n", bodies.getFirst());
    store.insert("positions", List.of());
    assertEquals(1, queries.size());
    assertThrows(
        IllegalArgumentException.class, () -> store.insert("system.users", List.of(Map.of())));
  }

  @Test
  void values_travel_as_query_parameters_never_inside_the_sql() throws Exception {
    response = "{\"eventTime\":1794268800000,\"latitude\":41.3}\n";
    var rows = store.select(RadarController.TRACK, Map.of("icao", "abcdef", "since", 5));
    assertEquals(1, rows.size());
    assertEquals(1794268800000L, rows.getFirst().get("eventTime").asLong());
    var query = queries.getFirst();
    assertTrue(query.contains("{icao:FixedString(6)}"));
    assertTrue(query.contains("&param_icao=abcdef"));
    assertTrue(query.contains("&param_since=5"));
    assertTrue(query.contains("output_format_json_quote_64bit_integers=0"));
    assertFalse(query.contains("'abcdef'"));
  }

  @Test
  void an_http_error_is_reported_with_the_reason_given_by_clickhouse() {
    status = 500;
    response = "Code: 62. DB::Exception: Syntax error\nStack trace: ...";
    var error = assertThrows(IOException.class, () -> store.select("SELECT 1"));
    assertEquals("ClickHouse HTTP 500: Code: 62. DB::Exception: Syntax error", error.getMessage());
  }
}
