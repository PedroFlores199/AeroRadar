package es.pedroflores.aero.dashboard;

import static org.junit.jupiter.api.Assertions.*;

import com.sun.net.httpserver.HttpServer;
import es.pedroflores.aero.common.*;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.*;
import org.springframework.mock.env.MockEnvironment;

/** La proyección contra un ClickHouse y un Schema Registry simulados en el mismo servidor HTTP. */
class KafkaProjectionTest {
  private HttpServer server;
  private String url;
  private final List<String> inserts = new CopyOnWriteArrayList<>();
  private volatile int clickhouseStatus = 200;

  @BeforeEach
  void services() throws Exception {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/",
        exchange -> {
          String path = exchange.getRequestURI().getPath();
          String query = exchange.getRequestURI().getRawQuery();
          exchange.getRequestBody().readAllBytes();
          String response = "{}";
          int status = 200;
          if (query != null && query.startsWith("query=")) {
            inserts.add(URLDecoder.decode(query, StandardCharsets.UTF_8).split(" FORMAT")[0]);
            status = clickhouseStatus;
            response = "";
          } else if (path.startsWith("/subjects/")) response = "{\"id\":1}";
          else if (path.equals("/schemas/ids/1"))
            response =
                RegistryCodec.JSON.writeValueAsString(
                    Map.of("schema", RegistryCodec.ALERT.toString()));
          byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
          exchange.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
          if (bytes.length > 0) exchange.getResponseBody().write(bytes);
          exchange.close();
        });
    server.start();
    url = "http://127.0.0.1:" + server.getAddress().getPort();
  }

  @AfterEach
  void stop() {
    server.stop(0);
  }

  private List<ConsumerRecord<byte[], byte[]>> batch(RegistryCodec codec) throws Exception {
    var flight = ClickHouseRowsTest.flight();
    var alert = AirAlert.from(flight.position, "circling", "mensaje", flight.position.eventTime);
    String window =
        "{\"minute\":1794268800000,\"zone\":\"Norte\",\"airborneAircraft\":1,"
            + "\"positionCount\":1,\"landingsObserved\":{},\"takeoffsObserved\":{\"BCN\":1},"
            + "\"publishedAt\":1794268805000}";
    return List.of(
        new ConsumerRecord<>(
            "flight-enriched", 0, 0, null, RegistryCodec.JSON.writeValueAsBytes(flight)),
        new ConsumerRecord<>("flight-alerts", 0, 0, null, codec.writeAlert(alert)),
        new ConsumerRecord<>(
            "flight-windows", 0, 0, null, window.getBytes(StandardCharsets.UTF_8)));
  }

  private KafkaProjection projection(RadarState state) {
    var environment = new MockEnvironment().withProperty("app.clickhouse-url", url);
    return new KafkaProjection(new ClickHouseStore(environment), state, environment);
  }

  @Test
  void a_batch_is_inserted_in_the_three_tables_before_the_map_shows_it() throws Exception {
    var state = new RadarState();
    var codec = new RegistryCodec(url);
    projection(state).project(batch(codec), codec, System.currentTimeMillis());
    assertEquals(
        List.of(
            "query=INSERT INTO aero.positions",
            "query=INSERT INTO aero.alerts",
            "query=INSERT INTO aero.windows"),
        inserts);
    var snapshot = state.snapshot();
    assertEquals(1, ((List<?>) snapshot.get("planes")).size());
    assertEquals(1, ((List<?>) snapshot.get("alerts")).size());
  }

  @Test
  void if_clickhouse_fails_nothing_is_shown_and_the_batch_is_not_confirmed() throws Exception {
    var state = new RadarState();
    var codec = new RegistryCodec(url);
    var batch = batch(codec);
    clickhouseStatus = 500;
    assertThrows(
        java.io.IOException.class,
        () -> projection(state).project(batch, codec, System.currentTimeMillis()));
    assertEquals(0L, state.snapshot().get("positionsReceivedThisProcess"));
    assertEquals(List.of(), state.snapshot().get("alerts"));
  }
}
