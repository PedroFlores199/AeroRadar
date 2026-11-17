package es.pedroflores.aero.dashboard;

import es.pedroflores.aero.common.*;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.util.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.*;
import org.slf4j.*;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

@Component
public class KafkaProjection {
  private static final Logger LOG = LoggerFactory.getLogger(KafkaProjection.class);
  private final ClickHouseStore store;
  private final RadarState state;
  private final String brokers, registry;
  private volatile boolean running = true;
  private Thread thread;

  public KafkaProjection(ClickHouseStore store, RadarState state, Environment environment) {
    this.store = store;
    this.state = state;
    brokers = environment.getProperty("app.kafka-bootstrap", "localhost:59092");
    registry = environment.getProperty("app.schema-registry", "http://localhost:58081");
  }

  @PostConstruct
  void start() {
    thread = Thread.ofPlatform().name("clickhouse-projection").start(this::run);
  }

  @PreDestroy
  void stop() throws InterruptedException {
    running = false;
    thread.interrupt();
    thread.join(10000);
  }

  void run() {
    while (running) {
      try {
        for (var row :
            store.select(
                "SELECT argMax(payload,tuple(eventTime,receivedAt)) AS payload FROM aero.positions"
                    + " GROUP BY icao ORDER BY max(eventTime) DESC LIMIT 10000"))
          state.restored(
              RegistryCodec.JSON.readValue(row.get("payload").asText(), EnrichedFlight.class));
        for (var row :
            store.select(
                "SELECT payload FROM aero.alerts FINAL ORDER BY eventTime DESC LIMIT 1000"))
          state.alert(RegistryCodec.JSON.readValue(row.get("payload").asText(), AirAlert.class));
        consume();
      } catch (InterruptedException exception) {
        Thread.currentThread().interrupt();
        return;
      } catch (Exception exception) {
        state.connected(false);
        LOG.warn("Projection unavailable: {}", exception.getClass().getSimpleName());
        try {
          Thread.sleep(2000);
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          return;
        }
      }
    }
  }

  void consume() throws Exception {
    var config = new Properties();
    config.put("bootstrap.servers", brokers);
    config.put("group.id", "aeroradar-clickhouse-v1");
    config.put("key.deserializer", ByteArrayDeserializer.class);
    config.put("value.deserializer", ByteArrayDeserializer.class);
    config.put("enable.auto.commit", "false");
    config.put("auto.offset.reset", "earliest");
    config.put("isolation.level", "read_committed");
    config.put("max.poll.records", "500");
    var codec = new RegistryCodec(registry);
    try (var consumer = new KafkaConsumer<byte[], byte[]>(config)) {
      consumer.subscribe(List.of("flight-enriched", "flight-alerts", "flight-windows"));
      while (running) {
        var records = consumer.poll(Duration.ofMillis(500));
        state.connected(true);
        if (records.isEmpty()) continue;
        var positions = new ArrayList<Map<String, Object>>();
        var alerts = new ArrayList<Map<String, Object>>();
        var windows = new ArrayList<Map<String, Object>>();
        var projected = new ArrayList<EnrichedFlight>();
        var noticed = new ArrayList<AirAlert>();
        long received = System.currentTimeMillis();
        for (var record : records) {
          if (record.topic().equals("flight-enriched")) {
            String payload = new String(record.value(), java.nio.charset.StandardCharsets.UTF_8);
            var event = RegistryCodec.JSON.readValue(payload, EnrichedFlight.class);
            positions.add(
                Map.of(
                    "icao",
                    event.position.icao,
                    "eventTime",
                    event.position.eventTime,
                    "publishedAt",
                    event.position.publishedAt,
                    "receivedAt",
                    received,
                    "payload",
                    payload));
            projected.add(event);
          } else if (record.topic().equals("flight-alerts")) {
            var alert = codec.readAlert(record.value());
            alerts.add(
                Map.of(
                    "id",
                    alert.id,
                    "type",
                    alert.type,
                    "icao",
                    alert.icao,
                    "eventTime",
                    alert.eventTime,
                    "receivedAt",
                    received,
                    "payload",
                    RegistryCodec.JSON.writeValueAsString(alert)));
            noticed.add(alert);
          } else {
            String payload = new String(record.value(), java.nio.charset.StandardCharsets.UTF_8);
            var window = RegistryCodec.JSON.readTree(payload);
            windows.add(
                Map.of(
                    "minute",
                    window.get("minute").asLong(),
                    "zone",
                    window.get("zone").asText(),
                    "receivedAt",
                    received,
                    "payload",
                    payload));
          }
        }
        store.insert("positions", positions);
        store.insert("alerts", alerts);
        store.insert("windows", windows);
        projected.forEach(state::position);
        noticed.forEach(state::alert);
        consumer.commitSync();
      }
    }
  }
}
