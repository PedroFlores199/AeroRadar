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

  /**
   * Última posición de cada avión visto en la última media hora del reloj de la fuente, que es lo
   * que conserva {@link RadarState}. Sin FINAL: un duplicado repite la misma fila.
   */
  static final String RESTORE_POSITIONS =
      "SELECT "
          + ClickHouseRows.POSITION_COLUMNS
          + " FROM aero.positions"
          + " WHERE event_time >= (SELECT max(event_time) FROM aero.positions) - INTERVAL 30 MINUTE"
          + " ORDER BY event_time DESC LIMIT 1 BY icao LIMIT 10000";

  static final String RESTORE_ALERTS =
      "SELECT "
          + ClickHouseRows.ALERT_COLUMNS
          + " FROM aero.alerts FINAL ORDER BY event_time DESC LIMIT 1000";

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
        for (var row : store.select(RESTORE_POSITIONS)) state.restored(ClickHouseRows.flight(row));
        for (var row : store.select(RESTORE_ALERTS)) state.alert(ClickHouseRows.alert(row));
        consume();
      } catch (InterruptedException exception) {
        Thread.currentThread().interrupt();
        return;
      } catch (Exception exception) {
        state.connected(false);
        LOG.warn(
            "Proyección no disponible: {}: {}",
            exception.getClass().getSimpleName(),
            exception.getMessage());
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
        project(records, codec, System.currentTimeMillis());
        consumer.commitSync();
      }
    }
  }

  /**
   * Inserta el lote en ClickHouse y, solo si se han insertado las tres tablas, actualiza el mapa.
   * Los offsets se confirman después: si algo falla, el lote entero se vuelve a leer y las claves
   * de ReplacingMergeTree absorben lo que ya se hubiera insertado (at-least-once).
   */
  void project(Iterable<ConsumerRecord<byte[], byte[]>> records, RegistryCodec codec, long received)
      throws Exception {
    var positions = new ArrayList<Map<String, Object>>();
    var alerts = new ArrayList<Map<String, Object>>();
    var windows = new ArrayList<Map<String, Object>>();
    var projected = new ArrayList<EnrichedFlight>();
    var noticed = new ArrayList<AirAlert>();
    for (var record : records) {
      if (record.topic().equals("flight-enriched")) {
        var event = RegistryCodec.JSON.readValue(record.value(), EnrichedFlight.class);
        positions.add(ClickHouseRows.position(event, received));
        projected.add(event);
      } else if (record.topic().equals("flight-alerts")) {
        var alert = codec.readAlert(record.value());
        alerts.add(ClickHouseRows.alert(alert, received));
        noticed.add(alert);
      } else {
        var window = RegistryCodec.JSON.readTree(record.value());
        windows.add(ClickHouseRows.window(window, received));
      }
    }
    store.insert("positions", positions);
    store.insert("alerts", alerts);
    store.insert("windows", windows);
    projected.forEach(state::position);
    noticed.forEach(state::alert);
  }
}
