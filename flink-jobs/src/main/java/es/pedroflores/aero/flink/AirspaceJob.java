package es.pedroflores.aero.flink;

import es.pedroflores.aero.common.*;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.*;
import org.apache.flink.api.common.typeinfo.*;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.*;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.kafka.clients.producer.ProducerRecord;

public final class AirspaceJob {
  /**
   * Caducidad de las transacciones de las salidas a Kafka: 15 min, el máximo que admite el broker
   * (KAFKA_TRANSACTION_MAX_TIMEOUT_MS en compose.yaml). Flink precompromete la transacción en el
   * checkpoint y la confirma al completarlo; si el job está caído más tiempo que esto entre los dos
   * pasos, Kafka la aborta y esas salidas se pierden. Con 60 s bastaba con que recrear el
   * JobManager tardara un minuto.
   */
  static final long TRANSACTION_TIMEOUT_MS = 900_000;

  private static String env(String key, String fallback) {
    return System.getenv().getOrDefault(key, fallback);
  }

  public static void main(String[] args) throws Exception {
    var configuration = new Configuration();
    configuration.set(CheckpointingOptions.CHECKPOINT_STORAGE, "filesystem");
    configuration.set(
        CheckpointingOptions.CHECKPOINTS_DIRECTORY, env("CHECKPOINT_PATH", "file:///checkpoints"));
    configuration.set(
        CheckpointingOptions.EXTERNALIZED_CHECKPOINT_RETENTION,
        ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
    var environment = StreamExecutionEnvironment.getExecutionEnvironment(configuration);
    environment.setParallelism(1);
    environment.enableCheckpointing(2000);
    environment.getCheckpointConfig().setMinPauseBetweenCheckpoints(1000);
    environment.getCheckpointConfig().setCheckpointTimeout(60000);
    pipeline(environment);
    environment.execute("AeroRadar · event-time trajectories and CEP");
  }

  /** Monta el grafo del job. Cada operador lleva un uid fijo para poder restaurar su estado. */
  static void pipeline(StreamExecutionEnvironment environment) {
    var source =
        KafkaSource.<FlightEvent>builder()
            .setBootstrapServers(env("KAFKA_BOOTSTRAP", "kafka:9092"))
            .setTopics("flight-positions")
            .setGroupId("aeroradar-flink-v1")
            .setStartingOffsets(OffsetsInitializer.earliest())
            .setValueOnlyDeserializer(new Positions())
            .setProperty("commit.offsets.on.checkpoint", "true")
            .build();
    var positions =
        environment
            .fromSource(
                source,
                WatermarkStrategy.<FlightEvent>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                    .withTimestampAssigner((event, timestamp) -> event.eventTime)
                    .withIdleness(Duration.ofSeconds(30)),
                "Avro positions")
            .uid("positions-source");
    var tracked =
        positions
            .keyBy(event -> event.icao)
            .process(new Trajectory())
            .name("Trajectory and coverage")
            .uid("trajectory-state");
    tracked
        .map(
            event -> {
              try {
                return RegistryCodec.JSON.writeValueAsString(event);
              } catch (IOException exception) {
                throw new java.io.UncheckedIOException(exception);
              }
            })
        .returns(Types.STRING)
        .name("Enriched JSON")
        .uid("enriched-json")
        .sinkTo(strings("flight-enriched", "enriched"))
        .uid("enriched-sink");
    var alerts = tracked.getSideOutput(Trajectory.ALERTS).union(Descent.detect(tracked));
    alerts
        .sinkTo(
            KafkaSink.<AirAlert>builder()
                .setBootstrapServers(env("KAFKA_BOOTSTRAP", "kafka:9092"))
                .setRecordSerializer(new Alerts())
                .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
                .setTransactionalIdPrefix("aeroradar-alerts-v1-")
                .setProperty("transaction.timeout.ms", String.valueOf(TRANSACTION_TIMEOUT_MS))
                .build())
        .uid("alert-sink");
    minuteWindows(tracked).sinkTo(strings("flight-windows", "windows")).uid("windows-sink");
  }

  /** Ventanas fijas de un minuto de tiempo de evento por zona. */
  static SingleOutputStreamOperator<String> minuteWindows(DataStream<EnrichedFlight> tracked) {
    return tracked
        .keyBy(event -> event.zone)
        .window(TumblingEventTimeWindows.of(Duration.ofMinutes(1)))
        .process(new MinuteWindows())
        .name("One-minute observed traffic")
        .uid("minute-windows");
  }

  private static KafkaSink<String> strings(String topic, String prefix) {
    return KafkaSink.<String>builder()
        .setBootstrapServers(env("KAFKA_BOOTSTRAP", "kafka:9092"))
        .setRecordSerializer(
            KafkaRecordSerializationSchema.builder()
                .setTopic(topic)
                .setValueSerializationSchema(new SimpleStringSchema())
                .build())
        .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
        .setTransactionalIdPrefix("aeroradar-" + prefix + "-v1-")
        .setProperty("transaction.timeout.ms", String.valueOf(TRANSACTION_TIMEOUT_MS))
        .build();
  }

  static final class Positions implements DeserializationSchema<FlightEvent> {
    private final RegistryCodec codec =
        new RegistryCodec(env("SCHEMA_REGISTRY_URL", "http://schema-registry:8081"));

    public FlightEvent deserialize(byte[] bytes) throws IOException {
      var event = codec.readPosition(bytes);
      if (!event.valid()) throw new IOException("Posición no válida en flight-positions");
      return event;
    }

    public boolean isEndOfStream(FlightEvent event) {
      return false;
    }

    public TypeInformation<FlightEvent> getProducedType() {
      return TypeInformation.of(FlightEvent.class);
    }
  }

  static final class Alerts implements KafkaRecordSerializationSchema<AirAlert> {
    private final RegistryCodec codec =
        new RegistryCodec(env("SCHEMA_REGISTRY_URL", "http://schema-registry:8081"));

    public ProducerRecord<byte[], byte[]> serialize(
        AirAlert event, KafkaSinkContext context, Long timestamp) {
      try {
        return new ProducerRecord<>(
            "flight-alerts",
            null,
            event.eventTime,
            event.icao.getBytes(StandardCharsets.UTF_8),
            codec.writeAlert(event));
      } catch (IOException exception) {
        throw new java.io.UncheckedIOException(exception);
      }
    }
  }
}
