package es.pedroflores.aero.producer;

import es.pedroflores.aero.common.*;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.serialization.*;

public final class ProducerMain {
  private static String env(String key, String fallback) {
    return System.getenv().getOrDefault(key, fallback);
  }

  public static void main(String[] args) throws Exception {
    String brokers = env("KAFKA_BOOTSTRAP", "localhost:59092");
    try (var admin = Admin.create(Map.of("bootstrap.servers", brokers))) {
      for (String topic :
          List.of("flight-positions", "flight-alerts", "flight-enriched", "flight-windows")) {
        try {
          admin.createTopics(List.of(new NewTopic(topic, 3, (short) 1))).all().get();
        } catch (ExecutionException exception) {
          if (!(exception.getCause() instanceof TopicExistsException)) throw exception;
        }
      }
    }
    var config = new Properties();
    config.put("bootstrap.servers", brokers);
    config.put("key.serializer", StringSerializer.class);
    config.put("value.serializer", ByteArraySerializer.class);
    config.put("acks", "all");
    config.put("enable.idempotence", "true");
    config.put("linger.ms", "10");
    config.put("compression.type", "lz4");
    config.put("delivery.timeout.ms", "30000");
    config.put("request.timeout.ms", "10000");
    config.put("max.block.ms", "30000");
    config.put("client.id", "aeroradar-producer");
    var error = new AtomicReference<Exception>();
    try (var producer = new KafkaProducer<String, byte[]>(config)) {
      var codec = new RegistryCodec(env("SCHEMA_REGISTRY_URL", "http://localhost:58081"));
      codec.register("flight-positions-value", RegistryCodec.POSITION);
      Consumer<FlightEvent> send =
          event -> {
            if (error.get() != null)
              throw new IllegalStateException("Kafka no ha confirmado una posición", error.get());
            try {
              // El timestamp del registro es la hora de la observación, pero el broker usa
              // LogAppendTime (compose.yaml) y lo sustituye por la de llegada: si no, la retención
              // de 7 días borraría enseguida un replay de días pasados.
              producer.send(
                  new ProducerRecord<>(
                      "flight-positions",
                      null,
                      event.eventTime,
                      event.icao,
                      codec.writePosition(event)),
                  (metadata, exception) -> {
                    if (exception != null) error.compareAndSet(null, exception);
                  });
            } catch (IOException exception) {
              throw new UncheckedIOException(exception);
            }
          };
      if (env("MODE", "replay").equals("live")) {
        if (!env("OPENSKY_REDISTRIBUTION_NOTICE_ACK", "").equals("yes"))
          throw new IllegalArgumentException(
              "Revisa las condiciones de OpenSky y activa explícitamente su adaptador; no"
                  + " redistribuyas capturas sin permiso");
        var source = new OpenSky(env("OPENSKY_CLIENT_ID", ""), env("OPENSKY_CLIENT_SECRET", ""));
        var last = new HashMap<String, Long>();
        while (!Thread.currentThread().isInterrupted()) {
          long pause = Long.parseLong(env("POLL_SECONDS", "60"));
          try {
            var batch = source.fetch();
            long count = 0;
            for (var event : batch)
              if (event.eventTime > last.getOrDefault(event.icao, 0L)) {
                send.accept(event);
                last.put(event.icao, event.eventTime);
                count++;
              }
            long floor = System.currentTimeMillis() - 3600000;
            last.values().removeIf(time -> time < floor);
            producer.flush();
            System.out.println("OpenSky: " + count + " posiciones nuevas");
          } catch (OpenSky.RateLimited exception) {
            pause = exception.seconds;
            System.err.println("OpenSky: esperando por cuota");
          } catch (IOException exception) {
            pause = Math.max(60, pause);
            System.err.println(
                "OpenSky: consulta no disponible; se reintentará sin publicar datos incompletos");
          }
          Thread.sleep(Math.max(15, pause) * 1000);
        }
      } else {
        long start =
            env("REPLAY_START", "").isBlank()
                ? 0
                : Instant.parse(env("REPLAY_START", "")).toEpochMilli();
        var result =
            new Replay()
                .run(
                    new Replay.Options(
                        Path.of(env("REPLAY_FILE", "data/replay/2026-11-10.jsonl.gz")),
                        Double.parseDouble(env("REPLAY_SPEED", "10")),
                        start,
                        Long.parseLong(env("REPLAY_DURATION_SECONDS", "0")) * 1000,
                        Long.parseLong(env("REPLAY_MAX_EVENTS", "0"))),
                    send);
        producer.flush();
        if (error.get() != null) throw error.get();
        System.out.println(RegistryCodec.JSON.writeValueAsString(result));
        System.out.println("Replay finalizado. No se repite automáticamente.");
      }
    }
  }
}
