package es.pedroflores.aero.producer;

import es.pedroflores.aero.common.*;
import java.io.*;
import java.nio.file.*;
import java.util.function.Consumer;
import java.util.zip.GZIPInputStream;

public final class Replay {
  public record Options(Path file, double speed, long start, long duration, long limit) {
    public Options {
      if (!Double.isFinite(speed) || speed <= 0 || speed > 10000)
        throw new IllegalArgumentException("Velocidad fuera de rango");
      if (duration < 0 || limit < 0)
        throw new IllegalArgumentException("Duración o límite negativo");
    }
  }

  public record Result(long events, long firstEvent, long lastEvent, double seconds) {}

  public Result run(Options options, Consumer<FlightEvent> send)
      throws IOException, InterruptedException {
    long origin = System.nanoTime(), base = 0, count = 0, last = 0;
    try (var stream = Files.newInputStream(options.file());
        var gzip = new GZIPInputStream(stream);
        var reader =
            new BufferedReader(
                new InputStreamReader(gzip, java.nio.charset.StandardCharsets.UTF_8))) {
      String line;
      while ((line = reader.readLine()) != null) {
        if (Thread.currentThread().isInterrupted()) throw new InterruptedException();
        FlightEvent event = RegistryCodec.JSON.readValue(line, FlightEvent.class);
        if (!event.valid()) throw new IOException("El archivo contiene una posición inválida");
        if (event.eventTime < options.start()) continue;
        if (base == 0) {
          base = event.eventTime;
          origin = System.nanoTime();
        }
        if (options.duration() > 0 && event.eventTime - base >= options.duration()) break;
        if (last > event.eventTime)
          throw new IOException("El replay debe estar ordenado por instante de observación");
        long deadline = origin + (long) ((event.eventTime - base) * 1_000_000 / options.speed());
        while (System.nanoTime() < deadline) {
          long remaining = deadline - System.nanoTime();
          if (remaining <= 0) break;
          Thread.sleep(
              Math.min(1000, remaining / 1_000_000),
              (int) Math.min(999999, Math.max(0, remaining % 1_000_000)));
        }
        event.publishedAt = System.currentTimeMillis();
        if (event.altitudeM == null && Boolean.FALSE.equals(event.onGround)) event.onGround = null;
        send.accept(event);
        count++;
        last = event.eventTime;
        if (options.limit() > 0 && count >= options.limit()) break;
      }
    }
    return new Result(count, base, last, (System.nanoTime() - origin) / 1e9);
  }
}
