package es.pedroflores.aero.producer;

import static org.junit.jupiter.api.Assertions.*;

import es.pedroflores.aero.common.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.zip.GZIPOutputStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ReplayTest {
  @TempDir Path directory;

  private Path file(long... times) throws Exception {
    Path file = directory.resolve("capture.jsonl.gz");
    try (var gzip = new GZIPOutputStream(Files.newOutputStream(file))) {
      for (long time : times) {
        var event = new FlightEvent();
        event.icao = "abcdef";
        event.eventTime = time;
        event.latitude = 40;
        event.longitude = -3;
        event.onGround = false;
        gzip.write(
            (RegistryCodec.JSON.writeValueAsString(event) + "\n").getBytes(StandardCharsets.UTF_8));
      }
    }
    return file;
  }

  @Test
  void preservesSourceClockAndBoundsWithoutLooping() throws Exception {
    long start = 1794268800000L;
    var events = new ArrayList<FlightEvent>();
    var result =
        new Replay()
            .run(
                new Replay.Options(file(start, start + 10, start + 20), 10000, start + 10, 0, 1),
                events::add);
    assertEquals(1, result.events());
    assertEquals(start + 10, events.getFirst().eventTime);
    assertTrue(events.getFirst().publishedAt >= System.currentTimeMillis() - 5000);
    assertNull(events.getFirst().onGround);
  }

  @Test
  void refusesOutOfOrderSourceAndInvalidSpeed() throws Exception {
    var replay = new Replay();
    Path source = file(1794268800010L, 1794268800000L);
    assertThrows(
        java.io.IOException.class,
        () -> replay.run(new Replay.Options(source, 10000, 0, 0, 0), event -> {}));
    assertThrows(
        IllegalArgumentException.class, () -> new Replay.Options(source, Double.NaN, 0, 0, 0));
  }

  @Test
  void respectsExclusiveDurationAndSubMillisecondPacing() throws Exception {
    long start = 1794268800000L;
    var events = new ArrayList<FlightEvent>();
    var result =
        new Replay()
            .run(
                new Replay.Options(file(start, start + 1, start + 2), 10000, 0, 2, 0), events::add);
    assertEquals(2, result.events());
    assertEquals(start + 1, result.lastEvent());
  }
}
