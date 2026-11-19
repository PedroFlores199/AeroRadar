package es.pedroflores.aero.flink;

import static org.junit.jupiter.api.Assertions.*;

import es.pedroflores.aero.common.*;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.zip.GZIPInputStream;
import org.junit.jupiter.api.Test;

/**
 * Recorre el día real del replay con la clase Trajectory y el test harness, sin Kafka ni el resto
 * del job, y cuenta los despegues y aterrizajes por aeropuerto. Con la regla anterior, 300 m sobre
 * el nivel del mar, casi todos salían en Madrid y ninguno en Barcelona, Lisboa o Málaga.
 */
class FullDayMovementsTest {
  private static final Path REPLAY = Path.of("..", "data", "replay", "2026-11-10.jsonl.gz");

  @Test
  void the_real_day_has_takeoffs_and_landings_at_sea_level_airports() throws Exception {
    var movements = new TreeMap<String, int[]>();
    try (var harness = TrajectoryTest.harness();
        var lines =
            new BufferedReader(
                new InputStreamReader(
                    new GZIPInputStream(Files.newInputStream(REPLAY)), StandardCharsets.UTF_8))) {
      harness.open();
      long count = 0, clock = 0;
      for (String line; (line = lines.readLine()) != null; ) {
        var event = RegistryCodec.JSON.readValue(line, FlightEvent.class);
        // Igual que Replay: sin altitud, «no en tierra» pasa a desconocido.
        if (event.altitudeM == null && Boolean.FALSE.equals(event.onGround)) event.onGround = null;
        harness.processElement(event, event.eventTime);
        clock = Math.max(clock, event.eventTime);
        if (++count % 2000 == 0) {
          harness.processWatermark(clock - 5001);
          count(harness.extractOutputValues(), movements);
          harness.getOutput().clear();
        }
      }
      count(harness.extractOutputValues(), movements);
    }
    int takeoffs = movements.values().stream().mapToInt(value -> value[0]).sum();
    int landings = movements.values().stream().mapToInt(value -> value[1]).sum();
    var summary = new StringJoiner(", ");
    movements.forEach((code, value) -> summary.add(code + " " + value[0] + "/" + value[1]));
    System.out.printf(
        "Día completo: %d despegues y %d aterrizajes en %d aeropuertos (%s)%n",
        takeoffs, landings, movements.size(), summary);
    for (String code : List.of("BCN", "LIS", "AGP", "VLC", "BIO", "OPO")) {
      var value = movements.get(code);
      assertNotNull(value, code);
      assertTrue(value[0] > 0 && value[1] > 0, code);
    }
    int madrid = Arrays.stream(movements.get("MAD")).sum();
    assertTrue(madrid < (takeoffs + landings) / 2, "Madrid no puede llevarse la mitad");
  }

  private static void count(List<EnrichedFlight> outputs, Map<String, int[]> movements) {
    for (var output : outputs)
      if (!output.movement.isEmpty())
        movements
            .computeIfAbsent(output.nearestAirport, code -> new int[2])[
            output.movement.equals("takeoff_observed") ? 0 : 1]++;
  }
}
