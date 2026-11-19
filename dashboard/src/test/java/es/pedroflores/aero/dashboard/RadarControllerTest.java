package es.pedroflores.aero.dashboard;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.*;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RadarControllerTest {
  @TempDir Path directory;

  @Test
  void replay_day_and_end_come_from_the_manifest_of_the_replay_file() throws Exception {
    var real =
        RadarController.replay(Path.of("..", "data", "replay", "2026-11-10.jsonl.manifest.json"));
    assertEquals(Map.of("sourceDay", "2026-11-10", "replayEnd", "2026-11-10T23:59:59.580Z"), real);
    var other = directory.resolve("manifest.json");
    Files.writeString(
        other, "{\"source_day\":\"2026-11-11\",\"last_event\":\"2026-11-11T06:00:00+00:00\"}");
    assertEquals("2026-11-11T06:00:00Z", RadarController.replay(other).get("replayEnd"));
  }

  @Test
  void without_manifest_the_replay_end_is_not_announced() {
    assertEquals(Map.of(), RadarController.replay(directory.resolve("missing.json")));
  }
}
