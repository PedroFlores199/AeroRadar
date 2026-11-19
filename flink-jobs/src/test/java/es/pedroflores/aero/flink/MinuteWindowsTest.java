package es.pedroflores.aero.flink;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import es.pedroflores.aero.common.*;
import java.util.*;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.Test;

class MinuteWindowsTest {
  private static EnrichedFlight observed(
      String icao, int seconds, String zone, boolean onGround, String movement, String airport) {
    var flight = new EnrichedFlight();
    flight.position = TrajectoryTest.event(seconds);
    flight.position.icao = icao;
    flight.position.publishedAt = 1000 + seconds;
    if (onGround) {
      flight.position.onGround = true;
      flight.position.altitudeM = null;
    }
    flight.zone = zone;
    flight.movement = movement;
    flight.nearestAirport = airport;
    return flight;
  }

  @Test
  void real_flink_windows_count_distinct_airborne_aircraft_and_movements_per_minute_and_zone()
      throws Exception {
    var input =
        List.of(
            observed("aaaaaa", 0, "Norte", false, "", "BCN"),
            observed("aaaaaa", 10, "Norte", false, "", "BCN"),
            observed("bbbbbb", 20, "Norte", true, "landing_observed", "BCN"),
            observed("cccccc", 30, "Norte", false, "takeoff_observed", "BCN"),
            observed("dddddd", 40, "Centro y sur", false, "takeoff_observed", "MAD"),
            observed("aaaaaa", 70, "Norte", false, "", "GRO"));
    var environment = StreamExecutionEnvironment.createLocalEnvironment(1);
    var events =
        environment
            .fromData(input)
            .assignTimestampsAndWatermarks(
                WatermarkStrategy.<EnrichedFlight>forMonotonousTimestamps()
                    .withTimestampAssigner((event, time) -> event.position.eventTime));
    var windows = new TreeMap<String, JsonNode>();
    try (var iterator = AirspaceJob.minuteWindows(events).executeAndCollect()) {
      while (iterator.hasNext()) {
        var window = RegistryCodec.JSON.readTree(iterator.next());
        windows.put(
            (window.get("minute").asLong() - TrajectoryTest.BASE) / 60000
                + " "
                + window.get("zone").asText(),
            window);
      }
    }
    assertEquals(Set.of("0 Norte", "0 Centro y sur", "1 Norte"), windows.keySet());
    var north = windows.get("0 Norte");
    assertEquals(2, north.get("airborneAircraft").asInt());
    assertEquals(4, north.get("positionCount").asInt());
    assertEquals(Map.of("BCN", 1), map(north.get("landingsObserved")));
    assertEquals(Map.of("BCN", 1), map(north.get("takeoffsObserved")));
    assertEquals(1030, north.get("publishedAt").asLong());
    assertEquals(Map.of("MAD", 1), map(windows.get("0 Centro y sur").get("takeoffsObserved")));
    var next = windows.get("1 Norte");
    assertEquals(1, next.get("airborneAircraft").asInt());
    assertEquals(Map.of(), map(next.get("landingsObserved")));
  }

  private static Map<String, Integer> map(JsonNode node) {
    var result = new HashMap<String, Integer>();
    for (var entry : node.properties()) result.put(entry.getKey(), entry.getValue().asInt());
    return result;
  }
}
