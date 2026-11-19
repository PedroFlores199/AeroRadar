package es.pedroflores.aero.flink;

import static org.junit.jupiter.api.Assertions.*;

import es.pedroflores.aero.common.*;
import java.util.*;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

class TrajectoryTest {
  static final long BASE = 1794268800000L;

  static FlightEvent event(int seconds) {
    var event = new FlightEvent();
    event.icao = "abcdef";
    event.callsign = "TEST001";
    event.latitude = 40;
    event.longitude = -3;
    event.altitudeM = 3000.;
    event.velocityMps = 100.;
    event.trackDeg = 0.;
    event.verticalRateMps = 0.;
    event.onGround = false;
    event.eventTime = BASE + seconds * 1000L;
    event.publishedAt = 1000;
    event.source = "synthetic unit test";
    return event;
  }

  static KeyedOneInputStreamOperatorTestHarness<String, FlightEvent, EnrichedFlight> harness()
      throws Exception {
    return new KeyedOneInputStreamOperatorTestHarness<>(
        new KeyedProcessOperator<>(new Trajectory()), position -> position.icao, Types.STRING);
  }

  @Test
  void distance_and_observed_vertical_speed_ignore_duplicates() throws Exception {
    try (var harness = harness()) {
      harness.open();
      var first = event(0);
      harness.processElement(first, first.eventTime);
      var second = event(10);
      second.latitude += .01;
      second.altitudeM = 2800.;
      second.verticalRateMps = null;
      harness.processElement(second, second.eventTime);
      harness.processElement(second, second.eventTime);
      var output = harness.extractOutputValues();
      assertEquals(2, output.size());
      var last = output.getLast();
      assertEquals(-20., last.measuredVerticalRateMps);
      assertTrue(last.trackedDistanceM > 1100 && last.trackedDistanceM < 1120);
    }
  }

  @Test
  void special_code_is_emitted_once_until_it_changes() throws Exception {
    try (var harness = harness()) {
      harness.open();
      for (int i = 0; i < 3; i++) {
        var event = event(i * 10);
        event.squawk = "7700";
        harness.processElement(event, event.eventTime);
      }
      assertEquals(1, harness.getSideOutput(Trajectory.ALERTS).size());
      var next = event(30);
      next.squawk = "7600";
      harness.processElement(next, next.eventTime);
      assertEquals(2, harness.getSideOutput(Trajectory.ALERTS).size());
    }
  }

  @Test
  void event_time_gap_expires_state_but_does_not_use_wall_time() throws Exception {
    try (var harness = harness()) {
      harness.open();
      var event = event(0);
      harness.processElement(event, event.eventTime);
      harness.setProcessingTime(BASE + 99999999);
      assertNull(harness.getSideOutput(Trajectory.ALERTS));
      harness.processWatermark(BASE + 180000);
      var alert = harness.getSideOutput(Trajectory.ALERTS).element().getValue();
      assertEquals("coverage_gap", alert.type);
      var resumed = event(200);
      harness.processElement(resumed, resumed.eventTime);
      assertEquals(0., harness.extractOutputValues().getLast().trackedDistanceM);
    }
  }

  @Test
  void losing_a_low_aircraft_next_to_an_airport_is_not_a_coverage_gap() throws Exception {
    try (var harness = harness()) {
      harness.open();
      var approach = event(0);
      approach.latitude = 41.27;
      approach.longitude = 2.07;
      approach.altitudeM = 120.;
      approach.velocityMps = 70.;
      harness.processElement(approach, approach.eventTime);
      assertTrue(harness.extractOutputValues().getLast().airborne);
      harness.processWatermark(BASE + 180000);
      assertNull(harness.getSideOutput(Trajectory.ALERTS));
    }
  }

  @Test
  void checkpoint_restore_keeps_the_partial_circle_and_distance() throws Exception {
    org.apache.flink.runtime.checkpoint.OperatorSubtaskState checkpoint;
    try (var first = harness()) {
      first.open();
      for (int i = 0; i <= 6; i++) {
        var event = circle(i);
        first.processElement(event, event.eventTime);
      }
      checkpoint = first.snapshot(1, BASE + 60000);
    }
    try (var restored = harness()) {
      restored.initializeState(checkpoint);
      restored.open();
      for (int i = 7; i <= 12; i++) {
        var event = circle(i);
        restored.processElement(event, event.eventTime);
      }
      assertTrue(
          restored.getSideOutput(Trajectory.ALERTS).stream()
              .anyMatch(record -> record.getValue().type.equals("circling")));
      assertTrue(restored.extractOutputValues().getLast().trackedDistanceM > 5000);
    }
  }

  @Test
  void alternating_turns_are_not_a_circle() {
    var points = new ArrayList<FlightEvent>();
    for (int i = 0; i < 13; i++) {
      var event = event(i * 10);
      event.trackDeg = i % 2 == 0 ? 0. : 90.;
      points.add(event);
    }
    assertFalse(Trajectory.circle(points));
  }

  @Test
  void real_takeoff_and_landing_at_sea_level_barcelona_are_detected() throws Exception {
    // Dos movimientos reales de El Prat (3,7 m) tomados del replay de ADSB.lol (ODbL). Con la
    // regla anterior, 300 m sobre el nivel del mar, no salía ninguno de los dos.
    var movements = new ArrayList<String>();
    try (var harness = harness();
        var lines =
            new java.io.BufferedReader(
                new java.io.InputStreamReader(
                    Objects.requireNonNull(
                        getClass().getResourceAsStream("/barcelona-movements.jsonl")),
                    java.nio.charset.StandardCharsets.UTF_8))) {
      harness.open();
      for (String line; (line = lines.readLine()) != null; ) {
        var event = RegistryCodec.JSON.readValue(line, FlightEvent.class);
        harness.processElement(event, event.eventTime);
      }
      for (var output : harness.extractOutputValues())
        if (!output.movement.isEmpty())
          movements.add(
              output.position.callsign + " " + output.movement + " " + output.nearestAirport);
    }
    assertEquals(
        List.of("RYR556Z landing_observed BCN", "IBE04GA takeoff_observed BCN"), movements);
  }

  @Test
  void movements_are_measured_above_each_airport_elevation() {
    var barcelona = Airports.nearest(41.2971, 2.07846);
    var madrid = Airports.nearest(40.4934, -3.5722);
    assertEquals("takeoff_observed", movement(ground(), air(30, 70), barcelona));
    assertEquals("landing_observed", movement(air(-10, 65), ground(), barcelona));
    assertEquals("takeoff_observed", movement(ground(), air(640, 70), madrid));
    assertEquals("landing_observed", movement(air(620, 65), ground(), madrid));
  }

  @Test
  void taxiing_and_spurious_ground_flags_are_not_movements() {
    var barcelona = Airports.nearest(41.2971, 2.07846);
    assertEquals("", movement(ground(), air(5, 12), barcelona));
    assertEquals("", movement(air(3000, 150), ground(), barcelona));
    assertEquals("", movement(ground(), air(1200, 90), Airports.nearest(40.4934, -3.5722)));
    assertEquals("", movement(ground(), air(30, 70), Airports.nearest(41.5, 2.07846)));
  }

  private static String movement(FlightEvent before, FlightEvent event, Airports.Nearby airport) {
    return Trajectory.movement(before, event, airport);
  }

  private static FlightEvent ground() {
    var event = event(0);
    event.onGround = true;
    event.altitudeM = null;
    event.velocityMps = 40.;
    return event;
  }

  private static FlightEvent air(double altitudeM, double velocityMps) {
    var event = event(10);
    event.altitudeM = altitudeM;
    event.velocityMps = velocityMps;
    return event;
  }

  static FlightEvent circle(int index) {
    var event = event(index * 10);
    double angle = Math.toRadians(index * 30.);
    event.latitude = 40 + .009 * Math.cos(angle);
    event.longitude = -3 + .012 * Math.sin(angle);
    event.trackDeg = (index * 30.) % 360;
    return event;
  }
}
