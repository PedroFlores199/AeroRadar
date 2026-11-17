package es.pedroflores.aero.dashboard;

import static org.junit.jupiter.api.Assertions.*;

import es.pedroflores.aero.common.*;
import java.util.List;
import org.junit.jupiter.api.Test;

class RadarStateTest {
  private EnrichedFlight flight(String icao, long time) {
    var event = new EnrichedFlight();
    event.position = new FlightEvent();
    event.position.icao = icao;
    event.position.eventTime = time;
    event.position.publishedAt = System.currentTimeMillis();
    event.position.altitudeM = 1000.;
    event.position.velocityMps = 200.;
    return event;
  }

  @Test
  void oldOrDuplicateObservationsCannotMoveAircraftBackwards() {
    var state = new RadarState();
    state.position(flight("abcdef", 1000000));
    state.position(flight("abcdef", 999999));
    var snapshot = state.snapshot();
    assertEquals(1000000L, snapshot.get("eventClock"));
    var events = (List<EnrichedFlight>) snapshot.get("planes");
    assertEquals(1, events.size());
    assertEquals(1000000L, events.getFirst().position.eventTime);
  }

  @Test
  void excludesInactiveAircraftUsingEventClockRatherThanWallClock() {
    var state = new RadarState();
    state.position(flight("aaaaaa", 1000000));
    state.position(flight("bbbbbb", 1180001));
    assertEquals(1L, state.snapshot().get("airborne"));
  }

  @Test
  void duplicateAlertIdsProduceOneVisibleSignal() {
    var state = new RadarState();
    var alert = new AirAlert();
    alert.id = "stable-event-key";
    state.alert(alert);
    state.alert(alert);
    assertEquals(1, ((List<?>) state.snapshot().get("alerts")).size());
  }
}
