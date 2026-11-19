package es.pedroflores.aero.common;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

class FlightEventTest {
  private static FlightEvent observed(Boolean onGround, Double altitudeM, Double velocityMps) {
    var event = new FlightEvent();
    event.icao = "abcdef";
    event.onGround = onGround;
    event.altitudeM = altitudeM;
    event.velocityMps = velocityMps;
    return event;
  }

  @Test
  void lowFlightsNearTheCoastAreAirborneWhateverTheirAltitudeAboveTheSea() {
    assertTrue(observed(false, 60., 70.).airborne());
    assertTrue(observed(false, -20., 70.).airborne());
    assertTrue(observed(null, 11000., 230.).airborne());
  }

  @Test
  void groundTaxiingAndMissingDataAreNotAirborne() {
    assertFalse(observed(true, null, 40.).airborne());
    assertFalse(observed(false, 650., 12.).airborne());
    assertFalse(observed(false, null, 200.).airborne());
    assertFalse(observed(false, 3000., null).airborne());
  }
}
