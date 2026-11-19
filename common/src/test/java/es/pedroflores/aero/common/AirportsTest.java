package es.pedroflores.aero.common;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Objects;
import org.junit.jupiter.api.Test;

class AirportsTest {
  @Test
  void everyCatalogAirportHasItsOwnElevation() throws Exception {
    try (var input = Airports.class.getResourceAsStream("/airports.json")) {
      var airports = RegistryCodec.JSON.readTree(Objects.requireNonNull(input));
      assertEquals(Airports.all().size(), airports.size());
      for (var airport : airports)
        assertTrue(airport.path("elevationM").isNumber(), airport.path("code").asText());
    }
    assertEquals(3.7, elevation("BCN"), 0.1);
    assertEquals(609.0, elevation("MAD"), 0.1);
    assertEquals(16.2, elevation("AGP"), 0.1);
  }

  @Test
  void heightIsMeasuredAboveTheNearestAirportNotAboveTheSea() {
    var barcelona = Airports.nearest(41.2971, 2.07846);
    assertEquals("BCN", barcelona.code());
    assertEquals(0, barcelona.distanceM(), 1);
    assertEquals(26.3, barcelona.heightAboveM(30.), 0.1);
    var madrid = Airports.nearest(40.4934, -3.5722);
    assertEquals("MAD", madrid.code());
    assertEquals(21., madrid.heightAboveM(630.), 0.1);
    assertNull(madrid.heightAboveM(null));
  }

  private static double elevation(String code) {
    return Airports.all().stream()
        .filter(airport -> airport.code().equals(code))
        .findFirst()
        .orElseThrow()
        .elevationM();
  }
}
