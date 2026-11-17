package es.pedroflores.aero.common;

import java.util.*;

public final class Airports {
  private static final List<Airport> VALUES = load();

  private Airports() {}

  public record Airport(String code, String name, double latitude, double longitude) {}

  public record Nearby(String code, double distanceM) {}

  private static List<Airport> load() {
    try (var input = Airports.class.getResourceAsStream("/airports.json")) {
      return List.of(RegistryCodec.JSON.readValue(Objects.requireNonNull(input), Airport[].class));
    } catch (java.io.IOException exception) {
      throw new java.io.UncheckedIOException(exception);
    }
  }

  public static List<Airport> all() {
    return VALUES;
  }

  public static Nearby nearest(double latitude, double longitude) {
    Airport best = null;
    double distance = Double.POSITIVE_INFINITY;
    for (Airport airport : VALUES) {
      double current =
          FlightMath.distanceMeters(latitude, longitude, airport.latitude(), airport.longitude());
      if (current < distance) {
        distance = current;
        best = airport;
      }
    }
    return new Nearby(Objects.requireNonNull(best).code(), distance);
  }
}
