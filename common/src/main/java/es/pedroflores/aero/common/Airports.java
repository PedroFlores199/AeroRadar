package es.pedroflores.aero.common;

import java.util.*;

/** Catálogo de aeropuertos de OurAirports generado con {@code scripts/build_airports.py}. */
public final class Airports {
  private static final List<Airport> VALUES = load();

  private Airports() {}

  /** Aeropuerto del catálogo; {@code elevationM} es su elevación sobre el nivel del mar. */
  public record Airport(
      String code, String name, double latitude, double longitude, double elevationM) {}

  /** Aeropuerto del catálogo más próximo a un punto y su distancia en metros. */
  public record Nearby(Airport airport, double distanceM) {
    public String code() {
      return airport.code();
    }

    /**
     * Altura sobre la elevación del aeropuerto. La altitud ADS-B es barométrica, referida al nivel
     * del mar, así que sin restar la elevación un avión en la pista de Madrid parece ir a 600 m.
     */
    public Double heightAboveM(Double altitudeM) {
      return altitudeM == null ? null : altitudeM - airport.elevationM();
    }
  }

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
    return new Nearby(Objects.requireNonNull(best), distance);
  }
}
