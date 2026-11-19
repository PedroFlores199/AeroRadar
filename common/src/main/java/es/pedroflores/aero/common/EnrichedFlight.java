package es.pedroflores.aero.common;

import java.io.Serializable;

public class EnrichedFlight implements Serializable {
  public FlightEvent position;
  public double segmentDistanceM;
  public double trackedDistanceM;
  public Double measuredVerticalRateMps;
  public String zone;
  public String nearestAirport;
  public double airportDistanceM;

  /** Altitud barométrica menos la elevación del aeropuerto próximo; null si falta la altitud. */
  public Double heightAboveAirportM;

  public String movement;

  /** {@link FlightEvent#airborne()} calculado en Flink, para que el navegador no repita la regla. */
  public boolean airborne;

  public EnrichedFlight() {}
}
