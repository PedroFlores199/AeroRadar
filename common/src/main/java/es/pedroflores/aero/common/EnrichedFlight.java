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
  public String movement;

  public EnrichedFlight() {}
}
