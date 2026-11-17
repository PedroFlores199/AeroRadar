package es.pedroflores.aero.common;

import java.io.Serializable;

public class FlightEvent implements Serializable {
  public String icao;
  public String callsign;
  public double latitude;
  public double longitude;
  public Double altitudeM;
  public Double velocityMps;
  public Double trackDeg;
  public Double verticalRateMps;
  public Boolean onGround;
  public String squawk;
  public long eventTime;
  public long publishedAt;
  public String source = "unknown";

  public FlightEvent() {}

  public boolean valid() {
    return icao != null
        && icao.matches("[0-9a-f]{6}")
        && Double.isFinite(latitude)
        && Double.isFinite(longitude)
        && latitude >= -90
        && latitude <= 90
        && longitude >= -180
        && longitude <= 180
        && eventTime >= 946684800000L
        && eventTime <= 4102444800000L
        && (callsign == null || callsign.length() <= 16)
        && finite(altitudeM)
        && finite(velocityMps)
        && finite(trackDeg)
        && finite(verticalRateMps);
  }

  private boolean finite(Double value) {
    return value == null || Double.isFinite(value);
  }

  public String eventId() {
    return icao + "@" + eventTime;
  }

  public boolean airborne() {
    return !Boolean.TRUE.equals(onGround)
        && altitudeM != null
        && altitudeM > 300
        && velocityMps != null
        && velocityMps > 30;
  }
}
