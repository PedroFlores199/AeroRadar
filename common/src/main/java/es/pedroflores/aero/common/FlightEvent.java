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

  /**
   * En vuelo: no se declara en tierra, tiene altitud y va a más de 30 m/s (unos 58 nudos), por encima
   * de la velocidad de rodaje. No se compara la altitud con un umbral fijo porque es barométrica,
   * sobre el nivel del mar: con 300 m, un avión en la aproximación final a Barcelona no contaba como
   * en vuelo y el mismo avión a la misma altura sobre la pista de Madrid sí.
   */
  public boolean airborne() {
    return !Boolean.TRUE.equals(onGround)
        && altitudeM != null
        && velocityMps != null
        && velocityMps > 30;
  }
}
