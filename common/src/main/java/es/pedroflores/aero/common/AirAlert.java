package es.pedroflores.aero.common;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;

public class AirAlert implements Serializable {
  public String id;
  public String type;
  public String icao;
  public String callsign;
  public double latitude;
  public double longitude;
  public long eventTime;
  public String message;
  public String source;
  public long publishedAt;

  public AirAlert() {}

  public static AirAlert from(FlightEvent event, String type, String message, long timestamp) {
    var result = new AirAlert();
    result.type = type;
    result.icao = event.icao;
    result.callsign = event.callsign;
    result.latitude = event.latitude;
    result.longitude = event.longitude;
    result.eventTime = timestamp;
    result.message = message;
    result.source = event.source;
    result.publishedAt = event.publishedAt;
    try {
      result.id =
          HexFormat.of()
              .formatHex(
                  MessageDigest.getInstance("SHA-256")
                      .digest(
                          (event.icao + "|" + type + "|" + timestamp)
                              .getBytes(StandardCharsets.UTF_8)))
              .substring(0, 24);
    } catch (Exception exception) {
      throw new IllegalStateException(exception);
    }
    return result;
  }
}
