package es.pedroflores.aero.dashboard;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectReader;
import es.pedroflores.aero.common.*;
import java.io.IOException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.*;

/**
 * Filas de las tablas tipadas de {@code clickhouse/init.sql}: cómo se escriben desde los objetos
 * del flujo y cómo se reconstruyen al leerlas. Las consultas renombran las columnas a los nombres
 * de los campos Java, así que leer una fila es asignar por nombre.
 */
final class ClickHouseRows {
  /**
   * DateTime64 se escribe como texto UTC. Un entero de 13 cifras en JSONEachRow se interpreta como
   * segundos, no como milisegundos, y la fecha saldría fuera de rango.
   */
  private static final DateTimeFormatter TIME =
      DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS").withZone(ZoneOffset.UTC);

  /** DateTime, sin fracción: ClickHouse no acepta milisegundos en una columna de segundos. */
  private static final DateTimeFormatter SECONDS =
      DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss").withZone(ZoneOffset.UTC);

  private static final ObjectReader POSITION = reader(FlightEvent.class);
  private static final ObjectReader ENRICHED = reader(EnrichedFlight.class);
  private static final ObjectReader ALERT = reader(AirAlert.class);

  /** Columnas de una posición con los nombres de {@link FlightEvent} y {@link EnrichedFlight}. */
  static final String POSITION_COLUMNS =
      "icao, callsign, toUnixTimestamp64Milli(event_time) AS eventTime, latitude, longitude,"
          + " altitude_m AS altitudeM, velocity_mps AS velocityMps, track_deg AS trackDeg,"
          + " vertical_rate_mps AS verticalRateMps, on_ground AS onGround, squawk, source,"
          + " toUnixTimestamp64Milli(published_at) AS publishedAt,"
          + " measured_vertical_rate_mps AS measuredVerticalRateMps, airborne, zone,"
          + " nearest_airport AS nearestAirport, airport_distance_m AS airportDistanceM,"
          + " height_above_airport_m AS heightAboveAirportM, movement,"
          + " segment_distance_m AS segmentDistanceM, tracked_distance_m AS trackedDistanceM";

  /** Columnas de una señal con los nombres de {@link AirAlert}. */
  static final String ALERT_COLUMNS =
      "id, type, icao, callsign, latitude, longitude,"
          + " toUnixTimestamp64Milli(event_time) AS eventTime, message, source,"
          + " toUnixTimestamp64Milli(published_at) AS publishedAt";

  private ClickHouseRows() {}

  private static ObjectReader reader(Class<?> type) {
    return RegistryCodec.JSON
        .readerFor(type)
        .without(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
  }

  static String time(long epochMillis) {
    return TIME.format(Instant.ofEpochMilli(epochMillis));
  }

  static Map<String, Object> position(EnrichedFlight flight, long receivedAt) {
    var event = flight.position;
    var row = new LinkedHashMap<String, Object>();
    row.put("icao", event.icao);
    row.put("callsign", event.callsign);
    row.put("event_time", time(event.eventTime));
    row.put("latitude", event.latitude);
    row.put("longitude", event.longitude);
    row.put("altitude_m", event.altitudeM);
    row.put("velocity_mps", event.velocityMps);
    row.put("track_deg", event.trackDeg);
    row.put("vertical_rate_mps", event.verticalRateMps);
    row.put("measured_vertical_rate_mps", flight.measuredVerticalRateMps);
    row.put("on_ground", event.onGround);
    row.put("squawk", event.squawk);
    row.put("airborne", flight.airborne);
    row.put("zone", flight.zone);
    row.put("nearest_airport", flight.nearestAirport);
    row.put("airport_distance_m", flight.airportDistanceM);
    row.put("height_above_airport_m", flight.heightAboveAirportM);
    row.put("movement", Objects.requireNonNullElse(flight.movement, ""));
    row.put("segment_distance_m", flight.segmentDistanceM);
    row.put("tracked_distance_m", flight.trackedDistanceM);
    row.put("source", event.source);
    row.put("published_at", time(event.publishedAt));
    row.put("received_at", time(receivedAt));
    return row;
  }

  static Map<String, Object> alert(AirAlert alert, long receivedAt) {
    var row = new LinkedHashMap<String, Object>();
    row.put("id", alert.id);
    row.put("type", alert.type);
    row.put("icao", alert.icao);
    row.put("callsign", alert.callsign);
    row.put("latitude", alert.latitude);
    row.put("longitude", alert.longitude);
    row.put("event_time", time(alert.eventTime));
    row.put("message", alert.message);
    row.put("source", alert.source);
    row.put("published_at", time(alert.publishedAt));
    row.put("received_at", time(receivedAt));
    return row;
  }

  /** Ventana de un minuto tal como la publica {@code MinuteWindows} en flight-windows. */
  static Map<String, Object> window(JsonNode window, long receivedAt) {
    var row = new LinkedHashMap<String, Object>();
    row.put("minute", SECONDS.format(Instant.ofEpochMilli(window.get("minute").asLong())));
    row.put("zone", window.get("zone").asText());
    row.put("airborne_aircraft", window.get("airborneAircraft").asInt());
    row.put("position_count", window.get("positionCount").asLong());
    row.put("landings_observed", window.get("landingsObserved"));
    row.put("takeoffs_observed", window.get("takeoffsObserved"));
    row.put("published_at", time(window.get("publishedAt").asLong()));
    row.put("received_at", time(receivedAt));
    return row;
  }

  /** Posición leída con {@link #POSITION_COLUMNS}. */
  static EnrichedFlight flight(JsonNode row) throws IOException {
    EnrichedFlight flight = ENRICHED.readValue(row);
    flight.position = POSITION.readValue(row);
    return flight;
  }

  /** Señal leída con {@link #ALERT_COLUMNS}. */
  static AirAlert alert(JsonNode row) throws IOException {
    return ALERT.readValue(row);
  }
}
