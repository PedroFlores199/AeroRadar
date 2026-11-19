package es.pedroflores.aero.dashboard;

import static org.junit.jupiter.api.Assertions.*;

import es.pedroflores.aero.common.*;
import java.lang.reflect.Modifier;
import java.nio.file.*;
import java.util.*;
import java.util.regex.Pattern;
import java.util.stream.*;
import org.junit.jupiter.api.Test;

class ClickHouseRowsTest {
  static final long BASE = 1794268800000L;

  static EnrichedFlight flight() {
    var event = new FlightEvent();
    event.icao = "3445d4";
    event.callsign = "IBE04GA";
    event.latitude = 41.287831;
    event.longitude = 2.090461;
    event.altitudeM = 15.24;
    event.velocityMps = 67.7008;
    event.trackDeg = 245.8;
    event.verticalRateMps = 0.6502;
    event.onGround = false;
    event.eventTime = BASE + 123;
    event.publishedAt = BASE + 5000;
    event.source = "test";
    var flight = new EnrichedFlight();
    flight.position = event;
    flight.zone = "Norte";
    flight.nearestAirport = "BCN";
    flight.airportDistanceM = 1100;
    flight.heightAboveAirportM = 11.5;
    flight.movement = "takeoff_observed";
    flight.airborne = true;
    flight.measuredVerticalRateMps = 0.6502;
    flight.segmentDistanceM = 680;
    flight.trackedDistanceM = 680;
    return flight;
  }

  /** Columnas de cada tabla tal como las declara clickhouse/init.sql. */
  static Map<String, Set<String>> schema() throws Exception {
    var sql = Files.readString(Path.of("..", "clickhouse", "init.sql")).replaceAll("--[^\n]*", "");
    var tables = new HashMap<String, Set<String>>();
    var table = Pattern.compile("CREATE TABLE IF NOT EXISTS aero\\.(\\w+) \\((.*?)\\) ENGINE");
    var column = Pattern.compile("^\\s*(\\w+) ", Pattern.MULTILINE);
    for (var match = table.matcher(sql.replace('\n', '\u0001')); match.find(); ) {
      var columns = new TreeSet<String>();
      for (var name = column.matcher(match.group(2).replace('\u0001', '\n')); name.find(); )
        columns.add(name.group(1));
      tables.put(match.group(1), columns);
    }
    return tables;
  }

  @Test
  void written_rows_have_exactly_the_columns_of_each_table() throws Exception {
    var schema = schema();
    assertEquals(Set.of("positions", "alerts", "windows"), schema.keySet());
    var alert = AirAlert.from(flight().position, "circling", "mensaje", BASE);
    var window =
        RegistryCodec.JSON.readTree(
            "{\"minute\":1794268800000,\"zone\":\"Norte\",\"airborneAircraft\":3,"
                + "\"positionCount\":40,\"landingsObserved\":{\"BCN\":2},"
                + "\"takeoffsObserved\":{},\"publishedAt\":1794268801000}");
    assertEquals(
        schema.get("positions"), new TreeSet<>(ClickHouseRows.position(flight(), BASE).keySet()));
    assertEquals(schema.get("alerts"), new TreeSet<>(ClickHouseRows.alert(alert, BASE).keySet()));
    assertEquals(
        schema.get("windows"), new TreeSet<>(ClickHouseRows.window(window, BASE).keySet()));
  }

  @Test
  void times_are_written_as_utc_text_because_json_integers_would_be_read_as_seconds()
      throws Exception {
    var row = ClickHouseRows.position(flight(), BASE + 60000);
    assertEquals("2026-11-10 00:00:00.123", row.get("event_time"));
    assertEquals("2026-11-10 00:01:00.000", row.get("received_at"));
    var window =
        RegistryCodec.JSON.readTree(
            "{\"minute\":1794268860000,\"zone\":\"Norte\",\"airborneAircraft\":0,"
                + "\"positionCount\":0,\"landingsObserved\":{},\"takeoffsObserved\":{},"
                + "\"publishedAt\":0}");
    assertEquals("2026-11-10 00:01:00", ClickHouseRows.window(window, BASE).get("minute"));
  }

  @Test
  void restore_selects_every_field_of_a_position() {
    var selected =
        Pattern.compile("(?:AS (\\w+)|(?:^|, )(\\w+)(?=,|$))")
            .matcher(ClickHouseRows.POSITION_COLUMNS)
            .results()
            .map(match -> match.group(1) != null ? match.group(1) : match.group(2))
            .collect(Collectors.toCollection(TreeSet::new));
    var fields =
        Stream.of(FlightEvent.class, EnrichedFlight.class)
            .flatMap(type -> Arrays.stream(type.getFields()))
            .filter(field -> !Modifier.isStatic(field.getModifiers()))
            .map(java.lang.reflect.Field::getName)
            .filter(name -> !name.equals("position"))
            .collect(Collectors.toCollection(TreeSet::new));
    assertEquals(fields, selected);
  }

  @Test
  void a_row_read_back_from_clickhouse_rebuilds_the_flight() throws Exception {
    var row =
        RegistryCodec.JSON.readTree(
            """
            {"icao":"3445d4","callsign":null,"eventTime":1794268800123,"latitude":41.287831,
             "longitude":2.090461,"altitudeM":15.24,"velocityMps":67.7008,"trackDeg":245.8,
             "verticalRateMps":null,"onGround":false,"squawk":null,"source":"test",
             "publishedAt":1794268805000,"measuredVerticalRateMps":0.6502,"airborne":true,
             "zone":"Norte","nearestAirport":"BCN","airportDistanceM":1100,
             "heightAboveAirportM":11.5,"movement":"takeoff_observed","segmentDistanceM":680,
             "trackedDistanceM":680}
            """);
    var flight = ClickHouseRows.flight(row);
    assertEquals("3445d4", flight.position.icao);
    assertNull(flight.position.callsign);
    assertEquals(BASE + 123, flight.position.eventTime);
    assertEquals(15.24, flight.position.altitudeM);
    assertEquals(false, flight.position.onGround);
    assertTrue(flight.airborne);
    assertEquals("BCN", flight.nearestAirport);
    assertEquals(11.5, flight.heightAboveAirportM);
    assertEquals("takeoff_observed", flight.movement);
  }
}
