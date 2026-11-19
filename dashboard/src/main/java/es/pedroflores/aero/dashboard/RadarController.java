package es.pedroflores.aero.dashboard;

import es.pedroflores.aero.common.RegistryCodec;
import java.io.IOException;
import java.nio.file.Path;
import java.time.OffsetDateTime;
import java.util.*;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api")
public class RadarController {
  private final RadarState state;
  private final ClickHouseStore store;
  private final org.springframework.core.env.Environment environment;
  private final Map<String, String> replay;

  public RadarController(
      RadarState state,
      ClickHouseStore store,
      org.springframework.core.env.Environment environment) {
    this.state = state;
    this.store = store;
    this.environment = environment;
    this.replay =
        replay(
            Path.of(
                environment.getProperty(
                    "app.replay-manifest", "data/replay/2026-11-10.jsonl.manifest.json")));
  }

  /**
   * Día y última observación del replay, leídos de su manifiesto para que no dependan del código.
   * Sin manifiesto (modo en vivo o fuera de Docker) no se envían y el navegador no da la
   * reproducción por terminada.
   */
  static Map<String, String> replay(Path manifest) {
    try {
      var values = RegistryCodec.JSON.readTree(manifest.toFile());
      return Map.of(
          "sourceDay",
          values.path("source_day").asText(),
          "replayEnd",
          OffsetDateTime.parse(values.path("last_event").asText()).toInstant().toString());
    } catch (IOException | RuntimeException exception) {
      return Map.of();
    }
  }

  @GetMapping("/config")
  public Map<String, String> config() {
    var config = new LinkedHashMap<String, String>();
    config.put("mode", environment.getProperty("app.mode", "replay"));
    config.put("replaySpeed", environment.getProperty("app.replay-speed", "10"));
    config.putAll(replay);
    config.put(
        "tileUrl",
        environment.getProperty("app.tile-url", "https://tile.openstreetmap.org/{z}/{x}/{y}.png"));
    return config;
  }

  @GetMapping("/snapshot")
  public Map<String, Object> snapshot() {
    return state.snapshot();
  }

  /** Traza de los últimos cinco minutos del reloj de la fuente. */
  static final String TRACK =
      "SELECT toUnixTimestamp64Milli(event_time) AS eventTime, latitude, longitude,"
          + " altitude_m AS altitudeM FROM aero.positions FINAL"
          + " WHERE icao = {icao:FixedString(6)}"
          + " AND event_time >= fromUnixTimestamp64Milli({since:Int64}, 'UTC')"
          + " ORDER BY event_time LIMIT 200";

  /**
   * El recuento de posiciones necesita FINAL; mínimo, máximo y distintos no cambian con duplicados.
   */
  static final String TOTALS =
      "SELECT count() AS positions, uniqExact(icao) AS aircraft,"
          + " toUnixTimestamp64Milli(min(event_time)) AS firstEvent,"
          + " toUnixTimestamp64Milli(max(event_time)) AS lastEvent FROM aero.positions FINAL";

  /** Aeronaves distintas por hora: un duplicado no cambia un recuento de distintos, sin FINAL. */
  static final String HOURS =
      "SELECT toUnixTimestamp(toStartOfHour(event_time)) * 1000 AS hour,"
          + " uniqExact(icao) AS aircraft FROM aero.positions GROUP BY hour ORDER BY hour LIMIT 48";

  static final String ALERTS =
      "SELECT type, count() AS count FROM aero.alerts FINAL GROUP BY type ORDER BY count DESC"
          + " LIMIT 10";

  /** Llegadas y salidas por aeropuerto: suma de los mapas de todas las ventanas cerradas. */
  static final String AIRPORTS =
      "SELECT airport, sum(landings_observed[airport]) AS landings,"
          + " sum(takeoffs_observed[airport]) AS takeoffs FROM aero.windows FINAL"
          + " ARRAY JOIN arrayDistinct(arrayConcat(mapKeys(landings_observed),"
          + " mapKeys(takeoffs_observed))) AS airport"
          + " GROUP BY airport ORDER BY landings + takeoffs DESC, airport";

  @GetMapping("/track/{icao}")
  public Object track(@PathVariable String icao) throws Exception {
    if (!icao.matches("[0-9a-f]{6}")) throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
    long time = ((Number) state.snapshot().get("eventClock")).longValue();
    return store.select(TRACK, Map.of("icao", icao, "since", time - 300000));
  }

  @GetMapping("/metrics")
  public Map<String, Object> metrics() throws Exception {
    return Map.of(
        "totals",
        store.select(TOTALS),
        "hours",
        store.select(HOURS),
        "alerts",
        store.select(ALERTS),
        "airports",
        store.select(AIRPORTS));
  }

  @ExceptionHandler(Exception.class)
  ResponseEntity<Map<String, String>> unavailable(Exception exception) {
    if (exception instanceof ResponseStatusException status) throw status;
    return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
        .body(
            Map.of(
                "detail", "No se ha podido consultar el almacén. Comprueba el estado del flujo."));
  }
}
