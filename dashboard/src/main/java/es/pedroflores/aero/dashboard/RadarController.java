package es.pedroflores.aero.dashboard;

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

  public RadarController(
      RadarState state,
      ClickHouseStore store,
      org.springframework.core.env.Environment environment) {
    this.state = state;
    this.store = store;
    this.environment = environment;
  }

  @GetMapping("/config")
  public Map<String, String> config() {
    return Map.of(
        "mode",
        environment.getProperty("app.mode", "replay"),
        "replaySpeed",
        environment.getProperty("app.replay-speed", "10"),
        "sourceDay",
        "2026-11-10",
        "replayEnd",
        "2026-11-10T23:59:59.580Z",
        "tileUrl",
        environment.getProperty("app.tile-url", "https://tile.openstreetmap.org/{z}/{x}/{y}.png"));
  }

  @GetMapping("/snapshot")
  public Map<String, Object> snapshot() {
    return state.snapshot();
  }

  @GetMapping("/track/{icao}")
  public Object track(@PathVariable String icao) throws Exception {
    if (!icao.matches("[0-9a-f]{6}")) throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
    long time = ((Number) state.snapshot().get("eventClock")).longValue();
    return store
        .select(
            "SELECT payload FROM aero.positions FINAL WHERE icao='"
                + icao
                + "' AND eventTime>="
                + (time - 300000)
                + " ORDER BY eventTime LIMIT 200")
        .stream()
        .map(
            row -> {
              try {
                return es.pedroflores.aero.common.RegistryCodec.JSON.readTree(
                    row.get("payload").asText());
              } catch (java.io.IOException exception) {
                throw new java.io.UncheckedIOException(exception);
              }
            })
        .toList();
  }

  @GetMapping("/metrics")
  public Map<String, Object> metrics() throws Exception {
    var totals =
        store.select(
            "SELECT count() AS positions,uniqExact(icao) AS aircraft,min(eventTime) AS"
                + " firstEvent,max(eventTime) AS lastEvent FROM aero.positions FINAL");
    var hours =
        store.select(
            "SELECT intDiv(eventTime,3600000)*3600000 AS hour,uniqExact(icao) AS aircraft,count()"
                + " AS positions FROM aero.positions FINAL GROUP BY hour ORDER BY hour LIMIT 48");
    var alerts =
        store.select(
            "SELECT type,count() AS count FROM aero.alerts FINAL GROUP BY type ORDER BY count DESC"
                + " LIMIT 10");
    var windows =
        store.select("SELECT payload FROM aero.windows FINAL ORDER BY minute DESC LIMIT 6000");
    return Map.of("totals", totals, "hours", hours, "alerts", alerts, "windows", windows);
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
