package es.pedroflores.aero.dashboard;

import com.fasterxml.jackson.databind.JsonNode;
import es.pedroflores.aero.common.RegistryCodec;
import java.io.IOException;
import java.net.*;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

/** Cliente HTTP mínimo de ClickHouse: inserta en JSONEachRow y consulta con parámetros. */
@Component
public class ClickHouseStore {
  private static final Set<String> TABLES = Set.of("positions", "alerts", "windows");
  private final HttpClient client =
      HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
  private final String base, user, password;

  @Autowired
  public ClickHouseStore(Environment environment) {
    this(
        environment.getProperty("app.clickhouse-url", "http://localhost:58123"),
        environment.getProperty("app.clickhouse-user", "radar"),
        environment.getProperty("app.clickhouse-password", "local-radar-demo"));
  }

  ClickHouseStore(String base, String user, String password) {
    this.base = base;
    this.user = user;
    this.password = password;
  }

  private String request(String query, Map<String, String> settings, String body)
      throws IOException, InterruptedException {
    var url = new StringBuilder(base).append("/?query=").append(encode(query));
    settings.forEach((key, value) -> url.append('&').append(key).append('=').append(encode(value)));
    var builder =
        HttpRequest.newBuilder(URI.create(url.toString()))
            .timeout(Duration.ofSeconds(10))
            .header("X-ClickHouse-User", user)
            .header("X-ClickHouse-Key", password);
    builder.POST(HttpRequest.BodyPublishers.ofString(body));
    var response = client.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    if (response.statusCode() != 200)
      throw new IOException("ClickHouse HTTP " + response.statusCode() + ": " + reason(response));
    return response.body();
  }

  /** Primera línea del error de ClickHouse («Code: 27. DB::Exception: …»), sin los datos. */
  private static String reason(HttpResponse<String> response) {
    String body = Objects.requireNonNullElse(response.body(), "").strip();
    String line = body.lines().findFirst().orElse("");
    return line.length() > 300 ? line.substring(0, 300) + "…" : line;
  }

  private static String encode(String value) {
    return URLEncoder.encode(value, StandardCharsets.UTF_8);
  }

  /** Una fila por línea; un campo que no exista en la tabla hace fallar la inserción entera. */
  public void insert(String table, List<Map<String, Object>> rows)
      throws IOException, InterruptedException {
    if (rows.isEmpty()) return;
    if (!TABLES.contains(table)) throw new IllegalArgumentException("Tabla no autorizada");
    var body = new StringBuilder();
    for (var row : rows) body.append(RegistryCodec.JSON.writeValueAsString(row)).append('\n');
    request(
        "INSERT INTO aero." + table + " FORMAT JSONEachRow",
        Map.of("input_format_skip_unknown_fields", "0"),
        body.toString());
  }

  public List<JsonNode> select(String sql) throws IOException, InterruptedException {
    return select(sql, Map.of());
  }

  /**
   * Los valores van como parámetros de ClickHouse ({@code {icao:FixedString(6)}} en el SQL y {@code
   * param_icao} en la URL), nunca concatenados en la consulta.
   */
  public List<JsonNode> select(String sql, Map<String, Object> parameters)
      throws IOException, InterruptedException {
    var settings = new LinkedHashMap<String, String>();
    settings.put("output_format_json_quote_64bit_integers", "0");
    parameters.forEach((name, value) -> settings.put("param_" + name, String.valueOf(value)));
    var result = new ArrayList<JsonNode>();
    String data = request(sql + " FORMAT JSONEachRow", settings, "");
    for (String line : data.split("\n"))
      if (!line.isBlank()) result.add(RegistryCodec.JSON.readTree(line));
    return result;
  }
}
