package es.pedroflores.aero.dashboard;

import com.fasterxml.jackson.databind.JsonNode;
import es.pedroflores.aero.common.RegistryCodec;
import java.io.IOException;
import java.net.*;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

@Component
public class ClickHouseStore {
  private final HttpClient client =
      HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
  private final String base, user, password;

  public ClickHouseStore(Environment environment) {
    base = environment.getProperty("app.clickhouse-url", "http://localhost:58123");
    user = environment.getProperty("app.clickhouse-user", "radar");
    password = environment.getProperty("app.clickhouse-password", "local-radar-demo");
  }

  private String request(String query, String body) throws IOException, InterruptedException {
    var builder =
        HttpRequest.newBuilder(
                URI.create(base + "/?query=" + URLEncoder.encode(query, StandardCharsets.UTF_8)))
            .timeout(Duration.ofSeconds(10))
            .header("X-ClickHouse-User", user)
            .header("X-ClickHouse-Key", password);
    builder.POST(HttpRequest.BodyPublishers.ofString(body));
    var response = client.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    if (response.statusCode() != 200)
      throw new IOException("ClickHouse HTTP " + response.statusCode());
    return response.body();
  }

  public void insert(String table, List<Map<String, Object>> rows)
      throws IOException, InterruptedException {
    if (rows.isEmpty()) return;
    if (!Set.of("positions", "alerts", "windows").contains(table))
      throw new IllegalArgumentException("Tabla no autorizada");
    var body = new StringBuilder();
    for (var row : rows) body.append(RegistryCodec.JSON.writeValueAsString(row)).append('\n');
    request("INSERT INTO aero." + table + " FORMAT JSONEachRow", body.toString());
  }

  public List<JsonNode> select(String sql) throws IOException, InterruptedException {
    var result = new ArrayList<JsonNode>();
    String data = request(sql + " FORMAT JSONEachRow", "");
    for (String line : data.split("\n"))
      if (!line.isBlank()) result.add(RegistryCodec.JSON.readTree(line));
    return result;
  }
}
