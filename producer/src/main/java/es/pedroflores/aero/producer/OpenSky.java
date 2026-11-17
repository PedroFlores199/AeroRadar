package es.pedroflores.aero.producer;

import com.fasterxml.jackson.databind.JsonNode;
import es.pedroflores.aero.common.*;
import java.io.IOException;
import java.net.*;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;

public final class OpenSky {
  private final HttpClient client =
      HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
  private String token;
  private long expires;
  private final String clientId, clientSecret;

  public OpenSky(String clientId, String clientSecret) {
    this.clientId = clientId;
    this.clientSecret = clientSecret;
  }

  public List<FlightEvent> fetch() throws IOException, InterruptedException {
    var request =
        HttpRequest.newBuilder(
                URI.create(
                    "https://opensky-network.org/api/states/all?lamin=35&lamax=44&lomin=-10&lomax=5"))
            .timeout(Duration.ofSeconds(25));
    if (!clientId.isBlank()) request.header("Authorization", "Bearer " + token());
    var response = client.send(request.build(), HttpResponse.BodyHandlers.ofString());
    if (response.statusCode() == 429)
      throw new RateLimited(
          response
              .headers()
              .firstValue("X-Rate-Limit-Retry-After-Seconds")
              .map(
                  value -> {
                    try {
                      return Long.parseLong(value);
                    } catch (NumberFormatException e) {
                      return 60L;
                    }
                  })
              .orElse(60L));
    if (response.statusCode() != 200)
      throw new IOException("OpenSky HTTP " + response.statusCode());
    return parse(RegistryCodec.JSON.readTree(response.body()));
  }

  private String token() throws IOException, InterruptedException {
    if (token != null && System.currentTimeMillis() < expires) return token;
    String form =
        "grant_type=client_credentials&client_id="
            + URLEncoder.encode(clientId, StandardCharsets.UTF_8)
            + "&client_secret="
            + URLEncoder.encode(clientSecret, StandardCharsets.UTF_8);
    var request =
        HttpRequest.newBuilder(
                URI.create(
                    "https://auth.opensky-network.org/auth/realms/opensky-network/protocol/openid-connect/token"))
            .timeout(Duration.ofSeconds(20))
            .header("Content-Type", "application/x-www-form-urlencoded")
            .POST(HttpRequest.BodyPublishers.ofString(form))
            .build();
    var response = client.send(request, HttpResponse.BodyHandlers.ofString());
    if (response.statusCode() != 200)
      throw new IOException("No se ha podido autenticar OpenSky: HTTP " + response.statusCode());
    var payload = RegistryCodec.JSON.readTree(response.body());
    token = payload.path("access_token").asText();
    expires =
        System.currentTimeMillis()
            + Math.max(1, payload.path("expires_in").asLong(300) - 30) * 1000;
    return token;
  }

  public static List<FlightEvent> parse(JsonNode payload) {
    var events = new ArrayList<FlightEvent>();
    for (JsonNode row : payload.path("states")) {
      if (row.size() < 15 || row.get(3).isNull() || row.get(5).isNull() || row.get(6).isNull())
        continue;
      var event = new FlightEvent();
      event.icao = row.get(0).asText().toLowerCase(Locale.ROOT);
      event.callsign = row.get(1).isNull() ? null : row.get(1).asText().trim();
      event.longitude = row.get(5).asDouble();
      event.latitude = row.get(6).asDouble();
      event.altitudeM = number(row.get(7));
      event.onGround = row.get(8).isNull() ? null : row.get(8).asBoolean();
      event.velocityMps = number(row.get(9));
      event.trackDeg = number(row.get(10));
      event.verticalRateMps = number(row.get(11));
      event.squawk = row.get(14).isNull() ? null : row.get(14).asText();
      event.eventTime = row.get(3).asLong() * 1000;
      event.publishedAt = System.currentTimeMillis();
      event.source = "OpenSky API / restricted redistribution";
      if (event.valid()
          && event.latitude >= 35
          && event.latitude <= 44
          && event.longitude >= -10
          && event.longitude <= 5) events.add(event);
    }
    return events;
  }

  private static Double number(JsonNode node) {
    return node == null || node.isNull() ? null : node.asDouble();
  }

  public static final class RateLimited extends IOException {
    public final long seconds;

    RateLimited(long seconds) {
      super("Cuota temporal de OpenSky alcanzada");
      this.seconds = Math.min(3600, Math.max(15, seconds));
    }
  }
}
