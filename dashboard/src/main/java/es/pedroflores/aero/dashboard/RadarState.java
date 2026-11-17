package es.pedroflores.aero.dashboard;

import es.pedroflores.aero.common.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.springframework.stereotype.Component;

@Component
public class RadarState {
  private final ConcurrentMap<String, EnrichedFlight> latest = new ConcurrentHashMap<>();
  private final Deque<AirAlert> alerts = new ConcurrentLinkedDeque<>();
  private final Set<String> alertIds = ConcurrentHashMap.newKeySet();
  private final AtomicLong clock = new AtomicLong();
  private final AtomicLong ingested = new AtomicLong();
  private final Deque<Long> latencies = new ArrayDeque<>();
  private volatile long lastReceived;
  private volatile boolean connected;

  public void restored(EnrichedFlight event) {
    latest.put(event.position.icao, event);
    clock.accumulateAndGet(event.position.eventTime, Math::max);
  }

  public void position(EnrichedFlight event) {
    latest.compute(
        event.position.icao,
        (key, old) ->
            old == null || old.position.eventTime <= event.position.eventTime ? event : old);
    clock.accumulateAndGet(event.position.eventTime, Math::max);
    lastReceived = System.currentTimeMillis();
    ingested.incrementAndGet();
    synchronized (latencies) {
      latencies.addLast(Math.max(0, lastReceived - event.position.publishedAt));
      while (latencies.size() > 10000) latencies.removeFirst();
    }
    if (latest.size() > 10000)
      latest.values().removeIf(value -> value.position.eventTime < clock.get() - 1800000);
  }

  public void alert(AirAlert alert) {
    if (alertIds.add(alert.id)) alerts.addFirst(alert);
    while (alerts.size() > 1000) {
      var removed = alerts.pollLast();
      if (removed != null) alertIds.remove(removed.id);
    }
  }

  public void connected(boolean value) {
    connected = value;
  }

  public Map<String, Object> snapshot() {
    long observed = clock.get();
    var positions =
        latest.values().stream()
            .filter(event -> event.position.eventTime >= observed - 180000)
            .sorted(Comparator.comparing(event -> event.position.icao))
            .toList();
    var recent =
        alerts.stream()
            .sorted(Comparator.comparingLong((AirAlert alert) -> alert.eventTime).reversed())
            .limit(100)
            .toList();
    double percentile = 0;
    synchronized (latencies) {
      if (!latencies.isEmpty()) {
        var values = latencies.stream().sorted().toList();
        percentile = values.get((int) Math.ceil(values.size() * .95) - 1);
      }
    }
    return Map.of(
        "eventClock",
        observed,
        "planes",
        positions,
        "alerts",
        recent,
        "airborne",
        positions.stream().filter(event -> event.position.airborne()).count(),
        "positionsReceivedThisProcess",
        ingested.get(),
        "latencyP95Ms",
        percentile,
        "lastReceivedAt",
        lastReceived,
        "connected",
        connected,
        "airports",
        Airports.all());
  }
}
