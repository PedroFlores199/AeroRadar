package es.pedroflores.aero.flink;

import es.pedroflores.aero.common.*;
import java.util.*;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

public class MinuteWindows
    extends ProcessWindowFunction<EnrichedFlight, String, String, TimeWindow> {
  @Override
  public void process(
      String zone, Context context, Iterable<EnrichedFlight> events, Collector<String> output)
      throws Exception {
    Set<String> airborne = new HashSet<>();
    Map<String, Integer> landings = new TreeMap<>(), takeoffs = new TreeMap<>();
    long count = 0, lastPublished = 0;
    for (var event : events) {
      count++;
      lastPublished = Math.max(lastPublished, event.position.publishedAt);
      if (event.position.airborne()) airborne.add(event.position.icao);
      if ("landing_observed".equals(event.movement))
        landings.merge(event.nearestAirport, 1, Integer::sum);
      if ("takeoff_observed".equals(event.movement))
        takeoffs.merge(event.nearestAirport, 1, Integer::sum);
    }
    output.collect(
        RegistryCodec.JSON.writeValueAsString(
            Map.of(
                "minute",
                context.window().getStart(),
                "zone",
                zone,
                "airborneAircraft",
                airborne.size(),
                "positionCount",
                count,
                "landingsObserved",
                landings,
                "takeoffsObserved",
                takeoffs,
                "publishedAt",
                lastPublished)));
  }
}
