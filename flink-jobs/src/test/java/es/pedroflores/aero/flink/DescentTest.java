package es.pedroflores.aero.flink;

import static org.junit.jupiter.api.Assertions.*;

import es.pedroflores.aero.common.*;
import java.util.*;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.Test;

class DescentTest {
  @Test
  void real_cep_runtime_requires_two_consecutive_observations_within_45_seconds() throws Exception {
    var input = new ArrayList<EnrichedFlight>();
    for (int seconds : new int[] {0, 10, 20, 80, 140}) {
      var event = new EnrichedFlight();
      event.position = TrajectoryTest.event(seconds);
      event.measuredVerticalRateMps = seconds == 20 ? 0. : -20.;
      input.add(event);
    }
    var environment = StreamExecutionEnvironment.createLocalEnvironment(1);
    var events =
        environment
            .fromData(input)
            .assignTimestampsAndWatermarks(
                WatermarkStrategy.<EnrichedFlight>forMonotonousTimestamps()
                    .withTimestampAssigner((event, time) -> event.position.eventTime));
    var alerts = new ArrayList<AirAlert>();
    try (var iterator = Descent.detect(events).executeAndCollect()) {
      iterator.forEachRemaining(alerts::add);
    }
    assertEquals(1, alerts.size());
    assertEquals("sustained_descent", alerts.getFirst().type);
    assertEquals(TrajectoryTest.BASE + 10000, alerts.getFirst().eventTime);
  }
}
