package es.pedroflores.aero.flink;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.*;
import java.util.regex.Pattern;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.graph.StreamNode;
import org.junit.jupiter.api.Test;

class AirspaceJobTest {
  @Test
  void every_operator_has_a_fixed_uid_so_a_checkpoint_survives_changes_to_the_job() {
    var environment = StreamExecutionEnvironment.getExecutionEnvironment();
    AirspaceJob.pipeline(environment);
    var nodes = environment.getStreamGraph().getStreamNodes();
    var withoutUid =
        nodes.stream()
            .filter(node -> node.getTransformationUID() == null)
            .map(StreamNode::getOperatorName)
            .toList();
    assertEquals(java.util.List.of(), withoutUid);
    assertTrue(
        nodes.stream()
            .anyMatch(
                node ->
                    "descent-cep".equals(node.getTransformationUID())
                        && node.getOperatorName().equals("Descent CEP")));
  }

  @Test
  void transactions_last_as_long_as_the_broker_allows() throws Exception {
    // El broker rechaza un productor transaccional que pida más que su máximo: no arrancaría.
    var compose = Files.readString(Path.of("..", "compose.yaml"));
    var matcher = Pattern.compile("KAFKA_TRANSACTION_MAX_TIMEOUT_MS: (\\d+)").matcher(compose);
    assertTrue(matcher.find());
    assertEquals(Long.parseLong(matcher.group(1)), AirspaceJob.TRANSACTION_TIMEOUT_MS);
    assertTrue(AirspaceJob.TRANSACTION_TIMEOUT_MS > 60_000);
  }
}
