package es.pedroflores.aero.flink;

import static org.junit.jupiter.api.Assertions.*;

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
}
