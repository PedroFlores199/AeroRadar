package es.pedroflores.aero.flink;

import es.pedroflores.aero.common.*;
import java.time.Duration;
import java.util.*;
import org.apache.flink.cep.CEP;
import org.apache.flink.cep.PatternSelectFunction;
import org.apache.flink.cep.nfa.aftermatch.AfterMatchSkipStrategy;
import org.apache.flink.cep.pattern.Pattern;
import org.apache.flink.cep.pattern.conditions.SimpleCondition;
import org.apache.flink.streaming.api.datastream.*;

public final class Descent {
  private Descent() {}

  static Pattern<EnrichedFlight, ?> pattern() {
    return Pattern.<EnrichedFlight>begin("first", AfterMatchSkipStrategy.skipPastLastEvent())
        .where(new Falling())
        .next("second")
        .where(new Falling())
        .within(Duration.ofSeconds(45));
  }

  /**
   * El operador CEP guarda en estado el autómata de cada avión. Lleva un uid fijo para que un
   * checkpoint se pueda restaurar aunque cambie el resto del job; si Flink lo generase a partir del
   * grafo, ese estado no se podría asignar y la restauración fallaría.
   */
  public static SingleOutputStreamOperator<AirAlert> detect(DataStream<EnrichedFlight> events) {
    return CEP.pattern(events.keyBy(event -> event.position.icao), pattern())
        .select(
            (PatternSelectFunction<EnrichedFlight, AirAlert>)
                matched -> {
                  var event = matched.get("second").getFirst().position;
                  return AirAlert.from(
                      event,
                      "sustained_descent",
                      "Dos observaciones consecutivas con descenso superior a 3.000 pies/min; puede"
                          + " corresponder a una maniobra normal.",
                      event.eventTime);
                })
        .name("Descent CEP")
        .uid("descent-cep");
  }

  static final class Falling extends SimpleCondition<EnrichedFlight> {
    public boolean filter(EnrichedFlight event) {
      return event.position.airborne()
          && event.measuredVerticalRateMps != null
          && event.measuredVerticalRateMps < -15.24;
    }
  }
}
