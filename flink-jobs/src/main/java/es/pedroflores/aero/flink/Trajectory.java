package es.pedroflores.aero.flink;

import es.pedroflores.aero.common.*;
import java.util.*;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.*;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

public class Trajectory extends KeyedProcessFunction<String, FlightEvent, EnrichedFlight> {
  public static final OutputTag<AirAlert> ALERTS = new OutputTag<AirAlert>("trajectory-alerts") {};

  /** Un despegue o un aterrizaje solo se atribuye a un aeropuerto del catálogo a menos de 15 km. */
  static final double AIRPORT_RADIUS_M = 15000;

  /**
   * Altura máxima sobre la elevación del aeropuerto del punto en el aire contiguo al punto en
   * tierra, unos 1.500 pies: despegue inicial o tramo final. Antes se exigía estar a más de 300 m
   * sobre el nivel del mar y, con una muestra cada 10 s, el primer punto en el aire de Barcelona o
   * Málaga casi nunca llegaba; solo se detectaban movimientos en aeropuertos altos como Madrid.
   */
  static final double MOVEMENT_MAX_HEIGHT_M = 450;

  /**
   * Muchas antenas no cubren la pista: dejar de recibir posiciones a menos de esta altura sobre un
   * aeropuerto próximo es lo normal al aterrizar y no se avisa como hueco de cobertura.
   */
  static final double LANDING_GAP_MAX_HEIGHT_M = 300;

  private transient ValueState<FlightEvent> previous;
  private transient ValueState<Double> distance;
  private transient ValueState<Long> timer;
  private transient ValueState<Long> lastCircle;
  private transient ListState<FlightEvent> trail;
  private transient org.apache.flink.metrics.Counter late;

  @Override
  public void open(OpenContext context) {
    previous =
        getRuntimeContext()
            .getState(new ValueStateDescriptor<>("previous-position", FlightEvent.class));
    distance =
        getRuntimeContext().getState(new ValueStateDescriptor<>("tracked-distance", Double.class));
    timer = getRuntimeContext().getState(new ValueStateDescriptor<>("coverage-timer", Long.class));
    lastCircle =
        getRuntimeContext().getState(new ValueStateDescriptor<>("last-circle", Long.class));
    trail =
        getRuntimeContext()
            .getListState(new ListStateDescriptor<>("five-minute-trajectory", FlightEvent.class));
    late = getRuntimeContext().getMetricGroup().counter("discarded_duplicate_or_out_of_order");
  }

  @Override
  public void processElement(FlightEvent event, Context context, Collector<EnrichedFlight> output)
      throws Exception {
    FlightEvent before = previous.value();
    if (event.eventTime <= context.timerService().currentWatermark()
        || before != null && event.eventTime <= before.eventTime) {
      late.inc();
      return;
    }
    var result = new EnrichedFlight();
    result.position = event;
    result.zone = zone(event);
    result.movement = "";
    result.airborne = event.airborne();
    result.measuredVerticalRateMps = event.verticalRateMps;
    if (before != null) {
      double seconds = (event.eventTime - before.eventTime) / 1000.;
      double step =
          FlightMath.distanceMeters(
              before.latitude, before.longitude, event.latitude, event.longitude);
      if (seconds <= 60 && step / seconds <= 400) {
        result.segmentDistanceM = step;
        if (result.measuredVerticalRateMps == null
            && before.altitudeM != null
            && event.altitudeM != null)
          result.measuredVerticalRateMps = (event.altitudeM - before.altitudeM) / seconds;
      }
    }
    result.trackedDistanceM =
        Objects.requireNonNullElse(distance.value(), 0.) + result.segmentDistanceM;
    distance.update(result.trackedDistanceM);
    var airport = Airports.nearest(event.latitude, event.longitude);
    result.nearestAirport = airport.code();
    result.airportDistanceM = airport.distanceM();
    result.heightAboveAirportM = airport.heightAboveM(event.altitudeM);
    if (before != null) result.movement = movement(before, event, airport);
    if (Set.of("7500", "7600", "7700").contains(Objects.toString(event.squawk, ""))
        && (before == null || !Objects.equals(event.squawk, before.squawk)))
      context.output(
          ALERTS,
          AirAlert.from(
              event,
              "squawk_" + event.squawk,
              "Código "
                  + event.squawk
                  + " observado en la fuente; requiere comprobación independiente.",
              event.eventTime));
    var points = new ArrayList<FlightEvent>();
    for (var point : trail.get())
      if (point.eventTime >= event.eventTime - 300000) points.add(point);
    points.add(event);
    while (points.size() > 120) points.removeFirst();
    if (circle(points)
        && (lastCircle.value() == null || event.eventTime - lastCircle.value() > 300000)) {
      context.output(
          ALERTS,
          AirAlert.from(
              event,
              "circling",
              "Giro acumulado compatible con un círculo en menos de cinco minutos; no confirma una"
                  + " espera operacional.",
              event.eventTime));
      lastCircle.update(event.eventTime);
    }
    trail.update(points);
    if (timer.value() != null) context.timerService().deleteEventTimeTimer(timer.value());
    long deadline = event.eventTime + 180000;
    context.timerService().registerEventTimeTimer(deadline);
    timer.update(deadline);
    previous.update(event);
    output.collect(result);
  }

  @Override
  public void onTimer(long timestamp, OnTimerContext context, Collector<EnrichedFlight> output)
      throws Exception {
    FlightEvent last = previous.value();
    if (last != null && last.airborne() && !lostWhileLanding(last))
      context.output(
          ALERTS,
          AirAlert.from(
              last,
              "coverage_gap",
              "Sin nuevas posiciones durante 180 segundos de tiempo de evento; puede ser una"
                  + " pérdida de cobertura.",
              timestamp));
    previous.clear();
    distance.clear();
    timer.clear();
    trail.clear();
    lastCircle.clear();
  }

  /**
   * Transición tierra/aire entre dos observaciones consecutivas cerca de un aeropuerto. El punto en
   * el aire tiene que estar en vuelo (más rápido que el rodaje) y bajo respecto a la elevación de
   * ese aeropuerto; así no cuenta una marca de «en tierra» errónea de un avión que lo sobrevuela.
   */
  static String movement(FlightEvent before, FlightEvent event, Airports.Nearby airport) {
    if (airport.distanceM() >= AIRPORT_RADIUS_M) return "";
    if (Boolean.TRUE.equals(before.onGround) && lowFlight(event, airport))
      return "takeoff_observed";
    if (lowFlight(before, airport) && Boolean.TRUE.equals(event.onGround))
      return "landing_observed";
    return "";
  }

  private static boolean lowFlight(FlightEvent event, Airports.Nearby airport) {
    Double height = airport.heightAboveM(event.altitudeM);
    return event.airborne() && height != null && height <= MOVEMENT_MAX_HEIGHT_M;
  }

  /** Última posición en vuelo, cerca de un aeropuerto y a poca altura sobre él. */
  static boolean lostWhileLanding(FlightEvent last) {
    var airport = Airports.nearest(last.latitude, last.longitude);
    Double height = airport.heightAboveM(last.altitudeM);
    return airport.distanceM() < AIRPORT_RADIUS_M
        && height != null
        && height < LANDING_GAP_MAX_HEIGHT_M;
  }

  static String zone(FlightEvent event) {
    if (event.longitude > 0.5 && event.latitude < 41) return "Baleares y entorno";
    if (event.latitude >= 41) return "Norte";
    return event.longitude < -5 ? "Oeste" : "Centro y sur";
  }

  static boolean circle(List<FlightEvent> points) {
    if (points.size() < 8) return false;
    FlightEvent first = points.getFirst(), last = points.getLast();
    if (last.eventTime - first.eventTime < 60000
        || last.eventTime - first.eventTime > 300000
        || !last.airborne()
        || FlightMath.distanceMeters(first.latitude, first.longitude, last.latitude, last.longitude)
            > 4000) return false;
    double net = 0, total = 0;
    for (int i = 1; i < points.size(); i++) {
      FlightEvent a = points.get(i - 1), b = points.get(i);
      if (a.trackDeg == null || b.trackDeg == null || b.eventTime - a.eventTime > 45000)
        return false;
      double turn = FlightMath.headingChange(a.trackDeg, b.trackDeg);
      if (Math.abs(turn) > 100) return false;
      net += turn;
      total += Math.abs(turn);
    }
    return Math.abs(net) >= 330 && total > 0 && Math.abs(net) / total >= .85;
  }
}
