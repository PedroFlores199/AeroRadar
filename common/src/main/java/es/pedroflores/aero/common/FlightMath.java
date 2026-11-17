package es.pedroflores.aero.common;

public final class FlightMath {
  private FlightMath() {}

  public static double headingChange(double previous, double next) {
    return ((next - previous + 540) % 360) - 180;
  }

  public static double distanceMeters(double lat1, double lon1, double lat2, double lon2) {
    double a = Math.sin(Math.toRadians(lat2 - lat1) / 2),
        b = Math.sin(Math.toRadians(lon2 - lon1) / 2);
    double h = a * a + Math.cos(Math.toRadians(lat1)) * Math.cos(Math.toRadians(lat2)) * b * b;
    return 6371000 * 2 * Math.asin(Math.sqrt(Math.min(1, Math.max(0, h))));
  }
}
