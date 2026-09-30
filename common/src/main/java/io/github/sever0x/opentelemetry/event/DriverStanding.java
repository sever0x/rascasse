package io.github.sever0x.opentelemetry.event;

/** A driver's championship place and points after the session, next to the ones before it. */
public record DriverStanding(int driverNumber, int position, int positionStart, double points, double pointsStart) {
}
