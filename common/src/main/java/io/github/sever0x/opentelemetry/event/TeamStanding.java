package io.github.sever0x.opentelemetry.event;

/** A team's championship place and points after the session, next to the ones before it. */
public record TeamStanding(String teamName, int position, int positionStart, double points, double pointsStart) {
}
