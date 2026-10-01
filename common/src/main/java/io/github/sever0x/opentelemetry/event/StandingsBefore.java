package io.github.sever0x.opentelemetry.event;

import java.util.List;

/**
 * The championship as it stood before the session: each driver's and each team's place and points,
 * ordered by place. It holds no value from after the session, so it can be shown while the session
 * is on air.
 */
public record StandingsBefore(List<Driver> drivers, List<Team> teams) {

	public StandingsBefore {
		drivers = List.copyOf(drivers);
		teams = List.copyOf(teams);
	}

	public record Driver(int driverNumber, int position, double points) {
	}

	public record Team(String teamName, int position, double points) {
	}
}
