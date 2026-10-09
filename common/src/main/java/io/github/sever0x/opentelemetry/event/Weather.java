package io.github.sever0x.opentelemetry.event;

/** The last weather record of the session, as OpenF1 reported it. */
public record Weather(
		Double airTemperature,
		Double trackTemperature,
		Integer humidity,
		Double pressure,
		Double windSpeed,
		Integer windDirection,
		boolean rainfall
) {
}
