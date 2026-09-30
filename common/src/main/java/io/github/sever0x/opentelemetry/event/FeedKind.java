package io.github.sever0x.opentelemetry.event;

/** What one feed event reports. Race control text that matches no known pattern is {@code OTHER}. */
public enum FeedKind {
	FLAG,
	BLUE_FLAG,
	BLACK_AND_WHITE,
	PENALTY,
	INVESTIGATION,
	LAP_DELETED,
	SESSION,
	SAFETY_CAR,
	DRS,
	OVERTAKE,
	TEAM_RADIO,
	PIT_STOP,
	OTHER
}
