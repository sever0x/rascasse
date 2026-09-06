package io.github.sever0x.opentelemetry.serving.store;

import java.time.Instant;

/**
 * One row of the served leaderboard - roster and position joined on read.
 *
 * <p>Field names match {@code DriverState} of ARCHITECTURE §5.3/§5.4 on purpose: phase 4 adds
 * gaps, lap times and tyres to this shape, and the frontend should not have to be rewritten for it.
 *
 * <p>{@code position} and {@code eventTime} are boxed because the join is a LEFT JOIN: a driver is
 * on the roster from the snapshot fired before the broadcast, but has no place in the order until
 * the timeline reaches their first position event.
 */
public record LeaderboardRow(int driverNumber, String code, String fullName, String teamName,
                             String teamColour, Integer position, Instant eventTime) {}
