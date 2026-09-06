package io.github.sever0x.opentelemetry.serving.store;

import java.time.Instant;

/**
 * One row of the served leaderboard - roster and position joined on read.
 *
 * <p>{@code position} and {@code eventTime} are boxed because the join is a left join: a driver is
 * on the roster from the snapshot sent before the broadcast, but has no place in the order until
 * the timeline reaches their first position event.
 */
public record LeaderboardRow(int driverNumber, String code, String fullName, String teamName,
                             String teamColour, Integer position, Instant eventTime) {}
