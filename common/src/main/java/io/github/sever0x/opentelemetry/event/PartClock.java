package io.github.sever0x.opentelemetry.event;

import jakarta.annotation.Nullable;

import java.time.Instant;

/**
 * The clock of one qualifying part. A red flag stops it, so it is not a plain deadline. While it runs,
 * {@code runningSince} holds the broadcast moment it started from, and the time left is
 * {@code remainingSeconds} minus the broadcast time since then. While it stands, {@code runningSince}
 * is {@code null} and {@code remainingSeconds} is the time left.
 */
public record PartClock(long durationSeconds, double remainingSeconds, @Nullable Instant runningSince) {
}
