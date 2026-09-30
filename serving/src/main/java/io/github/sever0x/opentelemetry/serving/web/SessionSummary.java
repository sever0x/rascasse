package io.github.sever0x.opentelemetry.serving.web;

import jakarta.annotation.Nullable;

/**
 * One entry of the session picker, straight from the archive index - no read-model involved.
 *
 * <p>{@code scheduledLaps} is the planned race distance from configuration, {@code null} for a
 * session nobody configured one for. It is metadata known before the start: the highest lap number
 * in the data can be one more, a lapped car counted after the leader finished.
 */
public record SessionSummary(long sessionKey, int year, String country, String circuit,
                             String sessionName, String sessionType, String dateStart,
                             String dateEnd, @Nullable Integer scheduledLaps) {}
