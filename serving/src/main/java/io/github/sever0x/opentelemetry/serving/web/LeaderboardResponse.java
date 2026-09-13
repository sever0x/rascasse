package io.github.sever0x.opentelemetry.serving.web;

import io.github.sever0x.opentelemetry.event.EnrichedRow;

import java.util.List;

/** The leaderboard answer: the rows, and the status that says why they look the way they do. */
public record LeaderboardResponse(BroadcastStatus status, List<EnrichedRow> rows) {}
