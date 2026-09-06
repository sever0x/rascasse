package io.github.sever0x.opentelemetry.serving.web;

import io.github.sever0x.opentelemetry.serving.store.LeaderboardRow;

import java.util.List;

/** Envelope, not a bare array (DESIGN-phase3-serving §6.1). */
public record LeaderboardResponse(BroadcastStatus status, List<LeaderboardRow> rows) {}
