package io.github.sever0x.opentelemetry.serving.web;

/** One entry of the session picker, straight from the archive index - no read-model involved. */
public record SessionSummary(long sessionKey, int year, String country, String circuit,
                             String sessionName, String sessionType, String dateStart) {}
