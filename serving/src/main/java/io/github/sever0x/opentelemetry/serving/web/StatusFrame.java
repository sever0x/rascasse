package io.github.sever0x.opentelemetry.serving.web;

/** Sent only when a tick finds replay's phase has changed since the last one it checked. */
public record StatusFrame(long seq, BroadcastStatus status) {
}
