package io.github.sever0x.opentelemetry.event;

import java.time.Instant;

/**
 * A penalty race control gave a driver. {@code seconds} is {@code 0} for a drive-through or a
 * stop-and-go; {@code reason} is race control's text. The data never says when a penalty was served.
 */
public record Penalty(int seconds, Instant at, String reason) {
}
