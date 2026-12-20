package io.github.sever0x.rascasse.event;

import jakarta.annotation.Nullable;

/** One place on the starting grid, with the qualifying lap time as text when OpenF1 gives one. */
public record GridRow(int position, int driverNumber, @Nullable String lapTime) {
}
