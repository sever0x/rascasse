package io.github.sever0x.opentelemetry.serving.store;

/** A driver's entry on the roster - what turns a bare car number into a readable row. */
public record DriverIdentity(long sessionKey, int driverNumber, String code,
                             String fullName, String teamName, String teamColour) {}
