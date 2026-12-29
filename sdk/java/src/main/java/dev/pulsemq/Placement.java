package dev.pulsemq;

/** Where a record was stored. */
public record Placement(int partition, long offset) {}
