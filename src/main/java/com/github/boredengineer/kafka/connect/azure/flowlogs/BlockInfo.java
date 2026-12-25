package com.github.boredengineer.kafka.connect.azure.flowlogs;

/** A committed block of a block blob, in block-list order. */
public record BlockInfo(String id, long size) {}
