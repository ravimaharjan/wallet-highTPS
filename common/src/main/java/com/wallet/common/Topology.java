package com.wallet.common;

/** Maps account IDs to Kafka partitions. */
public record Topology(int partitions) {

    public Topology {
        if (partitions <= 0) throw new IllegalArgumentException("partitions must be > 0");
    }

    public int partitionOf(long accountId) {
        return (int) Math.floorMod(accountId, (long) partitions);
    }
}
