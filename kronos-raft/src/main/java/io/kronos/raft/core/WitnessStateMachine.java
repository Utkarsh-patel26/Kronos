package io.kronos.raft.core;

import io.kronos.common.model.LogIndex;

/**
 * Item 40 — no-op state machine for witness nodes.
 *
 * A witness participates in elections and log replication to provide quorum
 * capacity but does not store or apply value payloads. This lets a
 * 2-datacenter deployment reach a 3-node quorum without a full replica in a
 * third site. Configure with {@code witness.mode=true}.
 */
public final class WitnessStateMachine implements SnapshotableStateMachine {

    @Override
    public void apply(LogIndex index, byte[] command) {
        // witness does not apply commands
    }

    @Override
    public byte[] takeSnapshot() {
        return new byte[]{0x57}; // 'W' marker
    }

    @Override
    public void installSnapshot(byte[] snapshot) {
        // witness has no state to restore
    }
}
