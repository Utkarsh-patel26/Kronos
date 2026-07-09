package io.kronos.raft.membership;

import io.kronos.common.model.NodeId;
import io.kronos.raft.election.JointConsensusQuorumEvaluator;
import io.kronos.raft.election.MajorityQuorumEvaluator;
import io.kronos.raft.election.QuorumEvaluator;

import java.io.*;
import java.util.*;

/**
 * Full joint consensus configuration change coordinator (Item 111).
 *
 * <p>Single-server changes (Item 32 — {@link ConfigChangeCommand#ADD_VOTER} /
 * {@link ConfigChangeCommand#REMOVE_VOTER}) serialize membership operations: each change
 * must be committed before the next one is proposed. Joint consensus (Raft §6) allows
 * an arbitrary set of nodes to be added or removed in a single atomic reconfiguration step.</p>
 *
 * <h3>Protocol</h3>
 * <ol>
 *   <li>Leader proposes a {@code CONFIG_JOINT_START} entry encoding C_old ∪ C_new.
 *       Once committed, it installs a {@link JointConsensusQuorumEvaluator} on all nodes
 *       in both C_old and C_new — writes must now satisfy majorities in BOTH groups.</li>
 *   <li>Leader proposes a {@code CONFIG_JOINT_END} entry encoding C_new only.
 *       Once committed, all nodes switch to a standard {@link MajorityQuorumEvaluator}
 *       using C_new. Nodes in C_old but not C_new shut down their Raft participation.</li>
 * </ol>
 *
 * <h3>Crash safety</h3>
 * <ul>
 *   <li>If the leader crashes after JOINT_START but before JOINT_END, any new leader
 *       must be elected by a majority of BOTH C_old and C_new (joint quorum). The new
 *       leader re-proposes JOINT_END to complete the transition.</li>
 *   <li>JOINT_START is idempotent: if it is retried, the state machine is already in
 *       joint mode and the duplicate is a no-op.</li>
 * </ul>
 *
 * <h3>Wire layout</h3>
 * Uses the same 4-byte MAGIC as {@link ConfigChangeCommand} ({@code 0x52414643}) but with
 * new action bytes:
 * <pre>
 *   CONFIG_JOINT_START (0x03): [magic][0x03][old-count][nodeId...][new-count][nodeId+host+ports...]
 *   CONFIG_JOINT_END   (0x04): [magic][0x04][new-count][nodeId...]
 * </pre>
 */
public final class JointConsensusConfigChange {

    /** Action byte for the START of joint consensus transition. */
    public static final byte JOINT_START = 0x03;

    /** Action byte for the END (commit to C_new) of joint consensus transition. */
    public static final byte JOINT_END   = 0x04;

    private JointConsensusConfigChange() {}

    // -----------------------------------------------------------------------
    // Encoding
    // -----------------------------------------------------------------------

    /**
     * Encodes a joint consensus START command. This is proposed when the leader wants
     * to atomically replace C_old with C_new.
     *
     * @param oldVoters the current voter set (C_old)
     * @param newVoters the target voter set (C_new)
     * @return the encoded command bytes to propose as a Raft log entry
     */
    public static byte[] encodeJointStart(Set<NodeId> oldVoters, Set<NodeId> newVoters) {
        return encode(dos -> {
            dos.writeInt(ConfigChangeCommand.MAGIC);
            dos.writeByte(JOINT_START);
            // C_old
            dos.writeInt(oldVoters.size());
            for (NodeId id : oldVoters) {
                dos.writeUTF(id.value());
            }
            // C_new
            dos.writeInt(newVoters.size());
            for (NodeId id : newVoters) {
                dos.writeUTF(id.value());
            }
        });
    }

    /**
     * Encodes a joint consensus END command. This is proposed once the JOINT_START entry
     * is committed, signalling that all nodes should switch to C_new.
     *
     * @param newVoters the target voter set (C_new only)
     * @return the encoded command bytes to propose as a Raft log entry
     */
    public static byte[] encodeJointEnd(Set<NodeId> newVoters) {
        return encode(dos -> {
            dos.writeInt(ConfigChangeCommand.MAGIC);
            dos.writeByte(JOINT_END);
            dos.writeInt(newVoters.size());
            for (NodeId id : newVoters) {
                dos.writeUTF(id.value());
            }
        });
    }

    // -----------------------------------------------------------------------
    // Decoding
    // -----------------------------------------------------------------------

    /**
     * Returns true if this byte array is a joint consensus START or END command.
     * Use {@link ConfigChangeCommand#isConfigChange(byte[])} first to guard the magic check.
     */
    public static boolean isJointCommand(byte[] cmd) {
        if (!ConfigChangeCommand.isConfigChange(cmd) || cmd.length < 5) return false;
        byte action = cmd[4];
        return action == JOINT_START || action == JOINT_END;
    }

    /**
     * Decodes a joint START command. Caller must confirm {@code cmd[4] == JOINT_START}.
     */
    public static JointStartDecoded decodeJointStart(byte[] cmd) {
        try {
            DataInputStream dis = new DataInputStream(new ByteArrayInputStream(cmd));
            dis.readInt(); // magic
            dis.readByte(); // action byte (JOINT_START)
            int oldCount = dis.readInt();
            Set<NodeId> oldVoters = new LinkedHashSet<>(oldCount);
            for (int i = 0; i < oldCount; i++) {
                oldVoters.add(NodeId.of(dis.readUTF()));
            }
            int newCount = dis.readInt();
            Set<NodeId> newVoters = new LinkedHashSet<>(newCount);
            for (int i = 0; i < newCount; i++) {
                newVoters.add(NodeId.of(dis.readUTF()));
            }
            return new JointStartDecoded(Collections.unmodifiableSet(oldVoters),
                                         Collections.unmodifiableSet(newVoters));
        } catch (IOException e) {
            throw new UncheckedIOException("decode JointStart", e);
        }
    }

    /**
     * Decodes a joint END command. Caller must confirm {@code cmd[4] == JOINT_END}.
     */
    public static JointEndDecoded decodeJointEnd(byte[] cmd) {
        try {
            DataInputStream dis = new DataInputStream(new ByteArrayInputStream(cmd));
            dis.readInt(); // magic
            dis.readByte(); // action byte (JOINT_END)
            int count = dis.readInt();
            Set<NodeId> newVoters = new LinkedHashSet<>(count);
            for (int i = 0; i < count; i++) {
                newVoters.add(NodeId.of(dis.readUTF()));
            }
            return new JointEndDecoded(Collections.unmodifiableSet(newVoters));
        } catch (IOException e) {
            throw new UncheckedIOException("decode JointEnd", e);
        }
    }

    /**
     * Builds the appropriate {@link QuorumEvaluator} for the current transition phase.
     *
     * @param inJointPhase true if a JOINT_START has been committed but JOINT_END has not
     * @param oldVoters    C_old voter set (from the JOINT_START entry)
     * @param newVoters    C_new voter set (from the JOINT_START entry or JOINT_END)
     * @param finalVoters  the voter set to use for the post-JOINT_END evaluator
     * @return the appropriate QuorumEvaluator for the current phase
     */
    public static QuorumEvaluator buildEvaluator(boolean inJointPhase,
                                                  Set<NodeId> oldVoters,
                                                  Set<NodeId> newVoters,
                                                  Set<NodeId> finalVoters,
                                                  NodeId myId) {
        if (inJointPhase) {
            // During joint phase: require majority of BOTH C_old and C_new
            return new JointConsensusQuorumEvaluator(oldVoters, newVoters, myId);
        } else {
            // After JOINT_END: standard majority of C_new
            return new MajorityQuorumEvaluator(finalVoters, myId);
        }
    }

    // -----------------------------------------------------------------------
    // Private helpers
    // -----------------------------------------------------------------------

    private static byte[] encode(DataWriter writer) {
        try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
             DataOutputStream dos = new DataOutputStream(baos)) {
            writer.write(dos);
            return baos.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Decoded joint START: old-config voters and new-config voters. */
    public record JointStartDecoded(Set<NodeId> oldVoters, Set<NodeId> newVoters) {}

    /** Decoded joint END: the new voter set only. */
    public record JointEndDecoded(Set<NodeId> newVoters) {}

    @FunctionalInterface
    private interface DataWriter {
        void write(DataOutputStream dos) throws IOException;
    }
}
