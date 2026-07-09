package io.kronos.raft.membership;

import io.kronos.common.model.NodeId;
import io.kronos.network.rpc.RpcChannel;

/**
 * Item 32 — factory for creating outbound {@link RpcChannel}s to dynamically added peers.
 * Implemented by {@code NodeBootstrap}, which has the {@code NioServer} reference
 * and configuration needed to wire up a new channel.
 */
@FunctionalInterface
public interface PeerChannelFactory {
    RpcChannel create(NodeId nodeId, String host, int raftPort);
}
