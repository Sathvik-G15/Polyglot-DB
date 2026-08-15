package com.polyglotdb.network;

import com.polyglotdb.replication.ReplicationConfig;
import com.polyglotdb.replication.ReplicationManager;
import com.polyglotdb.replication.control.EpochGuard;
import com.polyglotdb.replication.exception.ReplicationException;
import io.netty.buffer.ByteBufAllocator;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import java.util.List;
import com.polyglotdb.wal.WALEntry;
import com.polyglotdb.wal.WALSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.Executor;

@ChannelHandler.Sharable
public class ReplicationChannelHandler extends SimpleChannelInboundHandler<byte[]> {
    private static final Logger logger = LoggerFactory.getLogger(ReplicationChannelHandler.class);

    private final ReplicationManager replicationManager;
    private final ReplicationConfig config;
    private final String localNodeId;
    private final Executor replicationExecutor;

    public ReplicationChannelHandler(
            ReplicationManager replicationManager,
            ReplicationConfig config,
            String localNodeId,
            Executor replicationExecutor) {
        this.replicationManager = replicationManager;
        this.config = config;
        this.localNodeId = localNodeId;
        this.replicationExecutor = replicationExecutor;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, byte[] frame) {
        try {
            MessageType type = BinaryMessage.getMessageType(frame);
            ConnectionState state = replicationManager.getOrCreateState(ctx.channel());

            // Phase 1: identity not yet bound — only HELLO or HELLO_ACK allowed
            if (!state.isPeerIdBound()) {
                if (type != MessageType.HELLO && type != MessageType.HELLO_ACK) {
                    ctx.close();
                    return;
                }
            }
            // Phase 2: identity bound but handshake not complete — only HELLO_ACK
            else if (!state.isHandshakeComplete()) {
                if (type != MessageType.HELLO_ACK) {
                    ctx.close();
                    return;
                }
            }

            switch (type) {
                case HELLO      -> handleHello(ctx, frame);
                case HELLO_ACK  -> handleHelloAck(ctx, frame);
                case PUSH, PULL_REQUEST, PULL_RESPONSE, ACK, ERROR, STALE_PEER_NOTICE,
                    SNAPSHOT_REQUEST, SNAPSHOT_CHUNK, SNAPSHOT_DONE -> {
                    final MessageType ft = type;
                    final byte[] ff     = frame;
                    replicationExecutor.execute(() -> handleBusinessFrame(ctx, ft, ff));
                }
            }

        } catch (MessageException e) {
            ctx.close();
        }
    }

    private void handleBusinessFrame(ChannelHandlerContext ctx,
                                     MessageType type,
                                     byte[] frame) {
        try {
            switch (type) {

                case PUSH -> {
                    String sourceNodeIdForError = "unknown";
                    try {
                        BinaryMessage.PushMessage msg = BinaryMessage.decodePush(frame);
                        sourceNodeIdForError = msg.sourceNodeId();
                        List<WALEntry> entries = WALSerializer.deserializePayload(msg.walBatch());

                        if (entries.isEmpty()) {
                            logger.warn("Empty PUSH from {}, ignoring", msg.sourceNodeId());
                            return;
                        }

                        // ===================================================================
                        // M2 Step 4: epoch-fencing gate
                        //
                        // CRITICAL: this MUST run BEFORE onPushReceived() appends to the
                        // local WAL. A stale leader's entry should never reach the WAL.
                        //
                        // We use BootMode.WARM here — the bootstrap path is exercised
                        // via control-plane bootstrap, not via this fallback.
                        // ===================================================================
                        long incomingEpoch = entries.get(0).leaderEpoch();
                        EpochGuard.Decision gate = replicationManager.verifyIncomingEpoch(
                                msg.sourceNodeId(),
                                incomingEpoch,
                                EpochGuard.BootMode.WARM);

                        if (!gate.accepted()) {
                            logger.warn("PUSH_REJECTED_FENCING source={} incomingEpoch={} reason={}",
                                    msg.sourceNodeId(), incomingEpoch, gate.reason());
                            // ACK the current watermark so the peer does NOT
                            // retransmit — we are STALE and want it gone.
                            long ackedSeq = replicationManager.getCurrentSequenceForPeer(
                                    msg.sourceNodeId());
                            byte[] ackFrame = BinaryMessage.encodeAck(localNodeId, ackedSeq);
                            ctx.writeAndFlush(io.netty.buffer.Unpooled.wrappedBuffer(ackFrame));
                            return;
                        }

                        replicationManager.onPushReceived(msg.sourceNodeId(), msg.walBatch());

                        long ackedSeq = replicationManager.getCurrentSequenceForPeer(
                                msg.sourceNodeId());

                        byte[] ackFrame = BinaryMessage.encodeAck(localNodeId, ackedSeq);
                        ctx.writeAndFlush(io.netty.buffer.Unpooled.wrappedBuffer(ackFrame));

                        logger.info("ACK_SENT to={} sourceNodeId={} ackedSeq={}",
                                msg.sourceNodeId(), localNodeId, ackedSeq);

                    } catch (Exception e) {
                        logger.warn("Failed to process PUSH from {}: {} — sending ERROR, keeping channel open",
                                sourceNodeIdForError, e.getMessage());
                        sendError(ctx, ErrorCode.MALFORMED_FRAME,
                                "Corrupt payload: " + e.getMessage());
                    }
                }

                case PULL_REQUEST -> {
                    BinaryMessage.PullRequest msg = BinaryMessage.decodePullRequest(frame);
                    replicationManager.onPullRequest(
                            msg.sourceNodeId(), msg.fromSeq(), msg.limit());
                }

                case PULL_RESPONSE -> {
                    BinaryMessage.PullResponse msg = BinaryMessage.decodePullResponse(frame);
                    // BUG-3 FIX: apply the same epoch-fencing gate as PUSH.
                    // Without this, a stale leader's pull-repair response
                    // bypasses the fence and lands entries in the WAL/engine.
                    List<WALEntry> pullEntries = WALSerializer.deserializePayload(msg.walBatch());
                    if (!pullEntries.isEmpty()) {
                        long incomingEpoch = pullEntries.get(0).leaderEpoch();
                        EpochGuard.Decision gate = replicationManager.verifyIncomingEpoch(
                                msg.sourceNodeId(),
                                incomingEpoch,
                                EpochGuard.BootMode.WARM);
                        if (!gate.accepted()) {
                            logger.warn("PULL_RESPONSE_REJECTED_FENCING source={} incomingEpoch={} reason={}",
                                    msg.sourceNodeId(), incomingEpoch, gate.reason());
                            return;
                        }
                    }
                    replicationManager.onPullResponse(msg.sourceNodeId(), msg.walBatch());
                }

                case ACK -> {
                    BinaryMessage.Ack msg = BinaryMessage.decodeAck(frame);
                    // sourceNodeId in the ACK frame is the replica's nodeId,
                    // which is the key used in the primary's peerStates map.
                    replicationManager.onAck(msg.sourceNodeId(), msg.highestSeq());
                }

                case ERROR -> {
                    BinaryMessage.ErrorMessage msg = BinaryMessage.decodeError(frame);
                    replicationManager.onError(msg.errorCode(), msg.message());
                }

                case STALE_PEER_NOTICE -> {
                    BinaryMessage.StalePeerNotice msg = BinaryMessage.decodeStalePeerNotice(frame);
                    replicationManager.onStalePeerNotice(msg.sourceNodeId(), msg.floorSeq());
                }

                case SNAPSHOT_REQUEST -> {
                    BinaryMessage.SnapshotRequest msg = BinaryMessage.decodeSnapshotRequest(frame);
                    replicationManager.onSnapshotRequest(msg.sourceNodeId(), msg.floorSeq());
                }

                case SNAPSHOT_CHUNK -> {
                    BinaryMessage.SnapshotChunk msg = BinaryMessage.decodeSnapshotChunk(frame);
                    replicationManager.onSnapshotChunk(msg.sourceNodeId(), msg.transferId(),
                            msg.fileName(), msg.chunkIndex(), msg.totalChunks(), msg.payload());
                }

                case SNAPSHOT_DONE -> {
                    BinaryMessage.SnapshotDone msg = BinaryMessage.decodeSnapshotDone(frame);
                    replicationManager.onSnapshotDone(msg.sourceNodeId(), msg.transferId(),
                            msg.totalFiles(), msg.appliedSeq());
                }

                default -> { /* no-op */ }
            }

        } catch (MessageException e) {
            ctx.close();

        } catch (ReplicationException e) {
            logger.error("Replication failure from peer", e);

            String peerId = replicationManager.getOrCreateState(ctx.channel()).peerId();
            if (peerId != null) {
                replicationManager.markPeerFailed(peerId);
            }
            ctx.close();
        }
    }

    private void handleHello(ChannelHandlerContext ctx, byte[] frame) {
        String remoteNodeId = BinaryMessage.decodeHelloSourceId(frame);
        ConnectionState state = replicationManager.getOrCreateState(ctx.channel());

        if (remoteNodeId.equals(localNodeId)) {
            sendError(ctx, ErrorCode.INTERNAL_ERROR, "Cannot connect to self");
            ctx.close();
            return;
        }

        if (!config.peers().containsKey(remoteNodeId)) {
            sendError(ctx, ErrorCode.UNKNOWN_MESSAGE_TYPE, "Unknown peer: " + remoteNodeId);
            ctx.close();
            return;
        }

        state.bindPeerId(remoteNodeId);
        state.channel(ctx.channel());
        state.handshakeComplete();
        state.status(ConnectionState.ConnectionStatus.CONNECTED);

        byte[] ack = BinaryMessage.encodeHelloAck(localNodeId);
        ctx.writeAndFlush(ByteBufAllocator.DEFAULT.buffer().writeBytes(ack));
        replicationManager.onPeerConnected(remoteNodeId);
    }

    private void handleHelloAck(ChannelHandlerContext ctx, byte[] frame) {
        String remoteNodeId = BinaryMessage.decodeHelloSourceId(frame);
        ConnectionState state = replicationManager.getOrCreateState(ctx.channel());

        if (!state.isPeerIdBound()) {
            state.bindPeerId(remoteNodeId);
        }
        state.channel(ctx.channel());
        state.handshakeComplete();
        state.status(ConnectionState.ConnectionStatus.CONNECTED);
        replicationManager.onPeerConnected(remoteNodeId);
    }

    private void sendError(ChannelHandlerContext ctx, ErrorCode code, String message) {
        byte[] errorFrame = BinaryMessage.encodeError(code, message);
        ctx.writeAndFlush(ByteBufAllocator.DEFAULT.buffer().writeBytes(errorFrame));
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        logger.error("Channel exception from {}", ctx.channel().remoteAddress(), cause);
        ctx.close();
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        replicationManager.onChannelInactive(ctx.channel());
    }
}