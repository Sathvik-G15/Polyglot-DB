package com.polyglotdb.network;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;
import java.util.List;

public class FrameDecoder extends ByteToMessageDecoder {
    private static final int HEADER_SIZE = 12;
    private static final int FOOTER_SIZE = 4;

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) {
        while (in.readableBytes() >= HEADER_SIZE) {
            int payloadLength = in.getInt(in.readerIndex() + 8);

            if (payloadLength < 0 || payloadLength > BinaryMessage.getMaxPayloadBytes()) {
                ctx.close();
                return;
            }

            int frameLength = HEADER_SIZE + payloadLength + FOOTER_SIZE;
            if (in.readableBytes() < frameLength) {
                return;
            }

            byte[] frameBytes = new byte[frameLength];
            in.readBytes(frameBytes);

            try {
                BinaryMessage.validateFrame(frameBytes);
                out.add(frameBytes);
            } catch (MessageException e) {
                ctx.close();
                return;
            }
        }
    }
}