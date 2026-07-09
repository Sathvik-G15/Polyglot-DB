package com.polyglotdb.network;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.*;
import static org.junit.jupiter.api.Assertions.*;

class FrameDecoderTest {

    @Test
    void testDecodeSingleFrame() {
        EmbeddedChannel channel = new EmbeddedChannel(new FrameDecoder());

        byte[] frame = BinaryMessage.encodePush("node1", 0L, new byte[]{1, 2, 3});
        ByteBuf buf = Unpooled.wrappedBuffer(frame);
        channel.writeInbound(buf);

        Object result = channel.readInbound();
        assertNotNull(result);
        assertThat(result.getClass()).isEqualTo(byte[].class);
        byte[] decoded = (byte[]) result;
        assertThat(decoded).isEqualTo(frame);
        Object second = channel.readInbound();
        assertNull(second);
    }

    @Test
    void testDecodeMultipleFrames() {
        EmbeddedChannel channel = new EmbeddedChannel(new FrameDecoder());

        byte[] frame1 = BinaryMessage.encodePush("node1", 0L, new byte[]{1});
        byte[] frame2 = BinaryMessage.encodeHello("node2");
        byte[] frame3 = BinaryMessage.encodeAck("node3", 42L);

        ByteBuf buf = Unpooled.wrappedBuffer(frame1, frame2, frame3);
        channel.writeInbound(buf);

        List<byte[]> decoded = new ArrayList<>();
        Object msg;
        while ((msg = channel.readInbound()) != null) {
            decoded.add((byte[]) msg);
        }

        assertThat(decoded).hasSize(3);
        assertThat(decoded.get(0)).isEqualTo(frame1);
        assertThat(decoded.get(1)).isEqualTo(frame2);
        assertThat(decoded.get(2)).isEqualTo(frame3);
    }

    @Test
    void testNegativePayloadLengthClosesChannel() {
        EmbeddedChannel channel = new EmbeddedChannel(new FrameDecoder());

        byte[] frame = BinaryMessage.encodePush("node1", 0L, new byte[]{1, 2});
        ByteBuffer.wrap(frame).putInt(8, -1);

        ByteBuf buf = Unpooled.wrappedBuffer(frame);
        channel.writeInbound(buf);

        assertThat(channel.isActive()).isFalse();
    }

    @Test
    void testPayloadTooLargeClosesChannel() {
        int smallLimit = 50;
        int originalLimit = BinaryMessage.getMaxPayloadBytes();
        BinaryMessage.setMaxPayloadBytes(smallLimit);

        try {
            EmbeddedChannel channel = new EmbeddedChannel(new FrameDecoder());

            byte[] largePayload = new byte[100];
            byte[] frame = BinaryMessage.encodePush("node1", 0L, largePayload);

            ByteBuf buf = Unpooled.wrappedBuffer(frame);
            channel.writeInbound(buf);

            assertThat(channel.isActive()).isFalse();
        } finally {
            BinaryMessage.setMaxPayloadBytes(originalLimit);
        }
    }

    @Test
    void testCrcMismatchClosesChannel() {
        EmbeddedChannel channel = new EmbeddedChannel(new FrameDecoder());

        byte[] frame = BinaryMessage.encodePush("node1", 0L, new byte[]{1, 2, 3});
        frame[frame.length - 5] ^= 0xFF;

        ByteBuf buf = Unpooled.wrappedBuffer(frame);
        channel.writeInbound(buf);

        assertThat(channel.isActive()).isFalse();
    }

    @Test
    void testPartialFrameNotYetEmitted() {
        EmbeddedChannel channel = new EmbeddedChannel(new FrameDecoder());

        byte[] frame = BinaryMessage.encodePush("node1", 0L, new byte[]{1, 2, 3});
        ByteBuf buf = Unpooled.wrappedBuffer(frame, 0, frame.length - 5);
        channel.writeInbound(buf);

        Object result = channel.readInbound();
        assertThat(result).isNull();
        assertThat(channel.isActive()).isTrue();
    }

    @Test
    void testIncompleteHeaderNotEmitted() {
        EmbeddedChannel channel = new EmbeddedChannel(new FrameDecoder());

        ByteBuf buf = Unpooled.buffer(5);
        buf.writeBytes(new byte[5]);
        channel.writeInbound(buf);

        Object result = channel.readInbound();
        assertThat(result).isNull();
    }
}