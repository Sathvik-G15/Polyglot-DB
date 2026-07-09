package com.polyglotdb.network;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.*;

class FrameEncoderTest {

    @Test
    void testEncodeWritesBytesCorrectly() {
        EmbeddedChannel channel = new EmbeddedChannel(new FrameEncoder());

        byte[] frame = BinaryMessage.encodeHello("node1");
        channel.writeOutbound(frame);

        ByteBuf written = channel.readOutbound();
        byte[] readBytes = new byte[written.readableBytes()];
        written.readBytes(readBytes);
        written.release();

        assertThat(readBytes).isEqualTo(frame);
    }

    @Test
    void testEncodeMultipleFrames() {
        EmbeddedChannel channel = new EmbeddedChannel(new FrameEncoder());

        byte[] frame1 = BinaryMessage.encodePush("node1", 0L, new byte[]{1, 2, 3});
        byte[] frame2 = BinaryMessage.encodePush("node2", 0L, new byte[]{4, 5, 6});

        channel.writeOutbound(frame1);
        channel.writeOutbound(frame2);

        ByteBuf buf1 = channel.readOutbound();
        byte[] read1 = new byte[buf1.readableBytes()];
        buf1.readBytes(read1);
        buf1.release();
        assertThat(read1).isEqualTo(frame1);

        ByteBuf buf2 = channel.readOutbound();
        byte[] read2 = new byte[buf2.readableBytes()];
        buf2.readBytes(read2);
        buf2.release();
        assertThat(read2).isEqualTo(frame2);
    }

    @Test
    void testEncodePreservesFrameIntegrity() {
        byte[] frame = BinaryMessage.encodeError(ErrorCode.INTERNAL_ERROR, "test error");

        EmbeddedChannel channel = new EmbeddedChannel(new FrameEncoder());
        channel.writeOutbound(frame);

        ByteBuf buf = channel.readOutbound();
        assertThat(buf.readableBytes()).isEqualTo(frame.length);

        byte[] output = new byte[frame.length];
        buf.readBytes(output);
        buf.release();

        assertThat(output).isEqualTo(frame);
    }
}