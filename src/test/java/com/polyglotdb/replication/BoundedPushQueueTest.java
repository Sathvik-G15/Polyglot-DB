package com.polyglotdb.replication;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for {@link BoundedPushQueue}.
 *
 * <p>Phase-2 audit Action 5: verifies the bounded-queue helper used
 * by {@link ReplicationManagerImpl#start()} for per-peer push-loop
 * back-pressure.
 */
class BoundedPushQueueTest {

    private Logger qLogger;
    private ListAppender<ILoggingEvent> listAppender;

    @BeforeEach
    void attachListAppender() {
        qLogger = (Logger) LoggerFactory.getLogger(BoundedPushQueue.class);
        listAppender = new ListAppender<>();
        listAppender.start();
        qLogger.addAppender(listAppender);
    }

    @AfterEach
    void detachListAppender() {
        if (qLogger != null && listAppender != null) {
            qLogger.detachAppender(listAppender);
        }
    }

    @Test
    void offerEnqueuesItemBelowCapacity() throws Exception {
        BoundedPushQueue<String> q = new BoundedPushQueue<>("peerA", 4);
        assertTrue(q.offer("a"));
        assertTrue(q.offer("b"));
        assertThat(q.size()).isEqualTo(2);
        assertThat(q.poll(0)).isEqualTo("a");
        assertThat(q.poll(0)).isEqualTo("b");
        assertThat(q.poll(0)).isNull();
    }

    @Test
    void offerReturnsFalseOnOverflowAndCountsDrops() {
        BoundedPushQueue<String> q = new BoundedPushQueue<>("peerA", 2);
        assertTrue(q.offer("a"));
        assertTrue(q.offer("b"));
        assertFalse(q.offer("c"));
        assertFalse(q.offer("d"));
        assertThat(q.dropped()).isEqualTo(2L);
    }

    @Test
    void rateLimitedWarnOnOverflow() {
        BoundedPushQueue<String> q = new BoundedPushQueue<>("peerA", 1);
        q.offer("a");
        // Spam the overflow path; the WARN log must be rate-limited
        // (≤ 1 per second).
        for (int i = 0; i < 100; i++) {
            q.offer("x" + i);
        }
        long warnCount = listAppender.list.stream()
            .filter(e -> e.getLevel().toInt() >= Level.WARN.toInt())
            .filter(e -> e.getFormattedMessage().contains("PUSH_BACKPRESSURE"))
            .count();
        assertThat(warnCount)
            .as("rate-limited: at most 1 PUSH_BACKPRESSURE WARN per second")
            .isLessThanOrEqualTo(1L);
    }

    @Test
    void drainToConsumesAllItems() {
        BoundedPushQueue<String> q = new BoundedPushQueue<>("peerA", 16);
        for (int i = 0; i < 10; i++) q.offer("item-" + i);
        List<String> drained = new ArrayList<>();
        q.drainTo(drained::add);
        assertThat(drained).hasSize(10);
        assertThat(q.size()).isEqualTo(0);
    }

    @Test
    void drainUnderConcurrencyIsSafe() throws Exception {
        BoundedPushQueue<Integer> q = new BoundedPushQueue<>("peerA", 1024);
        AtomicInteger consumed = new AtomicInteger(0);
        CountDownLatch done = new CountDownLatch(1);
        Thread producer = new Thread(() -> {
            for (int i = 0; i < 500; i++) q.offer(i);
            done.countDown();
        });
        Thread consumer = new Thread(() -> {
            try {
                while (!done.await(0, TimeUnit.MILLISECONDS) || q.size() > 0) {
                    Integer v = q.poll(1);
                    if (v != null) consumed.incrementAndGet();
                }
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
            }
        });
        producer.start();
        consumer.start();
        producer.join(5_000);
        consumer.join(5_000);
        assertThat(consumed.get()).isEqualTo(500);
    }

    @Test
    void capacityIsExposed() {
        BoundedPushQueue<String> q = new BoundedPushQueue<>("peerA", 7);
        assertThat(q.capacity()).isEqualTo(7);
    }

    @Test
    void rejectsInvalidCapacity() {
        try {
            new BoundedPushQueue<>("peerA", 0);
            assertThat(false).as("expected IllegalArgumentException").isTrue();
        } catch (IllegalArgumentException expected) {
            // ok
        }
    }
}
