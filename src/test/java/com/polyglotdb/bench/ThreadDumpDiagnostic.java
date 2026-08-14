package com.polyglotdb.bench;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.concurrent.CountDownLatch;

import com.polyglotdb.KVStore;

/**
 * Diagnostic: open a KVStore, run a tight single-thread put loop, and
 * sample a ThreadMXBean thread dump every 100ms. Used to determine where
 * the writer thread is being parked (lock, fsync, GC, scheduler).
 */
public class ThreadDumpDiagnostic {
    public static void main(String[] args) throws Exception {
        Path dataDir = Paths.get(args[0]);
        long targetOps = Long.parseLong(args[1]);
        try (KVStore store = new KVStore.Builder().dataDir(dataDir).build()) {
            // Pre-populate 200 keys so UPDATE has something to hit.
            byte[] v = new byte[64];
            for (int i = 0; i < 200; i++) {
                store.put("k:" + i, v);
            }
            Thread writer = new Thread(() -> {
                long ops = 0;
                long t0 = System.nanoTime();
                long maxLat = 0;
                long sumLat = 0;
                for (int i = 0; i < targetOps; i++) {
                    long t1 = System.nanoTime();
                    store.put("k:" + i % 200, v);
                    long lat = System.nanoTime() - t1;
                    if (lat > maxLat) maxLat = lat;
                    sumLat += lat;
                    ops++;
                    if (i % 50 == 0) {
                        long elapsedMs = (System.nanoTime() - t0) / 1_000_000;
                        System.out.println("op=" + i + " elapsedMs=" + elapsedMs
                            + " ops/sec=" + (i * 1000.0 / Math.max(1, elapsedMs))
                            + " avg_lat_us=" + (sumLat / Math.max(1, i) / 1000));
                    }
                }
                long elapsedMs = (System.nanoTime() - t0) / 1_000_000;
                System.out.println("writer finished ops=" + ops + " elapsedMs=" + elapsedMs
                    + " ops/sec=" + (ops * 1000.0 / elapsedMs)
                    + " avg_lat_us=" + (sumLat / ops / 1000)
                    + " max_lat_us=" + (maxLat / 1000));
            }, "writer-thread");
            writer.setDaemon(true);
            writer.start();

            Thread sampler = new Thread(() -> {
                java.lang.management.ThreadMXBean tm = java.lang.management.ManagementFactory.getThreadMXBean();
                for (int sample = 0; sample < 50; sample++) {
                    try { Thread.sleep(10); }
                    catch (InterruptedException ie) { return; }
                    java.lang.management.ThreadInfo[] infos = tm.dumpAllThreads(true, true);
                    StringBuilder sb = new StringBuilder("--- sample " + sample + " ---\n");
                    for (java.lang.management.ThreadInfo info : infos) {
                        if (info.getThreadName().contains("writer")
                            || info.getThreadName().contains("wal-shard")) {
                    sb.append(info.getThreadName()).append(" ")
                              .append(info.getThreadState()).append(" ").append(info.getLockName())
                              .append("\n");
                            // Always show stack traces so we can see WHAT the worker
                            // is doing when RUNNABLE (likely mid-fsync).
                            for (StackTraceElement st : info.getStackTrace()) {
                                sb.append("    ").append(st).append("\n");
                            }
                        }
                    }
                    System.out.println(sb);
                }
            }, "sampler");
            sampler.setDaemon(true);
            sampler.start();

            writer.join();
        }
    }
}
