package com.polyglotdb.engine;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

public final class HashEngineConfig {

    private static final long   DEFAULT_MAX_ENTRIES        = 1_000_000;
    private static final double DEFAULT_CAPACITY_WARNING   = 0.90;
    private static final double DEFAULT_CAPACITY_DROP      = 0.99;

    private static final long MIN_MAX_ENTRIES = 100;
    private static final long MAX_MAX_ENTRIES = 100_000_000;

    private final long   maxEntries;
    private final double capacityWarningThreshold;
    private final double capacityDropThreshold;

    private HashEngineConfig(Builder builder) {
        this.maxEntries               = builder.maxEntries;
        this.capacityWarningThreshold = builder.capacityWarningThreshold;
        this.capacityDropThreshold    = builder.capacityDropThreshold;
    }

    public static HashEngineConfig defaults() {
        return new Builder().build();
    }

    public static HashEngineConfig load(Path configPath) {
        Properties props = new Properties();
        try (var stream = Files.newInputStream(configPath)) {
            props.load(stream);
        } catch (IOException e) {
            throw new IllegalArgumentException(
                "Failed to load HashEngine config from: " + configPath, e);
        }
        return load(props);
    }

    public static HashEngineConfig load(Properties props) {
        return new Builder().load(props).build();
    }

    public long   maxEntries()               { return maxEntries; }
    public double capacityWarningThreshold() { return capacityWarningThreshold; }
    public double capacityDropThreshold()    { return capacityDropThreshold; }

    public long warningCapacity() {
        return (long)(maxEntries * capacityWarningThreshold);
    }

    public long dropCapacity() {
        return (long)(maxEntries * capacityDropThreshold);
    }

    public static class Builder {
        private long   maxEntries               = DEFAULT_MAX_ENTRIES;
        private double capacityWarningThreshold = DEFAULT_CAPACITY_WARNING;
        private double capacityDropThreshold    = DEFAULT_CAPACITY_DROP;

        public Builder load(Properties props) {
            String v;
            if ((v = props.getProperty("hash.engine.max.entries")) != null)
                this.maxEntries = Long.parseLong(v);
            if ((v = props.getProperty("hash.engine.capacity.warning.threshold")) != null)
                this.capacityWarningThreshold = Double.parseDouble(v);
            if ((v = props.getProperty("hash.engine.capacity.drop.threshold")) != null)
                this.capacityDropThreshold = Double.parseDouble(v);
            return this;
        }

        public Builder maxEntries(long v) {
            this.maxEntries = v;
            return this;
        }

        public Builder capacityWarningThreshold(double v) {
            this.capacityWarningThreshold = v;
            return this;
        }

        public Builder capacityDropThreshold(double v) {
            this.capacityDropThreshold = v;
            return this;
        }

        public HashEngineConfig build() {
            if (maxEntries < MIN_MAX_ENTRIES || maxEntries > MAX_MAX_ENTRIES) {
                throw new IllegalArgumentException(
                    "maxEntries must be between " + MIN_MAX_ENTRIES +
                    " and " + MAX_MAX_ENTRIES + ", got: " + maxEntries);
            }
            if (capacityWarningThreshold <= 0 || capacityWarningThreshold >= 1.0) {
                throw new IllegalArgumentException(
                    "capacityWarningThreshold must be in (0,1), got: " +
                    capacityWarningThreshold);
            }
            if (capacityDropThreshold <= 0 || capacityDropThreshold > 1.0) {
                throw new IllegalArgumentException(
                    "capacityDropThreshold must be in (0,1], got: " +
                    capacityDropThreshold);
            }
            if (capacityDropThreshold <= capacityWarningThreshold) {
                throw new IllegalArgumentException(
                    "capacityDropThreshold must be > capacityWarningThreshold");
            }
            return new HashEngineConfig(this);
        }
    }
}