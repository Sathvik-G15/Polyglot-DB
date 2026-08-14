package com.polyglotdb.grpc;

import java.nio.file.Path;
import java.util.Objects;

/**
 * TLS configuration for the gRPC server.
 *
 * <p>Used by {@link GrpcServer} when a non-null {@code TlsConfig} is
 * supplied. The keystore is the server's own cert + key pair; the
 * optional CA path is used for mutual-TLS client certificate validation.
 *
 * <p>Keys/certs are PEM-encoded X.509. We deliberately use
 * {@code io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts} so that
 * Netty gives us a configurable security handshake without dropping back
 * to OkHttp. {@code .pem()} parses the cert chain.
 *
 * <p>To enable TLS:
 *
 * <pre>
 *   GrpcServer server = new GrpcServer(9090, store, TlsConfig.of(
 *       Path.of("server.crt"),
 *       Path.of("server.key"),
 *       Path.of("ca.crt"),        // optional (omit for one-way TLS)
 *       "internal.example.com")); // SAN host (for client pinning)
 * </pre>
 *
 * <p>Mutual-TLS is enabled when {@code caCertPath} is provided.
 */
public final class TlsConfig {

    private final Path certPath;
    private final Path keyPath;
    private final Path caCertPath;
    private final String expectedClientCn;

    private TlsConfig(Path certPath, Path keyPath, Path caCertPath,
                       String expectedClientCn) {
        this.certPath = Objects.requireNonNull(certPath, "certPath");
        this.keyPath = Objects.requireNonNull(keyPath, "keyPath");
        this.caCertPath = caCertPath;
        this.expectedClientCn = expectedClientCn;
    }

    public static TlsConfig of(Path cert, Path key) {
        return new TlsConfig(cert, key, null, null);
    }

    public static TlsConfig of(Path cert, Path key, Path caCert, String clientCn) {
        return new TlsConfig(cert, key,
            Objects.requireNonNull(caCert, "caCert"),
            clientCn);
    }

    public Path certPath()         { return certPath; }
    public Path keyPath()          { return keyPath; }
    public Path caCertPath()       { return caCertPath; }
    public String clientCn()       { return expectedClientCn; }
    public boolean mTlsEnabled()   { return caCertPath != null; }
}
