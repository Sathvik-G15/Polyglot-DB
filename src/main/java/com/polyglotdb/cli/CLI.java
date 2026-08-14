package com.polyglotdb.cli;

import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.util.Scanner;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.polyglotdb.KVStore;
import com.polyglotdb.core.EngineType;
import com.polyglotdb.grpc.GrpcServer;

/**
 * Interactive command-line interface for the KV store.
 *
 * <p>Usage (REPL mode — backward-compat):
 * <pre>
 * polyglotdb [data-directory] [--grpc=<port>]
 * </pre>
 *
 * <p>Usage (server mode — Phase-3):
 * <pre>
 * polyglotdb serve --port <port> [--data-dir <path>] [--hybrid]
 * </pre>
 *
 * <p>Available REPL commands:
 * <pre>
 * put <key> <value>  store a key-value pair
 * get <key>          retrieve value for key
 * delete <key>       delete a key
 * exists <key>       check if key exists
 * stats              show workload statistics
 * route <key>        show routing decision for key
 * engines            show engine status
 * help               show available commands
 * exit               exit the program
 * </pre>
 */
public class CLI {

    private static final Logger logger = LoggerFactory.getLogger(CLI.class);

    /**
     * Entry point. Dispatches between the {@code serve} subcommand and the
     * legacy REPL mode. Backwards-compat with the pre-Phase-3 invocation
     * form is preserved: a positional data-directory followed by an
     * optional {@code --grpc=<port>} flag still launches the REPL.
     */
    public static void main(String[] args) {
        if (args.length > 0 && "serve".equals(args[0])) {
            ServeCmd.run(ServeCmd.parseServeArgs(args));
            return;
        }
        runRepl(args);
    }

    /**
     * Backwards-compatible REPL implementation. Reads positional
     * data-dir and an optional {@code --grpc=<port>} flag, then drives
     * the interactive shell. Routes through {@link KVStore.Builder}
     * rather than the {@code new KVStore(Path)} deprecated constructor —
     * see Step-0 of the Phase-3 plan.
     */
    private static void runRepl(String[] args) {
        String dataDir = "./data";
        int grpcPort = 0;

        for (String arg : args) {
            if (arg.startsWith("--grpc=")) {
                grpcPort = Integer.parseInt(arg.substring(7));
            } else if (!arg.startsWith("--")) {
                dataDir = arg;
            }
        }

        System.out.println("PolyglotDB v0.1.0");
        System.out.println("Data directory: " + dataDir);
        System.out.println("Type 'help' for available commands");
        System.out.println();

        GrpcServer grpcServer = null;

        try (KVStore store = new KVStore.Builder()
                .dataDir(Paths.get(dataDir))
                .build();
             Scanner scanner = new Scanner(System.in)) {

            if (grpcPort > 0) {
                grpcServer = new GrpcServer(grpcPort, store);
                grpcServer.start();
                System.out.println("gRPC server listening on port " + grpcPort);
            }

            while (true) {
                System.out.print("> ");

                if (!scanner.hasNextLine()) break;

                String line = scanner.nextLine().trim();
                if (line.isEmpty()) continue;

                String[] parts = line.split("\\s+", 3);
                String command = parts[0].toLowerCase();

                try {
                    switch (command) {
                        case "put" -> {
                            if (parts.length < 3) {
                                System.out.println("Usage: put <key> <value>");
                                break;
                            }
                            store.put(parts[1],
                                parts[2].getBytes(StandardCharsets.UTF_8));
                            System.out.println("OK");
                        }
                        case "get" -> {
                            if (parts.length < 2) {
                                System.out.println("Usage: get <key>");
                                break;
                            }
                            byte[] value = store.get(parts[1]);
                            System.out.println(value != null
                                ? new String(value, StandardCharsets.UTF_8)
                                : "(null)");
                        }
                        case "delete" -> {
                            if (parts.length < 2) {
                                System.out.println("Usage: delete <key>");
                                break;
                            }
                            store.delete(parts[1]);
                            System.out.println("OK");
                        }
                        case "exists" -> {
                            if (parts.length < 2) {
                                System.out.println("Usage: exists <key>");
                                break;
                            }
                            System.out.println(store.exists(parts[1]));
                        }
                        case "stats" -> {
                            var profile = store.getWorkloadProfile();
                            System.out.printf("Read ratio:    %.1f%%%n", profile.readRatio() * 100);
                            System.out.printf("Write ratio:   %.1f%%%n", profile.writeRatio() * 100);
                            System.out.printf("Delete ratio:  %.1f%%%n", profile.deleteRatio() * 100);
                            System.out.printf("WAL hit ratio: %.1f%%%n", profile.walHitRatio() * 100);
                            System.out.println();
                            System.out.println("Engine     Reads    Writes   Hit%    Avg Read Ms");
                            System.out.println("-----------------------------------------------");
                            for (var entry : profile.perEngine().entrySet()) {
                                EngineType engine = entry.getKey();
                                var stats = entry.getValue();
                                System.out.printf("%-10s %7d  %7d  %5.1f%%  %10.3f%n",
                                    engine.name(), stats.reads(), stats.writes(),
                                    stats.hitRatio() * 100, stats.avgReadLatencyMs());
                            }
                        }
                        case "route" -> {
                            if (parts.length < 2) {
                                System.out.println("Usage: route <key>");
                                break;
                            }
                            var decision = store.getRouteDecision(parts[1]);
                            System.out.println("Key '" + parts[1] + "' \u2192 " + decision.selectedEngine());
                            System.out.println("Reason: " + decision.reason());
                        }
                        case "engines" -> {
                            var profile = store.getWorkloadProfile();
                            for (var entry : profile.perEngine().entrySet()) {
                                EngineType engine = entry.getKey();
                                var stats = entry.getValue();
                                String healthy = "healthy";
                                System.out.println(engine.name() + "  \u2713 " + healthy + "  reads=" + stats.reads() + " writes=" + stats.writes());
                            }
                        }
                        case "help" -> printHelp();
                        case "exit", "quit" -> {
                            System.out.println("Goodbye!");
                            return;
                        }
                        default -> {
                            System.out.println("Unknown command: " + command);
                            System.out.println("Type 'help' for commands");
                        }
                    }
                } catch (IllegalArgumentException e) {
                    System.out.println("Invalid input: " + e.getMessage());
                } catch (Exception e) {
                    System.out.println("Error: " + e.getMessage());
                    logger.error("Command failed: {}", line, e);
                }
            }

        } catch (Exception e) {
            System.err.println("Fatal error: " + e.getMessage());
            logger.error("KVStore failed to start", e);
        } finally {
            if (grpcServer != null) {
                grpcServer.stop();
            }
        }
    }

    /**
     * Print all available commands to stdout.
     */
    private static void printHelp() {
        System.out.println("Commands:");
        System.out.println("  put <key> <value>  store a key-value pair");
        System.out.println("  get <key>          retrieve value for key");
        System.out.println("  delete <key>       delete a key");
        System.out.println("  exists <key>       check if key exists");
        System.out.println("  stats              show workload statistics");
        System.out.println("  route <key>        show routing decision for key");
        System.out.println("  engines            show engine status");
        System.out.println("  help               show this help");
        System.out.println("  exit               exit the program");
    }
}
