package com.polyglotdb.cli;

import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.util.Scanner;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.polyglotdb.KVStore;

/**
 * Interactive command-line interface for the KV store.
 *
 * <p>Usage:
 * <pre>
 * java -jar polyglot-db.jar [data-directory]
 * </pre>
 *
 * <p>Available commands:
 * <pre>
 * put &lt;key&gt; &lt;value&gt;  store a key-value pair
 * get &lt;key&gt;          retrieve value for key
 * delete &lt;key&gt;       delete a key
 * exists &lt;key&gt;       check if key exists
 * help               show available commands
 * exit               exit the program
 * </pre>
 */
public class CLI {

    private static final Logger logger = LoggerFactory.getLogger(CLI.class);

    /**
     * Entry point.
     *
     * @param args optional first argument is the data directory path,
     *             defaults to {@code ./data}
     */
    public static void main(String[] args) {
        String dataDir = args.length > 0 ? args[0] : "./data";

        System.out.println("PolyglotDB v0.1.0");
        System.out.println("Data directory: " + dataDir);
        System.out.println("Type 'help' for available commands");
        System.out.println();

        try (KVStore store = new KVStore(Paths.get(dataDir));
             Scanner scanner = new Scanner(System.in)) {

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
        System.out.println("  help               show this help");
        System.out.println("  exit               exit the program");
    }
}