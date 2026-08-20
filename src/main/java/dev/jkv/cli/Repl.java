package dev.jkv.cli;

import dev.jkv.Jkv;
import dev.jkv.api.Entry;
import dev.jkv.api.IsolationLevel;
import dev.jkv.api.JkvOptions;
import dev.jkv.api.Kv;
import dev.jkv.api.KvException;
import dev.jkv.api.Stats;
import dev.jkv.api.Txn;
import dev.jkv.store.KeySlice;
import dev.jkv.store.Version;
import dev.jkv.store.VersionChain;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.Scanner;

/**
 * Interactive REPL and multi-session teaching console for driving jkv live (§10).
 *
 * <p>Supports both stdin/stdout console mode and multi-client TCP socket server mode,
 * allowing readers to open two terminal windows side-by-side and observe transaction
 * isolation, first-committer-wins conflicts, and crash recovery live.</p>
 */
public final class Repl {

    public static void main(String[] args) {
        Path dataDir = Path.of(args.length > 0 ? args[0] : "data");
        JkvOptions options = JkvOptions.builder().dataDir(dataDir).build();

        System.out.println("=================================================");
        System.out.println("  jkv — Teaching Transactional Key-Value Store  ");
        System.out.println("  Data dir: " + dataDir.toAbsolutePath());
        System.out.println("  Type HELP for commands, CRASH for hard exit.   ");
        System.out.println("=================================================");

        try (Jkv kv = Jkv.open(options)) {
            // Check for server port argument
            for (String arg : args) {
                if (arg.startsWith("--port=")) {
                    int port = Integer.parseInt(arg.substring(7));
                    startServer(kv, port);
                }
            }

            ReplSession session = new ReplSession(kv);
            Scanner scanner = new Scanner(System.in);
            while (scanner.hasNextLine()) {
                String line = scanner.nextLine().trim();
                if (line.equalsIgnoreCase("EXIT") || line.equalsIgnoreCase("QUIT")) {
                    break;
                }
                String output = session.executeCommand(line);
                if (output != null && !output.isEmpty()) {
                    System.out.println(output);
                }
            }
        } catch (Exception e) {
            System.err.println("Fatal store error: " + e.getMessage());
            e.printStackTrace();
        }
    }

    public static void startServer(Jkv kv, int port) {
        Thread serverThread = Thread.ofPlatform().name("jkv-repl-server").daemon(true).start(() -> {
            try (ServerSocket serverSocket = new ServerSocket(port)) {
                System.out.println("[REPL Server] Listening on port " + port + " for multi-client sessions.");
                while (!serverSocket.isClosed()) {
                    Socket clientSocket = serverSocket.accept();
                    Thread.ofVirtual().name("jkv-repl-client-" + clientSocket.getPort()).start(() -> {
                        try (clientSocket;
                             BufferedReader in = new BufferedReader(new InputStreamReader(clientSocket.getInputStream(), StandardCharsets.UTF_8));
                             PrintWriter out = new PrintWriter(clientSocket.getOutputStream(), true, StandardCharsets.UTF_8)) {

                            out.println("Connected to jkv multi-session REPL on port " + port);
                            ReplSession session = new ReplSession(kv);
                            String line;
                            while ((line = in.readLine()) != null) {
                                line = line.trim();
                                if (line.equalsIgnoreCase("EXIT") || line.equalsIgnoreCase("QUIT")) {
                                    break;
                                }
                                String res = session.executeCommand(line);
                                if (res != null) {
                                    out.println(res);
                                }
                            }
                        } catch (IOException ignored) {}
                    });
                }
            } catch (IOException e) {
                System.err.println("[REPL Server] Server error: " + e.getMessage());
            }
        });
    }

    public static final class ReplSession {
        private final Jkv kv;
        private Txn activeTxn = null;

        public ReplSession(Jkv kv) {
            this.kv = kv;
        }

        public synchronized String executeCommand(String input) {
            if (input.isEmpty()) return "";
            String[] parts = input.split("\\s+", 3);
            String cmd = parts[0].toUpperCase();

            try {
                switch (cmd) {
                    case "HELP" -> {
                        return """
                                Commands:
                                  GET <key>                     - Retrieve visible value
                                  SET <key> <val>               - Insert or update key
                                  DEL <key>                     - Delete key (write tombstone)
                                  EXISTS <key>                  - Check if key exists
                                  SCAN [<from>: <to>]           - Range scan [from, toExclusive)
                                  BEGIN [SSI | READONLY]        - Begin explicit transaction
                                  SAVEPOINT <name>              - Create named savepoint
                                  ROLLBACK TO <name>            - Rollback to savepoint
                                  RELEASE <name>                - Release savepoint
                                  COMMIT                        - Commit active transaction
                                  ROLLBACK                      - Abort active transaction
                                  DUMP <key>                    - Inspect internal MVCC version chain
                                  CHECKPOINT                    - Trigger fuzzy checkpoint
                                  GC                            - Run on-demand version GC
                                  STATS                         - Print store observability metrics
                                  SERVER <port>                 - Start TCP socket server for concurrent sessions
                                  CRASH                         - Abrupt kill (Runtime.halt) for crash testing
                                  EXIT / QUIT                   - Exit REPL
                                """;
                    }
                    case "GET" -> {
                        if (parts.length < 2) return "Error: Usage: GET <key>";
                        byte[] key = parts[1].getBytes(StandardCharsets.UTF_8);
                        Optional<byte[]> val = activeTxn != null ? activeTxn.get(key) : kv.get(key);
                        return val.map(bytes -> "\"" + new String(bytes, StandardCharsets.UTF_8) + "\"").orElse("(nil)");
                    }
                    case "SET" -> {
                        if (parts.length < 3) return "Error: Usage: SET <key> <value>";
                        byte[] key = parts[1].getBytes(StandardCharsets.UTF_8);
                        byte[] val = parts[2].getBytes(StandardCharsets.UTF_8);
                        if (activeTxn != null) {
                            activeTxn.set(key, val);
                        } else {
                            kv.set(key, val);
                        }
                        return "OK";
                    }
                    case "DEL" -> {
                        if (parts.length < 2) return "Error: Usage: DEL <key>";
                        byte[] key = parts[1].getBytes(StandardCharsets.UTF_8);
                        boolean deleted = activeTxn != null ? activeTxn.delete(key) : kv.delete(key);
                        return deleted ? "OK (1)" : "OK (0)";
                    }
                    case "EXISTS" -> {
                        if (parts.length < 2) return "Error: Usage: EXISTS <key>";
                        byte[] key = parts[1].getBytes(StandardCharsets.UTF_8);
                        boolean exists = activeTxn != null ? activeTxn.exists(key) : kv.exists(key);
                        return exists ? "true" : "false";
                    }
                    case "SCAN" -> {
                        byte[] from = null;
                        byte[] to = null;
                        if (parts.length > 1) {
                            String rangeArg = input.substring(4).trim();
                            if (rangeArg.contains(":")) {
                                String[] split = rangeArg.split(":", 2);
                                String f = split[0].trim();
                                String t = split[1].trim();
                                if (!f.isEmpty()) from = f.getBytes(StandardCharsets.UTF_8);
                                if (!t.isEmpty()) to = t.getBytes(StandardCharsets.UTF_8);
                            }
                        }
                        Iterator<Entry> it = activeTxn != null ? activeTxn.scan(from, to) : kv.scan(from, to);
                        StringBuilder sb = new StringBuilder();
                        int count = 0;
                        while (it.hasNext()) {
                            Entry e = it.next();
                            sb.append(String.format("  \"%s\" => \"%s\"\n",
                                    new String(e.key(), StandardCharsets.UTF_8),
                                    new String(e.value(), StandardCharsets.UTF_8)));
                            count++;
                        }
                        if (count == 0) return "(empty scan range)";
                        sb.append(String.format("(%d entries)", count));
                        return sb.toString();
                    }
                    case "BEGIN" -> {
                        if (activeTxn != null) {
                            return "Error: Transaction " + activeTxn.getTxnId() + " is already active in this session. COMMIT or ROLLBACK first.";
                        }
                        IsolationLevel level = IsolationLevel.SNAPSHOT;
                        boolean readOnly = false;
                        if (parts.length > 1) {
                            String opt = parts[1].toUpperCase();
                            if (opt.equals("SSI") || opt.equals("SERIALIZABLE")) {
                                level = IsolationLevel.SERIALIZABLE;
                            } else if (opt.equals("READONLY") || opt.equals("RO")) {
                                readOnly = true;
                            }
                        }
                        activeTxn = readOnly ? kv.beginReadOnly() : kv.begin(level);
                        return String.format("txn %d started (startTs=%d, isolation=%s, readOnly=%b)",
                                activeTxn.getTxnId(), activeTxn.getStartTs(), activeTxn.getIsolationLevel(), activeTxn.isReadOnly());
                    }
                    case "SAVEPOINT" -> {
                        if (activeTxn == null) return "Error: No active transaction";
                        if (parts.length < 2) return "Error: Usage: SAVEPOINT <name>";
                        activeTxn.savepoint(parts[1]);
                        return "OK";
                    }
                    case "ROLLBACK" -> {
                        if (activeTxn == null) return "Error: No active transaction";
                        if (parts.length > 1 && parts[1].equalsIgnoreCase("TO")) {
                            if (parts.length < 3) return "Error: Usage: ROLLBACK TO <name>";
                            activeTxn.rollbackTo(parts[2]);
                            return "OK";
                        } else {
                            activeTxn.rollback();
                            long id = activeTxn.getTxnId();
                            activeTxn = null;
                            return "aborted txn " + id;
                        }
                    }
                    case "RELEASE" -> {
                        if (activeTxn == null) return "Error: No active transaction";
                        if (parts.length < 2) return "Error: Usage: RELEASE <name>";
                        activeTxn.release(parts[1]);
                        return "OK";
                    }
                    case "COMMIT" -> {
                        if (activeTxn == null) return "Error: No active transaction";
                        try {
                            activeTxn.commit();
                            long commitTs = activeTxn.getCommitTs();
                            long id = activeTxn.getTxnId();
                            activeTxn = null;
                            return String.format("committed txn %d at ts=%d", id, commitTs);
                        } catch (KvException.Conflict e) {
                            activeTxn = null;
                            return String.format("CONFLICT on key %s (winning ts=%d)",
                                    new String(e.getConflictingKey(), StandardCharsets.UTF_8), e.getWinnerCommitTs());
                        }
                    }
                    case "DUMP" -> {
                        if (parts.length < 2) return "Error: Usage: DUMP <key>";
                        byte[] key = parts[1].getBytes(StandardCharsets.UTF_8);
                        VersionChain chain = kv.getMemStore().get(KeySlice.of(key));
                        if (chain == null) return "Key not found in index";
                        List<Version> versions = chain.dump();
                        StringBuilder sb = new StringBuilder();
                        sb.append("VersionChain for key \"").append(parts[1]).append("\":\n");
                        for (Version v : versions) {
                            String valStr = v.isTombstone() ? "<TOMBSTONE>" : "\"" + new String(v.getValue(), StandardCharsets.UTF_8) + "\"";
                            String endStr = v.getEndTs() == Version.INF ? "INF" : String.valueOf(v.getEndTs());
                            sb.append(String.format("  [ts %d..%s] %s (writer txn=%d)\n",
                                    v.getBeginTs(), endStr, valStr, v.getWriterTxnId()));
                        }
                        return sb.toString();
                    }
                    case "CHECKPOINT" -> {
                        kv.checkpoint();
                        return "OK (checkpoint created)";
                    }
                    case "GC" -> {
                        long count = kv.runGc();
                        return "OK (pruned " + count + " versions)";
                    }
                    case "STATS" -> {
                        Stats stats = kv.stats();
                        return stats.toString();
                    }
                    case "SERVER" -> {
                        if (parts.length < 2) return "Error: Usage: SERVER <port>";
                        int port = Integer.parseInt(parts[1]);
                        startServer(kv, port);
                        return "OK (started background REPL server on port " + port + ")";
                    }
                    case "CRASH" -> {
                        System.err.println("[CRASH] Invoking Runtime.halt(1) immediately...");
                        Runtime.getRuntime().halt(1);
                        return "";
                    }
                    default -> {
                        return "Unknown command: " + cmd + ". Type HELP for instructions.";
                    }
                }
            } catch (KvException e) {
                return "Error: " + e.getClass().getSimpleName() + " - " + e.getMessage();
            } catch (Exception e) {
                return "Error: " + e.getMessage();
            }
        }
    }
}
