package dev.jkv.crash;

import dev.jkv.Jkv;
import dev.jkv.api.JkvOptions;
import dev.jkv.api.Kv;
import dev.jkv.api.Txn;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedReader;
import java.io.File;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Realistic crash test spawning a child JVM process that commits transactions
 * and is abruptly killed via Runtime.halt() (§11.4).
 */
public class CrashProcessTest {

    private static byte[] b(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static String s(byte[] bytes) {
        return new String(bytes, StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("Process-killing crash test: child JVM halted via Runtime.halt() recovers all acked commits without data loss")
    void testProcessCrashAndRecovery(@TempDir Path tempDir) throws Exception {
        String javaHome = System.getProperty("java.home");
        String javaBin = Path.of(javaHome, "bin", "java").toString();
        String classPath = System.getProperty("java.class.path");

        int totalTxns = 50;
        int crashAt = 30; // Child will halt abruptly at transaction 30

        ProcessBuilder pb = new ProcessBuilder(
                javaBin,
                "-cp",
                classPath,
                ChildWorker.class.getName(),
                tempDir.toAbsolutePath().toString(),
                String.valueOf(totalTxns),
                String.valueOf(crashAt)
        );
        pb.redirectErrorStream(true);

        Process process = pb.start();

        List<Integer> ackedTxns = new ArrayList<>();
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.startsWith("ACK ")) {
                    int txId = Integer.parseInt(line.substring(4).trim());
                    ackedTxns.add(txId);
                }
            }
        }

        int exitCode = process.waitFor();
        // Child was killed via Runtime.halt() -> non-zero exit code
        assertThat(exitCode).isNotEqualTo(0);
        assertThat(ackedTxns).isNotEmpty();

        int highestAcked = ackedTxns.get(ackedTxns.size() - 1);

        // 1. Parent process reopens the database and verifies all acked writes
        JkvOptions options = JkvOptions.builder().dataDir(tempDir).build();
        try (Kv kv = Jkv.open(options)) {
            for (int ack : ackedTxns) {
                Optional<byte[]> val = kv.get(b("crash_key_" + ack));
                assertThat(val).isPresent();
                assertThat(s(val.get())).isEqualTo("crash_val_" + ack);
            }

            // Keys for transactions after crashAt were never committed and must be absent
            for (int uncommitted = highestAcked + 1; uncommitted < totalTxns; uncommitted++) {
                assertThat(kv.get(b("crash_key_" + uncommitted))).isEmpty();
            }
        }

        // 2. Reopen a second time to verify recovery idempotency
        try (Kv kv = Jkv.open(options)) {
            for (int ack : ackedTxns) {
                Optional<byte[]> val = kv.get(b("crash_key_" + ack));
                assertThat(val).isPresent();
                assertThat(s(val.get())).isEqualTo("crash_val_" + ack);
            }
        }
    }

    public static final class ChildWorker {
        public static void main(String[] args) {
            Path dataDir = Path.of(args[0]);
            int totalTxns = Integer.parseInt(args[1]);
            int crashAt = Integer.parseInt(args[2]);

            JkvOptions options = JkvOptions.builder().dataDir(dataDir).build();
            try (Kv kv = Jkv.open(options)) {
                for (int i = 0; i < totalTxns; i++) {
                    try (Txn t = kv.begin()) {
                        t.set(b("crash_key_" + i), b("crash_val_" + i));
                        t.commit();
                    }

                    // Acknowledge commit to parent over stdout pipe
                    System.out.println("ACK " + i);
                    System.out.flush();

                    if (i == crashAt) {
                        // Abrupt hard termination (kill -9 equivalent) without running JVM shutdown hooks
                        Runtime.getRuntime().halt(137);
                    }
                }
            } catch (Exception e) {
                e.printStackTrace();
                Runtime.getRuntime().halt(1);
            }
        }
    }
}
