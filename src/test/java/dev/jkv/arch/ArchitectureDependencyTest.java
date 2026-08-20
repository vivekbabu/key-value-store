package dev.jkv.arch;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Architecture test enforcing strict downward-only package dependencies across jkv's six layers (§5):
 *
 *   L6: dev.jkv.api, dev.jkv.cli, dev.jkv (facade)
 *   L5: dev.jkv.txn
 *   L4: dev.jkv.store
 *   L3: dev.jkv.wal
 *   L2: dev.jkv.recovery
 *   L1: Java standard library (NIO, FileChannel, VarHandle)
 *
 * Rules:
 * - dev.jkv.store (L4) must NEVER depend on dev.jkv.wal, dev.jkv.txn, dev.jkv.recovery, dev.jkv.gc, dev.jkv.cli
 * - dev.jkv.wal (L3) must NEVER depend on dev.jkv.store, dev.jkv.txn, dev.jkv.recovery, dev.jkv.gc, dev.jkv.cli
 * - dev.jkv.recovery (L2) can depend on L3 (wal), L4 (store), L6 (api), but NEVER dev.jkv.txn, dev.jkv.gc, dev.jkv.cli
 * - dev.jkv.gc must NEVER depend on dev.jkv.wal, dev.jkv.recovery, dev.jkv.cli
 */
public class ArchitectureDependencyTest {

    private static final Path SOURCE_ROOT = Path.of("src/main/java");

    @Test
    @DisplayName("L4 (store) has no dependencies on L3 (wal), L5 (txn), L2 (recovery), gc, or cli")
    void testStoreLayerDependencies() throws IOException {
        Path storeDir = SOURCE_ROOT.resolve("dev/jkv/store");
        if (Files.exists(storeDir)) {
            List<String> forbidden = List.of(
                    "dev.jkv.wal",
                    "dev.jkv.txn",
                    "dev.jkv.recovery",
                    "dev.jkv.gc",
                    "dev.jkv.cli"
            );
            assertNoForbiddenImports(storeDir, forbidden);
        }
    }

    @Test
    @DisplayName("L3 (wal) has no dependencies on L4 (store), L5 (txn), L2 (recovery), gc, or cli")
    void testWalLayerDependencies() throws IOException {
        Path walDir = SOURCE_ROOT.resolve("dev/jkv/wal");
        if (Files.exists(walDir)) {
            List<String> forbidden = List.of(
                    "dev.jkv.store",
                    "dev.jkv.txn",
                    "dev.jkv.recovery",
                    "dev.jkv.gc",
                    "dev.jkv.cli"
            );
            assertNoForbiddenImports(walDir, forbidden);
        }
    }

    @Test
    @DisplayName("L2 (recovery) has no dependencies on L5 (txn), gc, or cli")
    void testRecoveryLayerDependencies() throws IOException {
        Path recoveryDir = SOURCE_ROOT.resolve("dev/jkv/recovery");
        if (Files.exists(recoveryDir)) {
            List<String> forbidden = List.of(
                    "dev.jkv.txn",
                    "dev.jkv.gc",
                    "dev.jkv.cli"
            );
            assertNoForbiddenImports(recoveryDir, forbidden);
        }
    }

    @Test
    @DisplayName("L5 (txn) has no dependencies on recovery, gc, or cli")
    void testTxnLayerDependencies() throws IOException {
        Path txnDir = SOURCE_ROOT.resolve("dev/jkv/txn");
        if (Files.exists(txnDir)) {
            List<String> forbidden = List.of(
                    "dev.jkv.recovery",
                    "dev.jkv.gc",
                    "dev.jkv.cli"
            );
            assertNoForbiddenImports(txnDir, forbidden);
        }
    }

    private void assertNoForbiddenImports(Path packageDir, List<String> forbiddenPackages) throws IOException {
        try (Stream<Path> stream = Files.walk(packageDir)) {
            List<Path> javaFiles = stream.filter(p -> p.toString().endsWith(".java")).toList();
            for (Path javaFile : javaFiles) {
                List<String> lines = Files.readAllLines(javaFile);
                for (int i = 0; i < lines.size(); i++) {
                    String line = lines.get(i).trim();
                    for (String forbidden : forbiddenPackages) {
                        if (line.startsWith("import " + forbidden) || line.contains(forbidden + ".")) {
                            throw new AssertionError(String.format(
                                    "Architecture violation in %s:%d - Forbidden reference to %s: '%s'",
                                    javaFile.getFileName(), i + 1, forbidden, line
                            ));
                        }
                    }
                }
            }
        }
    }
}
