package dev.jkv.model;

import dev.jkv.Jkv;
import dev.jkv.api.Entry;
import dev.jkv.api.JkvOptions;
import dev.jkv.api.Kv;
import dev.jkv.api.KvException;
import dev.jkv.api.Txn;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.RepeatedTest;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;

public class ModelBasedPropertyTest {

    private static final String[] KEY_ALPHABET = {"a", "b", "c", "d", "e"};

    @RepeatedTest(100)
    @DisplayName("Model-based test: randomized transaction sequences match naive reference engine")
    void testModelEquivalenceAgainstReference() {
        Random random = new Random();
        List<Op> operations = generateRandomOps(random, 30);

        try (Kv actual = Jkv.open(JkvOptions.inMemory())) {
            NaiveReferenceKv expected = new NaiveReferenceKv();

            Txn actualTxn = null;
            NaiveReferenceKv.RefTxn expectedTxn = null;

            for (Op op : operations) {
                switch (op.type) {
                    case BEGIN -> {
                        if (actualTxn == null) {
                            actualTxn = actual.begin();
                            expectedTxn = expected.begin();
                        }
                    }
                    case GET -> {
                        byte[] k = op.key.getBytes(StandardCharsets.UTF_8);
                        Optional<byte[]> actVal = actualTxn != null ? actualTxn.get(k) : actual.get(k);
                        Optional<byte[]> expVal = expectedTxn != null ? expectedTxn.get(k) : expected.get(k);
                        assertThat(actVal.map(Arrays::toString)).isEqualTo(expVal.map(Arrays::toString));
                    }
                    case SET -> {
                        byte[] k = op.key.getBytes(StandardCharsets.UTF_8);
                        byte[] v = op.value.getBytes(StandardCharsets.UTF_8);
                        if (actualTxn != null) {
                            actualTxn.set(k, v);
                            expectedTxn.set(k, v);
                        } else {
                            actual.set(k, v);
                            expected.set(k, v);
                        }
                    }
                    case DELETE -> {
                        byte[] k = op.key.getBytes(StandardCharsets.UTF_8);
                        boolean actDel = actualTxn != null ? actualTxn.delete(k) : actual.delete(k);
                        boolean expDel = expectedTxn != null ? expectedTxn.delete(k) : expected.delete(k);
                        assertThat(actDel).isEqualTo(expDel);
                    }
                    case SCAN -> {
                        byte[] from = op.from != null ? op.from.getBytes(StandardCharsets.UTF_8) : null;
                        byte[] to = op.to != null ? op.to.getBytes(StandardCharsets.UTF_8) : null;
                        List<Entry> actEntries = new ArrayList<>();
                        Iterator<Entry> it = actualTxn != null ? actualTxn.scan(from, to) : actual.scan(from, to);
                        while (it.hasNext()) {
                            actEntries.add(it.next());
                        }
                        List<Entry> expEntries = expectedTxn != null ? expectedTxn.scan(from, to) : expected.scan(from, to);
                        assertThat(actEntries).isEqualTo(expEntries);
                    }
                    case SAVEPOINT -> {
                        if (actualTxn != null) {
                            actualTxn.savepoint("sp1");
                            expectedTxn.savepoint("sp1");
                        }
                    }
                    case ROLLBACK_TO -> {
                        if (actualTxn != null) {
                            try {
                                actualTxn.rollbackTo("sp1");
                                expectedTxn.rollbackTo("sp1");
                            } catch (IllegalArgumentException ignored) {
                                // Savepoint wasn't set or already cleared
                            }
                        }
                    }
                    case COMMIT -> {
                        if (actualTxn != null) {
                            boolean actualFailed = false;
                            boolean expectedFailed = false;
                            try {
                                actualTxn.commit();
                            } catch (KvException.Conflict e) {
                                actualFailed = true;
                            }
                            try {
                                expectedTxn.commit();
                            } catch (KvException.Conflict e) {
                                expectedFailed = true;
                            }
                            assertThat(actualFailed).isEqualTo(expectedFailed);
                            actualTxn = null;
                            expectedTxn = null;
                        }
                    }
                    case ROLLBACK -> {
                        if (actualTxn != null) {
                            actualTxn.rollback();
                            expectedTxn.rollback();
                            actualTxn = null;
                            expectedTxn = null;
                        }
                    }
                }
            }

            if (actualTxn != null) {
                actualTxn.close();
            }
        }
    }

    private List<Op> generateRandomOps(Random rnd, int count) {
        List<Op> list = new ArrayList<>();
        OpType[] types = OpType.values();
        for (int i = 0; i < count; i++) {
            OpType type = types[rnd.nextInt(types.length)];
            String key = KEY_ALPHABET[rnd.nextInt(KEY_ALPHABET.length)];
            String val = "v_" + rnd.nextInt(100);
            String from = KEY_ALPHABET[rnd.nextInt(KEY_ALPHABET.length)];
            String to = KEY_ALPHABET[rnd.nextInt(KEY_ALPHABET.length)];
            list.add(new Op(type, key, val, from, to));
        }
        return list;
    }

    public enum OpType {
        BEGIN, GET, SET, DELETE, SCAN, SAVEPOINT, ROLLBACK_TO, COMMIT, ROLLBACK
    }

    public record Op(OpType type, String key, String value, String from, String to) { }
}
