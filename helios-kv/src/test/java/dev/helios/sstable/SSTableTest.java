package dev.helios.sstable;

import dev.helios.core.HeliosDB;
import dev.helios.compaction.CompactionManager;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;

import static dev.helios.TestSupport.*;

/**
 * Tests for SSTable reference counting, prefix scanning, and concurrent
 * reader safety during compaction.
 *
 * These tests exist because the reference-counting path (retain/release
 * pairing in SSTableReader + release-on-retire in CompactionManager) is the
 * most concurrency-sensitive part of the storage layer — a double-release
 * or retain-after-free has no visible symptom in a single-threaded run and
 * only manifests as a NoSuchFileException or silently wrong data under load.
 * Testing it here, explicitly and in isolation, is the only way to know the
 * pairing is actually correct rather than merely "hasn't blown up yet."
 */
public final class SSTableTest {

    public static void main(String[] args) throws Exception {
        testRetainReleaseBalancePreventsEarlyDelete();
        testRetainAfterFullReleaseTrows();
        testOverReleaseDoesNotCrash();
        testPrefixScanReturnsOnlyMatchingKeys();
        testPrefixScanEmptyResultOnNoMatch();
        testPrefixScanExcludesTombstones();
        testConcurrentReadsDuringCompaction();
        System.out.println("SSTableTest: all assertions passed");
    }

    // -------------------------------------------------------------------------
    // Reference counting unit tests
    // -------------------------------------------------------------------------

    /**
     * Basic retain/release pairing: a file should still exist while there is at
     * least one live retain, and disappear only after the last release.
     */
    private static void testRetainReleaseBalancePreventsEarlyDelete() throws Exception {
        Path dir = Files.createTempDirectory("helios-sstable-refcount-");
        try {
            Path dataFile = dir.resolve("test.sst");
            Files.writeString(dataFile, "placeholder"); // must exist so release() can delete it

            // Construct a minimal SSTable handle (bloom + index don't matter for this test).
            SSTable table = makeDummyTable(dataFile);

            // Initial count = 1. After one retain the count is 2.
            table.retain();
            // First release: count goes to 1 — file must still exist.
            table.release();
            assertTrue(Files.exists(dataFile),
                "file must still exist while a second reference is outstanding");

            // Second release: count goes to 0 — file must be deleted.
            table.release();
            assertTrue(!Files.exists(dataFile),
                "file must be deleted once all references are released");
        } finally {
            deleteRecursive(dir);
        }
    }

    /**
     * retain() on an already-released table (count == 0) must throw
     * IllegalStateException, not silently resurect the reference.
     */
    private static void testRetainAfterFullReleaseTrows() throws Exception {
        Path dir = Files.createTempDirectory("helios-sstable-overretain-");
        try {
            Path dataFile = dir.resolve("test.sst");
            Files.writeString(dataFile, "placeholder");

            SSTable table = makeDummyTable(dataFile);
            table.release(); // count → 0, file deleted

            boolean threw = false;
            try {
                table.retain(); // must throw
            } catch (IllegalStateException e) {
                threw = true;
            }
            assertTrue(threw, "retain() on a fully-released SSTable must throw IllegalStateException");
        } finally {
            deleteRecursive(dir);
        }
    }

    /**
     * Over-releasing (calling release more times than retain) must not crash
     * the JVM — it logs a warning and returns. The count stays at zero, not negative.
     */
    private static void testOverReleaseDoesNotCrash() throws Exception {
        Path dir = Files.createTempDirectory("helios-sstable-overrelease-");
        try {
            Path dataFile = dir.resolve("test.sst");
            Files.writeString(dataFile, "placeholder");

            SSTable table = makeDummyTable(dataFile);
            table.release(); // count → 0, legitimate
            // This should not throw, not crash the JVM:
            table.release(); // over-release
        } finally {
            deleteRecursive(dir);
        }
    }

    // -------------------------------------------------------------------------
    // Prefix scan tests through the full HeliosDB stack
    // -------------------------------------------------------------------------

    /**
     * scan(prefix) must return exactly the keys that start with that prefix,
     * regardless of how many SSTable generations hold those keys.
     */
    private static void testPrefixScanReturnsOnlyMatchingKeys() throws Exception {
        Path dir = Path.of("/tmp/helios-sstable-test-scan-match");
        deleteRecursive(dir);
        // 32KB threshold forces multiple SSTable flushes across the inserts below
        HeliosDB db = new HeliosDB(dir, 32 * 1024);

        for (int i = 0; i < 500; i++) db.put(("user:" + i).getBytes(), ("U" + i).getBytes());
        for (int i = 0; i < 500; i++) db.put(("session:" + i).getBytes(), ("S" + i).getBytes());

        Map<byte[], byte[]> users = db.scan("user:".getBytes());
        for (Map.Entry<byte[], byte[]> e : users.entrySet()) {
            String key = new String(e.getKey());
            assertTrue(key.startsWith("user:"),
                "scan(user:) must only return keys starting with 'user:', got: " + key);
        }
        assertEquals(500, users.size(), "scan(user:) must return exactly 500 entries");

        Map<byte[], byte[]> sessions = db.scan("session:".getBytes());
        assertEquals(500, sessions.size(), "scan(session:) must return exactly 500 entries");

        db.close();
    }

    /**
     * scan() on a prefix that matches nothing must return an empty map, not throw.
     */
    private static void testPrefixScanEmptyResultOnNoMatch() throws Exception {
        Path dir = Path.of("/tmp/helios-sstable-test-scan-empty");
        deleteRecursive(dir);
        HeliosDB db = new HeliosDB(dir, 64 * 1024);

        for (int i = 0; i < 100; i++) db.put(("abc:" + i).getBytes(), ("v").getBytes());

        Map<byte[], byte[]> result = db.scan("xyz:".getBytes());
        assertTrue(result.isEmpty(), "scan on a non-matching prefix must return an empty map");

        db.close();
    }

    /**
     * Deleted keys (tombstones) must not appear in scan results, even when the
     * tombstone and the original write are in different SSTable generations.
     */
    private static void testPrefixScanExcludesTombstones() throws Exception {
        Path dir = Path.of("/tmp/helios-sstable-test-scan-tombstone");
        deleteRecursive(dir);
        HeliosDB db = new HeliosDB(dir, 16 * 1024);

        for (int i = 0; i < 300; i++) db.put(("tag:" + i).getBytes(), ("T" + i).getBytes());
        // delete 50..149 — these span at least one SSTable generation boundary
        for (int i = 50; i < 150; i++) db.delete(("tag:" + i).getBytes());
        // force a flush so the tombstones land in a different SSTable than originals
        for (int i = 300; i < 600; i++) db.put(("tag:" + i).getBytes(), ("T" + i).getBytes());
        Thread.sleep(500); // let background flush settle

        Map<byte[], byte[]> result = db.scan("tag:".getBytes());
        for (int i = 50; i < 150; i++) {
            String key = "tag:" + i;
            for (byte[] k : result.keySet()) {
                assertTrue(!new String(k).equals(key),
                    "deleted key " + key + " must not appear in scan results");
            }
        }
        // non-deleted keys must still be present
        boolean foundTag0 = false;
        for (byte[] k : result.keySet()) {
            if (new String(k).equals("tag:0")) { foundTag0 = true; break; }
        }
        assertTrue(foundTag0, "non-deleted key tag:0 must appear in scan results");

        db.close();
    }

    // -------------------------------------------------------------------------
    // Concurrency: readers must not see NoSuchFileException during compaction
    // -------------------------------------------------------------------------

    /**
     * 10 concurrent reader threads doing point lookups while the compaction
     * manager is actively merging SSTables. If reference counting is broken
     * (retain/release asymmetry in SSTableReader, or CompactionManager deleting
     * a file before all readers have finished), this will throw
     * NoSuchFileException on a reader thread or return wrong data.
     */
    private static void testConcurrentReadsDuringCompaction() throws Exception {
        Path dir = Path.of("/tmp/helios-sstable-test-concurrent");
        deleteRecursive(dir);
        // Small threshold → many SSTables → compaction fires frequently
        HeliosDB db = new HeliosDB(dir, 8 * 1024, CompactionManager.Mode.ADAPTIVE);

        // Write enough to build a healthy SSTable set
        int n = 3000;
        for (int i = 0; i < n; i++) db.put(("ck" + i).getBytes(), ("cv" + i).getBytes());

        AtomicReference<Throwable> failure = new AtomicReference<>();
        int threads = 10;
        int readsPerThread = 500;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch latch = new CountDownLatch(threads);

        for (int t = 0; t < threads; t++) {
            int tid = t;
            pool.submit(() -> {
                try {
                    for (int i = 0; i < readsPerThread; i++) {
                        int key = (tid * readsPerThread + i) % n;
                        byte[] val = db.get(("ck" + key).getBytes());
                        if (val == null) {
                            failure.compareAndSet(null,
                                new AssertionError("get(ck" + key + ") returned null during concurrent compaction"));
                        }
                    }
                } catch (Throwable e) {
                    failure.compareAndSet(null, e);
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await(30, TimeUnit.SECONDS);
        pool.shutdown();
        db.close();

        Throwable err = failure.get();
        if (err != null) {
            throw new AssertionError("concurrent read during compaction failed: " + err.getMessage(), err);
        }
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    /**
     * Builds a minimal SSTable handle for ref-counting unit tests.
     * The bloom filter and sparse index are intentionally empty — the tests
     * here only exercise retain/release mechanics, not actual I/O.
     */
    private static SSTable makeDummyTable(Path dataFile) {
        dev.helios.bloom.BloomFilter bloom = new dev.helios.bloom.BloomFilter(1, 0.01);
        SparseIndex index = new SparseIndex();
        return new SSTable(dataFile, bloom, index, 0, System.nanoTime(),
                           new byte[]{0}, new byte[]{(byte)0xFF}, 0);
    }

    private static void deleteRecursive(Path p) throws Exception {
        if (!Files.exists(p)) return;
        Files.walk(p).sorted(Comparator.reverseOrder()).forEach(f -> f.toFile().delete());
    }
}
