
package org.example.storage;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.RandomAccessFile;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class CrashSafeLogTest {

    @TempDir
    Path tempDir;

    @Test
    void recoversAfterPartialWrite() throws Exception {

        Path path = tempDir.resolve("test.log");

        try (CrashSafeLog log = new CrashSafeLog(path)) {
            assertEquals(0, log.append("First"));
            assertEquals(1, log.append("Second"));
        }

        // Simulate a crash during the next record.
        try (RandomAccessFile file =
                new RandomAccessFile(path.toFile(), "rw")) {

            file.seek(file.length());
            file.writeInt(100);
            file.writeLong(2);
            file.writeInt(12345);
            file.write(new byte[]{1, 2, 3});
        }

        // Recovery should remove the incomplete record.
        try (CrashSafeLog recovered = new CrashSafeLog(path)) {
            assertEquals(2, recovered.getNextOffset());
            assertEquals(2, recovered.append("Third"));
        }

        // Verify that recovery remains stable.
        try (CrashSafeLog reopened = new CrashSafeLog(path)) {
            assertEquals(3, reopened.getNextOffset());
        }
    }

    @Test
    void appendReplicaBatchHandlesIdempotencyPartialOverlapAndGaps() throws Exception {
        Path path = tempDir.resolve("replica.log");

        try (CrashSafeLog log = new CrashSafeLog(path)) {
            log.appendReplicaBatch(0, List.of("m0", "m1"));
            assertEquals(2, log.getNextOffset());

            // Full duplicate retry is a no-op.
            log.appendReplicaBatch(0, List.of("m0", "m1"));
            assertEquals(2, log.getNextOffset());

            // Partial overlap appends only missing suffix.
            log.appendReplicaBatch(1, List.of("m1", "m2", "m3"));
            assertEquals(4, log.getNextOffset());
            assertEquals(List.of("m0", "m1", "m2", "m3"), log.readBatch(0, 10));

            // Gap throws ReplicaGapException with expected offset.
            CrashSafeLog.ReplicaGapException gap = assertThrows(
                CrashSafeLog.ReplicaGapException.class,
                () -> log.appendReplicaBatch(6, List.of("m6"))
            );
            assertEquals(4, gap.getExpectedOffset());
            assertEquals(6, gap.getReceivedOffset());
        }
    }

    @Test
    void reconcilesDivergentReplicaTailAndPreservesBatchPrefix() throws Exception {
        Path path = tempDir.resolve("truncate.log");

        try (CrashSafeLog log = new CrashSafeLog(path)) {
            assertEquals(0, log.appendBatch(List.of("a", "b", "c-old")));
            assertEquals(3, log.getNextOffset());

            // Overwriting from offset 1 with a different value at offset 2
            // must truncate the divergent tail while keeping "a" and "b".
            log.appendReplicaBatch(1, List.of("b", "c-new"));
            assertEquals(3, log.getNextOffset());
            assertEquals(List.of("a", "b", "c-new"), log.readBatch(0, 10));
        }

        try (CrashSafeLog reopened = new CrashSafeLog(path)) {
            assertEquals(3, reopened.getNextOffset());
            assertEquals(List.of("a", "b", "c-new"), reopened.readBatch(0, 10));
        }
    }
}
