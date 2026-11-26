package org.cspark.hudi;

import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Properties;
import static org.cspark.hudi.Main.*;

/** Retained only to fence historical writers before confirmed native rollback. */
final class LegacyWriteFence {
    static FileChannel channel(Path epoch) throws Exception {
        return FileChannel.open(epoch.resolve("writers.lock"), StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
    }
    static void seal(Path epoch) throws Exception {
        if (!Files.exists(epoch)) return; // Crash before epoch creation: no dispatch was possible.
        try (FileChannel channel = channel(epoch); FileLock lock = channel.tryLock()) {
            require(lock != null, "native writers still active: UNKNOWN; retry after they stop");
            // Create even if process died before epoch.properties was published.
            Properties e = Files.exists(epoch.resolve("epoch.properties")) ? load(epoch.resolve("epoch.properties")) : new Properties();
            e.setProperty("active", "false"); save(epoch.resolve("epoch.properties"), e);
        }
    }
}
