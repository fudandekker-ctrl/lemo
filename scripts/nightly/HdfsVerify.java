// Compiled into full-runner.jar, launched with the site's Hadoop client, without Spark.
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdfs.HdfsConfiguration;

public final class HdfsVerify {
    private static void verify(FileSystem fs, String uri, String expected) throws Exception {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        byte[] buffer = new byte[256 * 1024];
        try (InputStream stream = fs.open(new Path(uri))) {
            for (int n; (n = stream.read(buffer)) != -1;) {
                digest.update(buffer, 0, n);
            }
        } catch (IOException e) {
            throw new IOException("HDFS read failed: " + uri, e);
        }
        StringBuilder actual = new StringBuilder(64);
        for (byte b : digest.digest()) {
            actual.append(Character.forDigit((b & 255) >>> 4, 16));
            actual.append(Character.forDigit(b & 15, 16));
        }
        if (!expected.contentEquals(actual)) {
            throw new IOException("HDFS SHA-256 mismatch: " + uri);
        }
    }

    public static void main(String[] args) throws Exception {
        String prefix = args[0];
        int count = Integer.parseInt(args[1]);
        if (!prefix.startsWith("hdfs://") || !prefix.endsWith("/") || count <= 0) {
            throw new IllegalArgumentException("Invalid HDFS verification request");
        }
        BufferedReader input = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        try (FileSystem fs = FileSystem.newInstance(URI.create(prefix), new HdfsConfiguration())) {
            fs.setVerifyChecksum(true);
            List<Callable<Void>> checks = new ArrayList<>();
            for (int i = 0; i < count; ++i) {
                String line = input.readLine();
                if (line == null || !line.matches("[0-9a-f]{64}  .+") || !line.startsWith(prefix, 66)) {
                    throw new IOException("Invalid HDFS checklist entry " + (i + 1));
                }
                checks.add(() -> {
                    verify(fs, line.substring(66), line.substring(0, 64));
                    return null;
                });
            }
            if (input.readLine() != null) {
                throw new IOException("Unexpected extra HDFS checklist entry");
            }
            ExecutorService pool = Executors.newFixedThreadPool(4);
            try {
                // Wait for every stream to close before releasing the shared client.
                for (Future<Void> check : pool.invokeAll(checks)) {
                    check.get();
                }
            } finally {
                pool.shutdownNow();
            }
        }
        System.out.println("HDFS_SHA256_OK " + count);
    }
}
