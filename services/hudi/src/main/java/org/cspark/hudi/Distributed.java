package org.cspark.hudi;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.client.common.HoodieJavaEngineContext;
import org.apache.hudi.common.engine.TaskContextSupplier;
import org.apache.hudi.common.engine.EngineProperty;
import org.apache.hudi.common.model.*;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.JsonUtils;
import org.apache.hudi.io.HoodieCreateHandle;
import org.apache.hudi.table.HoodieJavaTable;
import org.apache.parquet.avro.AvroParquetReader;
import org.apache.parquet.hadoop.ParquetReader;
import java.nio.channels.*;
import java.nio.file.*;
import java.util.*;
import java.util.function.Supplier;
import static org.cspark.hudi.Main.*;

/** Local shared-filesystem COW writer. Epoch locks fence processes, not RPC replies. */
final class Distributed {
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
    static Properties active(Path epoch) throws Exception {
        Properties e = load(epoch.resolve("epoch.properties"));
        require("true".equals(e.getProperty("active")), "native epoch sealed"); return e;
    }
    static Path task(Path epoch, String id) {
        require(id.matches("q[0-9a-f]+-stage-[0-9]+-task-[0-9]+-attempt-[0-9]+"), "invalid native Attempt identity");
        return epoch.resolve(id + ".properties");
    }
    static void reserve(Path epoch, String id, int task, int attempt) throws Exception {
        try (FileChannel channel = channel(epoch); FileLock lock = channel.lock(0, Long.MAX_VALUE, true)) {
            Properties e = active(epoch); Path file = task(epoch, id);
            try (FileChannel ac = FileChannel.open(epoch.resolve(id + ".lock"), StandardOpenOption.CREATE, StandardOpenOption.WRITE); FileLock attemptLock = ac.tryLock()) {
            require(attemptLock != null, "native Attempt already active");
            require(task >= 0 && task < Integer.parseInt(e.getProperty("tasks")) && attempt >= 0, "native task out of range");
            if (Files.exists(file)) {
                Properties p = load(file);
                require(Integer.toString(task).equals(p.getProperty("task")) && Integer.toString(attempt).equals(p.getProperty("attempt")), "native Attempt changed"); return;
            }
            Properties p = new Properties(); p.setProperty("id", id); p.setProperty("task", Integer.toString(task));
            p.setProperty("attempt", Integer.toString(attempt)); p.setProperty("file.prefix", UUID.randomUUID().toString());
            save(file, p);
            }
        }
    }
    static TaskContextSupplier context(int task, int attempt) {
        return new TaskContextSupplier() {
            public Supplier<Integer> getPartitionIdSupplier() { return () -> task; }
            public Supplier<Integer> getStageIdSupplier() { return () -> 0; }
            public Supplier<Long> getAttemptIdSupplier() { return () -> (long) attempt; }
            public Supplier<Integer> getTaskAttemptNumberSupplier() { return () -> attempt; }
            public Supplier<Integer> getStageAttemptNumberSupplier() { return () -> 0; }
            public Option<String> getProperty(EngineProperty p) { return Option.empty(); }
        };
    }
    static void attempt(Path epoch, String id, Path input) throws Exception {
        task(epoch, id);
        try (FileChannel channel = channel(epoch); FileLock epochLock = channel.lock(0, Long.MAX_VALUE, true);
             FileChannel ac = FileChannel.open(epoch.resolve(id + ".lock"), StandardOpenOption.CREATE, StandardOpenOption.WRITE);
             FileLock attemptLock = ac.tryLock()) {
            require(attemptLock != null, "native Attempt already active");
            Properties e = active(epoch), p = load(task(epoch, id));
            String inputSha = sha(input);
            if (Files.exists(epoch.resolve(id + ".receipt"))) {
                Properties receipt = load(epoch.resolve(id + ".receipt"));
                require(inputSha.equals(receipt.getProperty("input.sha")), "native replay input changed");
                verify(epoch, id, Long.parseLong(receipt.getProperty("rows"))); return;
            }
            // A partial attempt cannot reuse file IDs; scheduler must allocate another Attempt.
            require(!Files.exists(epoch.resolve(id + ".started")), "partial native Attempt requires new Attempt");
            durable(epoch.resolve(id + ".started"), inputSha.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            Path table = path(e.getProperty("table")); Schema schema = new Schema.Parser().parse(e.getProperty("schema"));
            String instant = e.getProperty("instant"), key = meta(table).getTableConfig().getRecordKeyFieldProp();
            var config = config(table, schema);
            HoodieJavaTable<OverwriteWithLatestAvroPayload> nativeTable = HoodieJavaTable.create(config, new HoodieJavaEngineContext(storage()));
            require(nativeTable.getMetaClient().getActiveTimeline().getCommitsTimeline().filterInflights().containsInstant(instant), "native instant not inflight");
            TaskContextSupplier context = context(Integer.parseInt(p.getProperty("task")), Integer.parseInt(p.getProperty("attempt")));
            List<WriteStatus> statuses = new ArrayList<>(); long rows = 0; int files = 0;
            HoodieCreateHandle<OverwriteWithLatestAvroPayload, List<HoodieRecord<OverwriteWithLatestAvroPayload>>, List<HoodieKey>, List<WriteStatus>> handle = null;
            try (ParquetReader<GenericRecord> reader = AvroParquetReader.<GenericRecord>builder(new org.apache.hadoop.fs.Path(input.toUri())).withConf(CONF).build()) {
                GenericRecord row;
                while ((row = reader.read()) != null) {
                    require(++rows <= 100000 && row.getSchema().getFields().size() == schema.getFields().size(), "native input limit/width mismatch");
                    var converted = new org.apache.avro.generic.GenericData.Record(schema);
                    for (Schema.Field f : schema.getFields()) {
                        require(row.getSchema().getField(f.name()) != null && kind(row.getSchema().getField(f.name()).schema()) == kind(f.schema()), "native input type mismatch");
                        Object value = row.get(f.name()); require(value != null || f.schema().isNullable(), "NULL required column"); converted.put(f.name(), value);
                    }
                    require(converted.get(key) != null, "NULL record key");
                    var record = new HoodieAvroRecord<>(new HoodieKey(converted.get(key).toString(), ""), new OverwriteWithLatestAvroPayload(Option.of(converted)));
                    if (handle != null && !handle.canWrite(record)) { statuses.addAll(handle.close()); handle = null; }
                    if (handle == null) handle = new HoodieCreateHandle<>(config, instant, nativeTable, "", p.getProperty("file.prefix") + "-" + files++, context);
                    handle.write(record, schema, config.getProps());
                }
                if (handle != null) { statuses.addAll(handle.close()); handle = null; }
            } finally {
                if (handle != null) handle.close();
            }
            require(statuses.stream().noneMatch(w -> w.hasErrors() || w.hasGlobalError()), "native Attempt errors");
            Properties receipt = new Properties(); receipt.setProperty("id", id); receipt.setProperty("input.sha", inputSha);
            receipt.setProperty("rows", Long.toString(rows)); receipt.setProperty("count", Integer.toString(statuses.size()));
            for (int i = 0; i < statuses.size(); ++i) {
                HoodieWriteStat stat = statuses.get(i).getStat();
                receipt.setProperty("stat." + i, JsonUtils.toString(stat));
                receipt.setProperty("sha." + i, sha(table.resolve(stat.getPath())));
            }
            save(epoch.resolve(id + ".receipt"), receipt);
        }
    }
    static List<WriteStatus> verify(Path epoch, String id, long expectedRows) throws Exception {
        Properties e = load(epoch.resolve("epoch.properties")), p = load(task(epoch, id));
        Properties r = load(epoch.resolve(id + ".receipt"));
        require(id.equals(r.getProperty("id")) && expectedRows == Long.parseLong(r.getProperty("rows")), "native receipt identity/row mismatch");
        Path table = path(e.getProperty("table")); List<WriteStatus> statuses = new ArrayList<>(); long rows = 0;
        int count = Integer.parseInt(r.getProperty("count")); require(count >= 0 && count <= 100000, "invalid native file count");
        for (int i = 0; i < count; ++i) {
            HoodieWriteStat stat = JsonUtils.getObjectMapper().readValue(r.getProperty("stat." + i), HoodieWriteStat.class);
            Path file = table.resolve(stat.getPath()).normalize();
            require(file.getParent().equals(table) && file.getFileName().toString().startsWith(p.getProperty("file.prefix") + "-") &&
                file.getFileName().toString().endsWith("_" + e.getProperty("instant") + ".parquet") &&
                stat.getPartitionPath().isEmpty() && stat.getNumWrites() >= 0 && stat.getNumDeletes() == 0 && stat.getTotalWriteErrors() == 0 &&
                Files.size(file) == stat.getTotalWriteBytes() && sha(file).equals(r.getProperty("sha." + i)), "native stat/file mismatch");
            rows += stat.getNumWrites(); WriteStatus status = new WriteStatus(); status.setStat(stat); statuses.add(status);
        }
        require(rows == expectedRows, "native receipt incomplete"); return statuses;
    }
}
