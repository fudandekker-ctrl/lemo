package org.cspark.hudi;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.hudi.client.HoodieJavaWriteClient;
import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.client.common.HoodieJavaEngineContext;
import org.apache.hudi.common.engine.EngineType;
import org.apache.hudi.common.model.HoodieAvroRecord;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.OverwriteWithLatestAvroPayload;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.TableSchemaResolver;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.view.HoodieTableFileSystemView;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.storage.hadoop.HadoopStorageConfiguration;
import org.apache.parquet.avro.AvroParquetReader;
import org.apache.parquet.avro.AvroSchemaConverter;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.util.HadoopInputFile;

import java.io.*;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.MessageDigest;
import java.util.*;
import java.util.stream.Collectors;

/** Restricted local COW adapter. Native Hudi owns files, timeline and rollback. */
public final class Main {
    static final Configuration CONF = new Configuration();
    private static final String OP = "cspark.operation", REQUEST = "cspark.request.sha256";
    static void require(boolean ok, String message) {
        if (!ok) throw new IllegalArgumentException(message);
    }
    static Path path(String value) { return Path.of(value).toAbsolutePath().normalize(); }
    static HadoopStorageConfiguration storage() { return new HadoopStorageConfiguration(CONF); }
    private static String sha(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }
    static String sha(Path file) throws Exception {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        try (InputStream in = Files.newInputStream(file)) {
            byte[] bytes = new byte[65536]; int n;
            while ((n = in.read(bytes)) != -1) digest.update(bytes, 0, n);
        }
        return HexFormat.of().formatHex(digest.digest());
    }
    static void directories(Path dir) throws Exception {
        if (Files.isDirectory(dir)) return;
        directories(dir.getParent());
        try { Files.createDirectory(dir); } catch (FileAlreadyExistsException exists) { require(Files.isDirectory(dir), "directory path occupied"); }
        try (FileChannel parent = FileChannel.open(dir.getParent(), StandardOpenOption.READ)) { parent.force(true); }
    }
    static void durable(Path file, byte[] bytes) throws Exception {
        directories(file.getParent());
        Path temp = Files.createTempFile(file.getParent(), ".cspark-", ".tmp");
        try {
            try (FileChannel out = FileChannel.open(temp, StandardOpenOption.WRITE)) {
                java.nio.ByteBuffer buffer = java.nio.ByteBuffer.wrap(bytes);
                while (buffer.hasRemaining()) out.write(buffer);
                out.force(true);
            }
            Files.move(temp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            try (FileChannel dir = FileChannel.open(file.getParent(), StandardOpenOption.READ)) { dir.force(true); }
        } finally { Files.deleteIfExists(temp); }
    }
    static Properties load(Path file) throws Exception {
        Properties p = new Properties();
        try (InputStream in = Files.newInputStream(file)) { p.load(in); }
        require("1".equals(p.getProperty("version")), "unsupported adapter record version");
        return p;
    }
    static void save(Path file, Properties p) throws Exception {
        p.setProperty("version", "1");
        ByteArrayOutputStream out = new ByteArrayOutputStream(); p.store(out, "cspark Hudi COW prototype");
        durable(file, out.toByteArray());
    }
    static HoodieTableMetaClient meta(Path table) {
        HoodieTableMetaClient m = HoodieTableMetaClient.builder().setConf(storage()).setBasePath(table.toString()).build();
        require(m.getTableType() == HoodieTableType.COPY_ON_WRITE, "only COW supported");
        require("8".equals(m.getTableConfig().getProps().getProperty("hoodie.table.version")), "only Hudi table version 8 supported; automatic upgrade forbidden");
        require(m.getTableConfig().getPartitionFields().map(x -> x.length == 0 || (x.length == 1 && x[0].isEmpty())).orElse(true), "partitioned tables unsupported");
        require(!m.getTableConfig().getProps().containsKey("hoodie.bootstrap.base.path"), "bootstrap tables unsupported");
        require(!Boolean.parseBoolean(m.getTableConfig().getProps().getProperty("hoodie.datasource.write.drop.partition.columns", "false")), "dropped partition columns unsupported");
        return m;
    }
    private static Schema scalar(Schema schema) {
        if (schema.getType() == Schema.Type.UNION) {
            List<Schema> types = schema.getTypes().stream().filter(s -> s.getType() != Schema.Type.NULL).collect(Collectors.toList());
            require(schema.getTypes().size() == 2 && types.size() == 1, "only nullable scalar unions supported");
            return types.get(0);
        }
        return schema;
    }
    static int kind(Schema s) {
        s = scalar(s);
        require(s.getLogicalType() == null || "date".equals(s.getLogicalType().getName()), "logical type unsupported");
        if (s.getLogicalType() != null) return 4;
        switch (s.getType()) {
            case LONG: return 0;
            case INT: return 5;
            case BOOLEAN: return 2;
            case STRING: return 3;
            default: throw new IllegalArgumentException("unsupported scalar " + s);
        }
    }
    private static void validate(Schema schema) {
        require(schema.getType() == Schema.Type.RECORD && !schema.getFields().isEmpty() && schema.getFields().size() <= 1000, "invalid record schema");
        for (Schema.Field f : schema.getFields()) {
            require(f.name().matches("[A-Za-z][A-Za-z0-9_]*") && !f.name().startsWith("_hoodie"), "unsupported field name"); kind(f.schema());
        }
    }
    private static String quote(String s) { return "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\""; }
    private static String schemaWire(Schema s) {
        StringBuilder b = new StringBuilder().append(s.getFields().size());
        int id = 0;
        for (Schema.Field f : s.getFields()) b.append(' ').append(++id).append(' ').append(quote(f.name())).append(' ').append(kind(f.schema())).append(" 0 0 ").append(f.schema().isNullable() ? 1 : 0);
        return b.toString();
    }
    private static void create(Path table, Path schemaFile, String key) throws Exception {
        require(!Files.exists(table), "table already exists");
        Schema s = new Schema.Parser().parse(Files.readString(schemaFile)); validate(s);
        require(s.getField(key) != null, "record key absent");
        HoodieTableMetaClient.newTableBuilder().setTableType(HoodieTableType.COPY_ON_WRITE).setTableName(table.getFileName().toString())
            .setRecordKeyFields(key).setPartitionFields("").setPayloadClassName(OverwriteWithLatestAvroPayload.class.getName())
            .setTableCreateSchema(s.toString()).initTable(storage(), table.toString());
    }
    private static Schema schema(HoodieTableMetaClient m) throws Exception {
        Schema s = new TableSchemaResolver(m).getTableAvroSchema(false); validate(s); return s;
    }
    private static Schema physicalSchema(Path file, Schema user) throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(HadoopInputFile.fromPath(new org.apache.hadoop.fs.Path(file.toUri()), CONF))) {
            Schema physical = new AvroSchemaConverter().convert(reader.getFooter().getFileMetaData().getSchema());
            Set<String> metadata = Set.of("_hoodie_commit_time", "_hoodie_commit_seqno", "_hoodie_record_key", "_hoodie_partition_path", "_hoodie_file_name");
            for (Schema.Field field : physical.getFields()) {
                if (user.getField(field.name()) != null) {
                    require(kind(field.schema()) == kind(user.getField(field.name()).schema()), "physical user type mismatch");
                } else require(metadata.contains(field.name()) && kind(field.schema()) == 3, "unsupported physical metadata column");
            }
            for (Schema.Field field : user.getFields()) require(physical.getField(field.name()) != null, "physical user column missing");
            return physical;
        }
    }
    // Metadata-only: never enumerate base files or fall back to Parquet footers.
    private static void describe(Path table, Path output) throws Exception {
        String wire;
        try {
            String before = sha(table.resolve(".hoodie/hoodie.properties"));
            HoodieTableMetaClient m = meta(table);
            require(m.getActiveTimeline().filterInflightsAndRequested().empty(), "pending actions unsupported for metadata description");
            HoodieTimeline timeline = m.getActiveTimeline().getCommitsTimeline().filterCompletedInstants();
            Option<HoodieInstant> last = timeline.lastInstant();
            String schemaText;
            if (last.isPresent()) {
                schemaText = timeline.readCommitMetadata(last.get()).getMetadata("schema");
                require(schemaText != null && !schemaText.isEmpty(), "commit has no Schema metadata; data-file fallback forbidden");
            } else {
                schemaText = m.getTableConfig().getTableCreateSchema().map(Schema::toString).orElse("");
                require(!schemaText.isEmpty(), "table has no creation Schema");
            }
            Schema s = new Schema.Parser().parse(schemaText); validate(s);
            require(before.equals(sha(table.resolve(".hoodie/hoodie.properties"))), "configuration changed while describing table");
            String instant = last.map(HoodieInstant::requestedTime).orElse("empty");
            // Hudi has no native column IDs in this supported Avro representation.
            // IDs are schema-local; the definition token binds their interpretation.
            String identity = table.toString() + "#config=" + before;
            String definition = identity + "#instant=" + instant + "#schema=" + sha(s.toString().getBytes(StandardCharsets.UTF_8));
            wire = "CSPARK_HUDI_METADATA 1 " + quote(identity) + " " + quote(definition) + " " + schemaWire(s) + "\n";
        } catch (IllegalArgumentException e) {
            wire = "CSPARK_HUDI_METADATA_ERROR 6 " + quote(e.getMessage()) + "\n";
        } catch (Exception e) {
            wire = "CSPARK_HUDI_METADATA_ERROR 4 " + quote(e.toString()) + "\n";
        }
        Files.writeString(output, wire, StandardCharsets.UTF_8, StandardOpenOption.CREATE_NEW);
    }
    private static void read(Path table, Path receipt) throws Exception {
        Properties p;
        if (Files.exists(receipt)) {
            p = load(receipt); require(table.toString().equals(p.getProperty("table")), "read identity mismatch");
            require(sha(table.resolve(".hoodie/hoodie.properties")).equals(p.getProperty("table.config.sha")), "table configuration changed");
        } else {
            HoodieTableMetaClient m = meta(table);
            require(m.getActiveTimeline().filterInflightsAndRequested().empty(), "pending actions unsupported for fixed read");
            HoodieTimeline timeline = m.getActiveTimeline().getCommitsTimeline().filterCompletedInstants();
            Option<HoodieInstant> last = timeline.lastInstant();
            Schema s = last.isPresent() ? new TableSchemaResolver(m).getTableAvroSchema(last.get(), false) : schema(m);
            validate(s);
            p = new Properties(); p.setProperty("table", table.toString()); p.setProperty("schema", s.toString());
            p.setProperty("table.config.sha", sha(table.resolve(".hoodie/hoodie.properties")));
            p.setProperty("instant", last.map(HoodieInstant::requestedTime).orElse(""));
            List<String> files = new ArrayList<>();
            if (last.isPresent()) {
                try (HoodieTableFileSystemView view = HoodieTableFileSystemView.fileListingBasedFileSystemView(new HoodieJavaEngineContext(storage()), m, timeline)) {
                    view.getLatestBaseFilesBeforeOrOn("", last.get().requestedTime()).forEach(f -> files.add(f.getPath()));
                }
            }
            Collections.sort(files); require(files.size() <= 10000, "too many files");
            p.setProperty("count", Integer.toString(files.size()));
            p.setProperty("read.mode", "direct");
            String physical = files.isEmpty() ? schemaWire(s) : null;
            for (int i = 0; i < files.size(); ++i) {
                Path f = local(files.get(i));
                require(f.startsWith(table) && f.toString().endsWith(".parquet"), "external/non-Parquet file unsupported");
                p.setProperty("file." + i, f.toString()); p.setProperty("sha." + i, sha(f));
                String current = schemaWire(physicalSchema(f, s));
                require(physical == null || physical.equals(current), "mixed physical schemas unsupported"); physical = current;
            }
            p.setProperty("physical.schema.wire", physical);
            save(receipt, p);
        }
        boolean direct = "direct".equals(p.getProperty("read.mode"));
        Schema user = new Schema.Parser().parse(p.getProperty("schema")); validate(user);
        StringBuilder wire = new StringBuilder("CSPARK_HUDI_READ " + (direct ? "2" : "1") + "\n").append(schemaWire(user));
        if (direct) wire.append('\n').append(p.getProperty("physical.schema.wire"));
        int count = Integer.parseInt(p.getProperty("count")); require(count >= 0 && count <= 10000, "invalid read record count"); wire.append('\n').append(count);
        for (int i = 0; i < count; ++i) {
            Path f = path(p.getProperty("file." + i)); require(sha(f).equals(p.getProperty("sha." + i)), "fixed read file changed or unavailable");
            if (direct) {
                require(schemaWire(physicalSchema(f, user)).equals(p.getProperty("physical.schema.wire")), "fixed physical schema changed");
                wire.append(' ').append(quote(f.toString()));
            } else {
                // Read existing v1 receipts without regenerating their projected data.
                Path projected = path(p.getProperty("scan." + i)); require(sha(projected).equals(p.getProperty("scan.sha." + i)), "prepared scan changed");
                wire.append(' ').append(quote(projected.toString()));
            }
        }
        durable(Path.of(receipt + ".wire"), wire.append('\n').toString().getBytes(StandardCharsets.UTF_8));
        System.out.println("instant=" + p.getProperty("instant"));
    }
    private static Path local(String uri) {
        return uri.startsWith("file:") ? Path.of(java.net.URI.create(uri)).toAbsolutePath().normalize() : path(uri);
    }
    static HoodieWriteConfig config(Path table, Schema s) {
        Properties p = new Properties();
        p.setProperty("hoodie.metadata.enable", "false");
        p.setProperty("hoodie.clean.automatic", "false"); p.setProperty("hoodie.archive.automatic", "false");
        p.setProperty("hoodie.compact.inline", "false"); p.setProperty("hoodie.clustering.inline", "false");
        p.setProperty("hoodie.embed.timeline.server", "false");
        p.setProperty("hoodie.datasource.write.keygenerator.class", "org.apache.hudi.keygen.NonpartitionedKeyGenerator");
        p.setProperty("hoodie.datasource.write.recordkey.field", meta(table).getTableConfig().getRecordKeyFieldProp());
        p.setProperty("hoodie.index.type", "BLOOM"); p.setProperty("hoodie.allow.empty.commit", "true");
        return HoodieWriteConfig.newBuilder().withEngineType(EngineType.JAVA).withPath(table.toString()).forTable(table.getFileName().toString())
            .withSchema(s.toString()).withAutoCommit(false).withProps(p).build();
    }
    private static String resolve(HoodieTableMetaClient m, Properties p) throws Exception {
        for (String name : List.of("instant", "previous")) {
            String times = p.getProperty(name, "");
            for (String time : times.split(",")) {
                if (time.isEmpty()) continue;
                HoodieTimeline active = m.reloadActiveTimeline().getCommitsTimeline().filterCompletedInstants();
                List<HoodieInstant> found = active.getInstantsAsStream().filter(i -> i.requestedTime().equals(time) && i.getAction().equals("commit")).collect(Collectors.toList());
                HoodieTimeline evidence = active;
                if (found.isEmpty()) {
                    org.apache.hudi.common.table.timeline.HoodieArchivedTimeline archive = m.getArchivedTimeline(time, false);
                    archive.loadCompletedInstantDetailsInMemory(); evidence = archive;
                    found = archive.getInstantsAsStream().filter(i -> i.isCompleted() && i.requestedTime().equals(time) && i.getAction().equals("commit")).collect(Collectors.toList());
                }
                if (!found.isEmpty()) {
                    Map<String, String> e = evidence.readCommitMetadata(found.get(0)).getExtraMetadata();
                    require(p.getProperty("operation").equals(e.get(OP)) && p.getProperty("request").equals(e.get(REQUEST)), "native commit identity conflict");
                    return time;
                }
            }
        }
        return "";
    }
    private static boolean rolledBack(HoodieTableMetaClient m, String instant) throws Exception {
        HoodieTimeline timeline = m.reloadActiveTimeline().getRollbackTimeline().filterCompletedInstants();
        for (HoodieInstant rollback : timeline.getInstants()) {
            if (timeline.readRollbackMetadata(rollback).getCommitsRollback().contains(instant)) return true;
        }
        return false;
    }
    private static void write(Path table, Path dir, String operation, Path input, boolean resume, boolean abort) throws Exception {
        write(table, dir, operation, input, resume, abort, List.of());
    }
    private static void write(Path table, Path dir, String operation, Path input, boolean resume, boolean abort, List<String> dispatch) throws Exception {
        directories(dir);
        try (FileChannel channel = FileChannel.open(table.resolveSibling(table.getFileName() + ".cspark-writer.lock"), StandardOpenOption.CREATE, StandardOpenOption.WRITE);
             FileLock ignored = channel.tryLock()) {
            require(ignored != null, "adapter writer already active");
            HoodieTableMetaClient m = meta(table); Schema s = schema(m);
            String key = m.getTableConfig().getRecordKeyFieldProp(); require(s.getField(key) != null, "single record key required");
            Path record = dir.resolve("operation.properties"); Properties p;
            if (Files.exists(record)) {
                p = load(record); require(table.toString().equals(p.getProperty("table")), "operation table changed");
                if (operation != null) {
                    require(dispatch.isEmpty() ? !p.containsKey("distributed.binary") : dispatch.get(0).equals(p.getProperty("distributed.binary")) && String.join(",", dispatch.subList(1, dispatch.size())).equals(p.getProperty("distributed.workers")), "distributed request changed");
                    require(operation.equals(p.getProperty("operation")) && input.toString().equals(p.getProperty("input")) && sha(input).equals(p.getProperty("input.sha")), "operation request changed");
                }
            } else {
                require(!resume && !abort && operation != null && operation.matches("[A-Za-z0-9_-]{1,128}"), "operation record missing/invalid");
                require(!Files.exists(table.resolve(".cspark/operations/" + operation + ".properties")), "operation record lost: UNKNOWN; cannot reconstruct as a new write");
                p = new Properties(); p.setProperty("table", table.toString()); p.setProperty("operation", operation);
                p.setProperty("table.config.sha", sha(table.resolve(".hoodie/hoodie.properties")));
                p.setProperty("input", input.toString()); p.setProperty("input.sha", sha(input)); p.setProperty("schema", s.toString());
                p.setProperty("request", sha((table + "\n" + operation + "\n" + p.getProperty("input.sha") + "\n" + s).getBytes(StandardCharsets.UTF_8)));
                p.setProperty("state", "prepared");
                if (!dispatch.isEmpty()) {
                    p.setProperty("distributed.binary", dispatch.get(0));
                    p.setProperty("distributed.workers", String.join(",", dispatch.subList(1, dispatch.size())));
                    p.setProperty("request", sha((p.getProperty("request") + "\ndistributed\n" + dispatch).getBytes(StandardCharsets.UTF_8)));
                }
                save(record, p);
            }
            require(sha(table.resolve(".hoodie/hoodie.properties")).equals(p.getProperty("table.config.sha")), "target table configuration changed");
            // One logical operation has one durable home, even if a caller uses
            // another query directory. Never allow local-directory dedup only.
            require(p.getProperty("operation", "").matches("[A-Za-z0-9_-]{1,128}"), "invalid persisted operation identity");
            Path registration = table.resolve(".cspark/operations/" + p.getProperty("operation") + ".properties");
            if (Files.exists(registration)) {
                require(load(registration).getProperty("directory").equals(dir.toRealPath().toString()), "operation already belongs to another directory");
            } else {
                Properties identity = new Properties(); identity.setProperty("directory", dir.toRealPath().toString()); save(registration, identity);
            }
            String completed = resolve(m, p);
            if (!completed.isEmpty()) { require(!abort, "cannot abort committed operation"); p.setProperty("state", "committed"); save(record, p); System.out.println("committed=" + completed); return; }
            require(!p.getProperty("state").equals("committed"), "recorded commit lacks native evidence: UNKNOWN");
            require(!p.getProperty("state").equals("aborted") || abort, "operation aborted");
            require(s.toString().equals(p.getProperty("schema")), "schema changed");
            if (p.containsKey("distributed.binary")) require(!m.getTableConfig().isMetadataTableAvailable(), "distributed metadata table indexes unsupported");
            try (HoodieJavaWriteClient<OverwriteWithLatestAvroPayload> client = new HoodieJavaWriteClient<>(new HoodieJavaEngineContext(storage()), config(table, s))) {
                String old = p.getProperty("instant", "");
                if (!old.isEmpty()) {
                    require(resume || abort, "unfinished operation: use resume or abort");
                    if (p.containsKey("distributed.binary")) Distributed.seal(dir.resolve(old));
                    if (!rolledBack(m, old)) {
                        boolean pending = m.reloadActiveTimeline().getCommitsTimeline().filterInflightsAndRequested().getInstantsAsStream().anyMatch(i -> i.requestedTime().equals(old));
                        pending |= client.getTableServiceClient().getPendingRollbackInfo(m, old, false).isPresent();
                        require(pending, "native attempt missing: UNKNOWN");
                        require(client.rollback(old) && rolledBack(m, old), "native rollback not confirmed");
                    }
                    p.setProperty("previous", p.getProperty("previous", "") + "," + old); p.remove("instant");
                    p.setProperty("state", "prepared"); save(record, p);
                }
                if (abort) { p.setProperty("state", "aborted"); save(record, p); System.out.println("aborted"); return; }
                input = path(p.getProperty("input")); require(sha(input).equals(p.getProperty("input.sha")), "retained input changed");
                require(m.reloadActiveTimeline().filterInflightsAndRequested().empty(), "other pending native actions unsupported");
                List<HoodieRecord<OverwriteWithLatestAvroPayload>> records = new ArrayList<>();
                try (ParquetReader<GenericRecord> reader = AvroParquetReader.<GenericRecord>builder(new org.apache.hadoop.fs.Path(input.toUri())).withConf(CONF).build()) {
                    GenericRecord row;
                    while ((row = reader.read()) != null) {
                        require(records.size() < 100000, "prototype input exceeds 100000 records");
                        require(row.getSchema().getFields().size() == s.getFields().size(), "input width mismatch");
                        org.apache.avro.generic.GenericData.Record converted = new org.apache.avro.generic.GenericData.Record(s);
                        for (Schema.Field f : s.getFields()) {
                            require(row.getSchema().getField(f.name()) != null && kind(row.getSchema().getField(f.name()).schema()) == kind(f.schema()), "input type/name mismatch");
                            Object value = row.get(f.name()); require(value != null || f.schema().isNullable(), "NULL in required column"); converted.put(f.name(), value);
                        }
                        require(converted.get(key) != null, "NULL record key");
                        records.add(new HoodieAvroRecord<>(new HoodieKey(converted.get(key).toString(), ""), new OverwriteWithLatestAvroPayload(Option.of(converted))));
                    }
                }
                String instant = client.createNewInstantTime(); p.setProperty("instant", instant); p.setProperty("state", "writing"); save(record, p);
                client.startCommitWithTime(instant);
                List<WriteStatus> statuses;
                if (p.containsKey("distributed.binary")) {
                    statuses = Distributed.run(client, table, dir, p, s, input, records.size());
                } else statuses = client.bulkInsert(records, instant);
                require(statuses.stream().noneMatch(w -> w.hasErrors() || w.hasGlobalError()), "native write contains errors");
                p.setProperty("state", "ready"); save(record, p);
                System.out.println("ready=" + instant); System.out.flush();
                String command = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8)).readLine();
                require("commit".equals(command), "explicit commit command required; retain operation and resolve");
                p.setProperty("state", "committing"); save(record, p);
                client.commit(instant, statuses, Option.of(Map.of(OP, p.getProperty("operation"), REQUEST, p.getProperty("request"))));
                require(instant.equals(resolve(meta(table), p)), "commit not confirmed: UNKNOWN");
                p.setProperty("state", "committed"); save(record, p); System.out.println("committed=" + instant);
            }
        }
    }
    public static void main(String[] args) throws Exception {
        require(args.length >= 3, "create/read/write/resume/status/abort TABLE ...");
        if (args[0].startsWith("distributed-")) { Distributed.command(args); return; }
        Path table = args[0].equals("create") ? path(args[1]) : path(args[1]).toRealPath();
        switch (args[0]) {
            case "create": require(args.length == 4, "create TABLE SCHEMA KEY"); create(table, path(args[2]), args[3]); break;
            case "describe": require(args.length == 3, "describe TABLE OUTPUT"); describe(table, path(args[2])); break;
            case "read": require(args.length == 3, "read TABLE RECEIPT"); read(table, path(args[2])); break;
            case "write-distributed": require(args.length >= 7, "write-distributed TABLE OPDIR OP INPUT BINARY WORKERS..."); write(table, path(args[2]), args[3], path(args[4]), false, false, Arrays.asList(args).subList(5, args.length)); break;
            case "write": require(args.length == 5, "write TABLE OPDIR OP INPUT"); write(table, path(args[2]), args[3], path(args[4]), false, false); break;
            case "resume": case "abort": require(args.length == 3, "resume/abort TABLE OPDIR"); write(table, path(args[2]), null, null, args[0].equals("resume"), args[0].equals("abort")); break;
            case "status": {
                Properties p = load(path(args[2]).resolve("operation.properties")); require(table.toString().equals(p.getProperty("table")), "table mismatch");
                HoodieTableMetaClient m = meta(table);
                String result = resolve(m, p);
                String instant = p.getProperty("instant", "");
                System.out.println(!result.isEmpty() ? "committed=" + result :
                    !instant.isEmpty() && rolledBack(m, instant) ? "rolledback=" + instant : "unresolved=" + p.getProperty("state")); break;
            }
            default: throw new IllegalArgumentException("unknown command");
        }
    }
}
