package org.lemo.hudi;

import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;
import java.util.List;
import java.lang.reflect.Method;
import java.lang.reflect.InvocationTargetException;
import org.apache.avro.Schema;
import org.apache.avro.LogicalTypes;

public final class AdapterUnit {
    static void check(boolean value, String message) { if (!value) throw new AssertionError(message); }
    interface Action { void run() throws Exception; }
    static void rejected(Action action) throws Exception {
        try { action.run(); } catch (IllegalArgumentException expected) { return; }
        throw new AssertionError("expected validation rejection");
    }
    static Object invoke(String method, Schema schema) throws Exception {
        Method target = Main.class.getDeclaredMethod(method, Schema.class); target.setAccessible(true);
        try { return target.invoke(null, schema); }
        catch (InvocationTargetException failure) {
            Throwable cause = failure.getCause(); if (cause instanceof Exception) throw (Exception) cause;
            throw failure;
        }
    }
    static Schema record(int fields) {
        Schema value = Schema.createRecord("Orders", null, null, false);
        java.util.ArrayList<Schema.Field> columns = new java.util.ArrayList<>();
        for (int i = 0; i < fields; ++i) columns.add(new Schema.Field("c" + i, Schema.create(Schema.Type.LONG), null, (Object) null));
        value.setFields(columns); return value;
    }
    public static void main(String[] args) throws Exception {
        String scenario = args[0]; Path root = Path.of(args[1]); Files.createDirectories(root);
        switch (scenario) {
        case "scalar":
            check(Main.kind(Schema.create(Schema.Type.LONG)) == 0, "long kind");
            check(Main.kind(Schema.create(Schema.Type.INT)) == 5, "int kind");
            check(Main.kind(Schema.create(Schema.Type.BOOLEAN)) == 2, "boolean kind");
            check(Main.kind(Schema.create(Schema.Type.STRING)) == 3, "string kind");
            check(Main.kind(LogicalTypes.date().addToSchema(Schema.create(Schema.Type.INT))) == 4, "date kind");
            rejected(() -> Main.kind(Schema.create(Schema.Type.DOUBLE)));
            rejected(() -> Main.kind(LogicalTypes.timestampMicros().addToSchema(Schema.create(Schema.Type.LONG))));
            break;
        case "unions":
            check(Main.kind(Schema.createUnion(Schema.create(Schema.Type.NULL), Schema.create(Schema.Type.LONG))) == 0, "nullable union");
            check(Main.kind(Schema.createUnion(Schema.create(Schema.Type.LONG), Schema.create(Schema.Type.NULL))) == 0, "reverse nullable union");
            rejected(() -> Main.kind(Schema.createUnion(Schema.create(Schema.Type.INT), Schema.create(Schema.Type.LONG))));
            rejected(() -> Main.kind(Schema.createUnion(Schema.create(Schema.Type.NULL), Schema.create(Schema.Type.INT), Schema.create(Schema.Type.LONG))));
            rejected(() -> Main.kind(Schema.createArray(Schema.create(Schema.Type.LONG))));
            break;
        case "schema-validation":
            invoke("validate", record(1)); invoke("validate", record(1000));
            rejected(() -> invoke("validate", record(0))); rejected(() -> invoke("validate", record(1001)));
            Schema reserved = Schema.createRecord("Orders", null, null, false);
            reserved.setFields(List.of(new Schema.Field("_hoodie_key", Schema.create(Schema.Type.STRING), null, (Object) null)));
            rejected(() -> invoke("validate", reserved));
            break;
        case "schema-wire":
            Schema value = Schema.createRecord("Orders", null, null, false);
            value.setFields(List.of(new Schema.Field("id", Schema.create(Schema.Type.LONG), null, (Object) null),
                new Schema.Field("name", Schema.createUnion(Schema.create(Schema.Type.NULL), Schema.create(Schema.Type.STRING)), null, Schema.Field.NULL_DEFAULT_VALUE)));
            check(invoke("schemaWire", value).equals("2 1 \"id\" 0 0 0 0 2 \"name\" 3 0 0 1"), "independent schema wire bytes");
            break;
        case "fingerprint":
            Path input = root.resolve("data"); Files.writeString(input, "payload");
            check(Main.sha(input).equals("239f59ed55e737c77147cf55ad0c1b030b6d7ee748a7426952f9b852d5a935e5"), "fixed sha256");
            break;
        case "durable-properties":
            Properties properties = new Properties(); properties.setProperty("quote", "a\"b\\c");
            Path target = root.resolve("nested/properties"); Main.save(target, properties);
            check(Main.load(target).getProperty("quote").equals("a\"b\\c"), "properties preserve values");
            properties.setProperty("quote", "replacement"); Main.save(target, properties);
            check(Main.load(target).getProperty("quote").equals("replacement"), "durable replacement");
            try (var entries = Files.list(target.getParent())) { check(entries.count() == 1, "temporary file cleanup"); }
            break;
        case "seal-absent":
            Path absent = root.resolve("missing"); LegacyWriteFence.seal(absent); check(!Files.exists(absent), "absent epoch stays absent");
            break;
        case "seal-preserve":
            Path epoch = root.resolve("epoch"); Files.createDirectories(epoch); LegacyWriteFence.seal(epoch);
            check(Main.load(epoch.resolve("epoch.properties")).getProperty("active").equals("false"), "missing epoch receipt fenced");
            Properties old = new Properties(); old.setProperty("active", "true"); old.setProperty("operation", "original"); Main.save(epoch.resolve("epoch.properties"), old);
            LegacyWriteFence.seal(epoch); Properties sealed = Main.load(epoch.resolve("epoch.properties"));
            check(sealed.getProperty("active").equals("false") && sealed.getProperty("operation").equals("original"), "fence keeps epoch identity");
            break;
        case "seal-lock":
            Path locked = root.resolve("epoch"); Files.createDirectories(locked);
            Properties active = new Properties(); active.setProperty("active", "true"); Main.save(locked.resolve("epoch.properties"), active);
            try (FileChannel channel = LegacyWriteFence.channel(locked); FileLock lock = channel.lock()) {
                boolean rejected = false;
                try { LegacyWriteFence.seal(locked); } catch (java.nio.channels.OverlappingFileLockException expected) { rejected = true; }
                check(rejected, "active writer must fence seal");
                check(Main.load(locked.resolve("epoch.properties")).getProperty("active").equals("true"), "no false termination receipt");
            }
            LegacyWriteFence.seal(locked); check(Main.load(locked.resolve("epoch.properties")).getProperty("active").equals("false"), "seal retries after writer release");
            break;
        default: throw new AssertionError("unknown scenario " + scenario);
        }
        System.out.println("PASS " + scenario);
    }
}
