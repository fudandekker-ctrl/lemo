package org.cspark.hudi;

import net.bytebuddy.agent.builder.AgentBuilder;
import net.bytebuddy.asm.Advice;
import static net.bytebuddy.matcher.ElementMatchers.named;
import java.lang.instrument.Instrumentation;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Properties;

/** Test-only agent. Pause before a journal update; never injected by normal CLI. */
public final class Probe {
    private static String wanted;
    private static Path marker;
    public static void premain(String arguments, Instrumentation instrumentation) {
        int separator = arguments.indexOf(':');
        wanted = arguments.substring(0, separator); marker = Path.of(arguments.substring(separator + 1));
        new AgentBuilder.Default().type(named("org.cspark.hudi.Main"))
            .transform((builder, type, loader, module, domain) -> builder.visit(Advice.to(Pause.class).on(named("save"))))
            .installOn(instrumentation);
        new AgentBuilder.Default().type(named("org.apache.hudi.io.HoodieCreateHandle"))
            .transform((builder, type, loader, module, domain) -> builder.visit(Advice.to(AfterWrite.class).on(named("doWrite"))))
            .installOn(instrumentation);
        new AgentBuilder.Default().type(named("org.apache.hudi.table.HoodieJavaCopyOnWriteTable"))
            .transform((builder, type, loader, module, domain) -> builder.visit(Advice.to(AfterSchedule.class).on(named("scheduleRollback"))))
            .installOn(instrumentation);
    }
    public static void check(Properties record) throws Exception {
        boolean hit = wanted.equals("committed") && "committed".equals(record.getProperty("state"));
        hit |= wanted.equals("rolledback") && "prepared".equals(record.getProperty("state")) && !record.getProperty("previous", "").isEmpty();
        hit |= wanted.equals("native-receipt") && record.containsKey("rows") && record.containsKey("id");
        if (!hit) return;
        pause(record.toString());
    }
    public static void afterSchedule() throws Exception {
        if (wanted.equals("rollback-planned")) pause("native rollback scheduled");
    }
    public static void pause(String evidence) throws Exception {
        long pid = ProcessHandle.current().pid();
        Path temporary = marker.resolveSibling(marker.getFileName() + "." + pid + ".tmp");
        Files.writeString(temporary, pid + "\n" + evidence);
        // Readers use marker existence as the pause handshake, including its PID.
        Files.move(temporary, marker, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        while (!Files.exists(Path.of(marker + ".continue"))) Thread.sleep(10);
    }
    public static void afterWrite() throws Exception { if (wanted.equals("native-write")) pause("native file writing"); }
    public static final class AfterWrite {
        @Advice.OnMethodExit
        public static void exit() throws Exception { Probe.afterWrite(); }
    }
    public static final class Pause {
        @Advice.OnMethodEnter
        public static void enter(@Advice.Argument(1) Properties record) throws Exception { Probe.check(record); }
    }
    public static final class AfterSchedule {
        @Advice.OnMethodExit
        public static void exit() throws Exception { Probe.afterSchedule(); }
    }
}
