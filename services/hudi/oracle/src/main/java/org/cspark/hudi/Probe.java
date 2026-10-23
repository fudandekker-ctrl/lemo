package org.cspark.hudi;

import net.bytebuddy.agent.builder.AgentBuilder;
import net.bytebuddy.asm.Advice;
import static net.bytebuddy.matcher.ElementMatchers.named;
import java.lang.instrument.Instrumentation;
import java.nio.file.Files;
import java.nio.file.Path;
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
        new AgentBuilder.Default().type(named("org.apache.hudi.table.HoodieJavaCopyOnWriteTable"))
            .transform((builder, type, loader, module, domain) -> builder.visit(Advice.to(AfterSchedule.class).on(named("scheduleRollback"))))
            .installOn(instrumentation);
    }
    public static void check(Properties record) throws Exception {
        boolean hit = wanted.equals("committed") && "committed".equals(record.getProperty("state"));
        hit |= wanted.equals("rolledback") && "prepared".equals(record.getProperty("state")) && !record.getProperty("previous", "").isEmpty();
        if (!hit) return;
        pause(record.toString());
    }
    public static void afterSchedule() throws Exception {
        if (wanted.equals("rollback-planned")) pause("native rollback scheduled");
    }
    public static void pause(String evidence) throws Exception {
        Files.writeString(marker, evidence);
        while (!Files.exists(Path.of(marker + ".continue"))) Thread.sleep(10);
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
