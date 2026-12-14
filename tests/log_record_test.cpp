#include "gtest_runner.hpp"
#include "log_gate_fixture.hpp"
#include "lemo/common/async_log.hpp"
#include "lemo/common/log_record.hpp"
#include "lemo/common/compilation_diagnostic.hpp"
#include <iostream>
#include <locale>
#include <stdexcept>
#include <thread>
#include <future>
#include <atomic>
#include <fstream>
#include <vector>
#include <csignal>
#include <sys/resource.h>
#include <cstdlib>
#include <exception>

namespace {
struct Grouped : std::numpunct<char> {
    char do_thousands_sep() const override { return ','; }
    std::string do_grouping() const override { return "\3"; }
};
struct ReleasePromise {
    std::promise<void> &promise;
    bool released=false;
    void open() {if(!released){promise.set_value();released=true;}}
    ~ReleasePromise(){open();}
};
struct LogDirectory {
    std::filesystem::path path;
    LogDirectory() {
        auto pattern=(std::filesystem::temp_directory_path()/"lemo-async-log-XXXXXX").string();
        std::vector<char> name(pattern.begin(),pattern.end());name.push_back('\0');
        const auto *created=::mkdtemp(name.data());
        if(!created)throw std::runtime_error("cannot create log fixture directory");
        path=created;
    }
    ~LogDirectory() {
        lemo::drain_logging();
        if(std::uncaught_exceptions() || ::testing::Test::HasFailure()) {
            std::cerr<<"retained log fixture: "<<path<<'\n';return;
        }
        std::error_code error;std::filesystem::remove_all(path,error);
        if(error)ADD_FAILURE()<<"cannot remove log fixture "<<path<<": "<<error.message();
    }
};
struct FileSizeLimit {
    struct rlimit original{};
    using SignalHandler=void (*)(int);
    SignalHandler signal=SIG_ERR;
    bool active=false;
    FileSizeLimit() {
        if(getrlimit(RLIMIT_FSIZE,&original)!=0)throw std::runtime_error("cannot read file-size limit");
        signal=std::signal(SIGXFSZ,SIG_IGN);
        if(signal==SIG_ERR)throw std::runtime_error("cannot ignore SIGXFSZ");
        auto limited=original;limited.rlim_cur=1;
        if(setrlimit(RLIMIT_FSIZE,&limited)!=0) {
            if(std::signal(SIGXFSZ,signal)==SIG_ERR)ADD_FAILURE()<<"cannot restore SIGXFSZ";
            throw std::runtime_error("cannot set file-size limit");
        }
        active=true;
    }
    bool restore() {
        if(!active)return true;
        const bool limit_ok=setrlimit(RLIMIT_FSIZE,&original)==0;
        const bool signal_ok=std::signal(SIGXFSZ,signal)!=SIG_ERR;
        active=!(limit_ok && signal_ok);return !active;
    }
    ~FileSizeLimit(){if(active && !restore())ADD_FAILURE()<<"cannot restore file-size limit/SIGXFSZ";}
};
struct LocaleScope {
    std::locale previous;
    LocaleScope(){std::locale::global(std::locale(previous,new Grouped));}
    ~LocaleScope(){std::locale::global(previous);}
};
struct BrokenSink : std::streambuf {
    std::streamsize xsputn(const char *, std::streamsize) override { throw std::runtime_error("sink unavailable"); }
    int_type overflow(int_type) override { throw std::runtime_error("sink unavailable"); }
};
struct BlockedSink : std::streambuf {
    std::promise<void> entered,release;
    std::shared_future<void> barrier=release.get_future().share();
    bool first=true;
    std::streamsize xsputn(const char *,std::streamsize size) override {
        if(first){first=false;entered.set_value();barrier.wait();}return size;
    }
    int_type overflow(int_type c) override {return c;}
};
struct BufferedSink : std::streambuf {
    std::string &output;
    std::string pending;
    explicit BufferedSink(std::string &value) : output(value) {}
    std::streamsize xsputn(const char *data, std::streamsize size) override {
        pending.append(data,static_cast<size_t>(size));
        while(pending.size()>=64) {output.append(pending,0,64);pending.erase(0,64);}
        return size;
    }
    int sync() override {output+=pending;pending.clear();return 0;}
};
struct CaptureStream {
    std::ostream &stream;
    std::streambuf *previous;
    CaptureStream(std::ostream &value, std::streambuf *buffer) : stream(value), previous(value.rdbuf(buffer)) {}
    ~CaptureStream() { stream.rdbuf(previous); }
};
struct CaptureStderr {
    std::streambuf *previous;
    std::ios::iostate exceptions;
    explicit CaptureStderr(std::streambuf *buffer) : exceptions(std::cerr.exceptions()) {
        std::cerr.exceptions(std::ios::goodbit);
        previous = std::cerr.rdbuf(buffer);
    }
    ~CaptureStderr() {
        lemo::drain_logging();
        std::cerr.exceptions(std::ios::goodbit); std::cerr.clear();
        std::cerr.rdbuf(previous); std::cerr.exceptions(exceptions);
    }
};
void check(bool value) { if (!value) throw std::runtime_error("invalid log encoding"); }
}
void compilation_diagnostic_contracts() {
    using namespace lemo;
    std::vector<std::string> records;
    LogContext context;context.request_id="request-one";
    CompilationDiagnosticScope scope(context,[&](LogRecord record) {records.push_back(record.str());});
    int descriptions=0;
    auto describe=[&] {++descriptions;return std::string("node=Filter");};
    check(diagnose_compilation("success",__FILE__,__LINE__,describe,[]{return 7;})==7);
    check(descriptions==0 && records.empty());
    struct ExactFailure : std::invalid_argument { using std::invalid_argument::invalid_argument; int code=17; };
    try {
        diagnose_compilation("lp.optimize",__FILE__,__LINE__,describe,[&] {
            diagnose_compilation("rule.apply",__FILE__,__LINE__,[]{return std::string("rule=Example batch=Subquery");},[] {
                throw ExactFailure("original reason");
            });
        });
        check(false);
    } catch(const ExactFailure &error) {check(error.code==17 && std::string(error.what())=="original reason");}
    check(records.size()==1 && records[0].find("request-one")!=std::string::npos);
    check(records[0].find("lp.optimize")!=std::string::npos && records[0].find("rule=Example")!=std::string::npos);
    check(records[0].find("source_line")!=std::string::npos);
    try {diagnose_compilation("cancel",__FILE__,__LINE__,describe,[]{throw Cancelled();});check(false);}
    catch(const Cancelled &) {}
    check(records.size()==1);
    {
        CompilationDiagnosticScope broken(context,[](LogRecord){throw std::runtime_error("broken sink");});
        try {diagnose_compilation("broken",__FILE__,__LINE__,describe,[]{throw ExactFailure("kept");});check(false);}
        catch(const ExactFailure &error) {check(std::string(error.what())=="kept");}
    }
    try {diagnose_compilation("bounded",__FILE__,__LINE__,[]{return std::string(20000,'x');},[]{throw ExactFailure("bounded reason");});check(false);}
    catch(const ExactFailure &) {}
    check(records.size()==2 && records.back().size()<11000 && records.back().find("[truncated]")!=std::string::npos);
    try {diagnose_compilation("utf8",__FILE__,__LINE__,[]{return std::string(511,'x')+u8"中文";},[]{throw ExactFailure(std::string(4095,'y')+u8"中文");});check(false);}
    catch(const ExactFailure &) {}
    check(records.size()==3 && records.back().find(std::string(511,'x')+"...[truncated]")!=std::string::npos &&
        records.back().find(std::string(4095,'y')+"...[truncated]")!=std::string::npos &&
        records.back().find("\"context_truncated\":1")!=std::string::npos);
    try {diagnose_compilation("bad-description",__FILE__,__LINE__,[]()->std::string{throw std::runtime_error("bad renderer");},[]{throw ExactFailure("original survives");});check(false);}
    catch(const ExactFailure &error) {check(std::string(error.what())=="original survives");}
    check(records.size()==4 && records.back().find("diagnostic unavailable")!=std::string::npos &&
        records.back().find("\"context_incomplete\":1")!=std::string::npos);
    const auto before_recovery=records.size();
    try {
        diagnose_compilation("recovery-parent",__FILE__,__LINE__,describe,[&] {
            try {diagnose_compilation("first-failure",__FILE__,__LINE__,describe,[]{throw ExactFailure("first");});check(false);}
            catch(const ExactFailure &) {}
            diagnose_compilation("second-failure",__FILE__,__LINE__,describe,[]{throw ExactFailure("second");});
        });
        check(false);
    } catch(const ExactFailure &error) {check(std::string(error.what())=="second");}
    check(records.size()==before_recovery+2);
    struct CopyFailureSink {
        bool *fail;
        explicit CopyFailureSink(bool *value):fail(value) {}
        CopyFailureSink(const CopyFailureSink &other):fail(other.fail) {if(*fail)throw std::bad_alloc();}
        void operator()(LogRecord) const {}
    };
    check(capture_compilation_log_context([]()->LogContext {throw std::bad_alloc();}).request_id.empty());
    bool fail_copy=false;
    CompilationDiagnosticScope::Sink failure_sink=CopyFailureSink(&fail_copy);
    fail_copy=true;
    try {throw ExactFailure("activation original");}
    catch(const ExactFailure &error) {
        record_compilation_failure(context,"request.activate",__FILE__,__LINE__,&error,error.what(),failure_sink);
        check(error.code==17 && std::string(error.what())=="activation original");
    }
    auto independent=std::async(std::launch::async,[]{return CompilationDiagnosticScope::context().request_id;});
    check(independent.get().empty());
    try {diagnose_compilation("nonstandard",__FILE__,__LINE__,describe,[]{throw 42;});check(false);}
    catch(int value) {check(value==42);}
    check(records.size()==7 && records.back().find("non-standard compilation exception")!=std::string::npos);
}

static void queue_contracts() {
    // A blocked sink keeps its in-flight budget, while admission returns
    // immediately. Formatting and failures belong to the writer thread.
    std::promise<void> entered,release;
    auto barrier=release.get_future().share();
    std::atomic<unsigned> completed{0};
    lemo::AsyncLogQueue queue({2,20});
    ReleasePromise release_guard{release};
    check(queue.submit(10,[&]{entered.set_value();barrier.wait();++completed;}));
    check(entered.get_future().wait_for(std::chrono::seconds(5))==std::future_status::ready);
    const bool second_admitted=queue.submit(10,[&]{++completed;});
    const bool rejected=!queue.submit(1,[]{});
    const auto blocked=queue.status();
    release_guard.open();queue.drain();
    check(second_admitted && rejected && blocked.pending_records==2 && blocked.pending_bytes==20);
    check(completed==2 && queue.status().rejected==1 && queue.status().pending_records==0);
    check(queue.submit(1,[]{throw std::runtime_error("sink failed");}));queue.drain();
    check(queue.status().write_failures==1);
    std::atomic<bool> shutdown_drained{false};
    {lemo::AsyncLogQueue closing({1,10});check(closing.submit(1,[&]{shutdown_drained=true;}));}
    check(shutdown_drained);
    std::thread::id encoder;
    lemo::LogRecord lazy("worker","test","INFO","deferred");
    lazy.deferred_field("task",[&]{encoder=std::this_thread::get_id();return "owned";},8);
    auto message=lemo::log_message(std::move(lazy));
    check(queue.submit(message->bytes()>20?1:message->bytes(),[message]{(void)message->text();}));queue.drain();
    check(encoder!=std::this_thread::get_id() && message->text().find("owned")!=std::string::npos);
}

static void file_contracts() {
    // Process output can stall without delaying file diagnostics or their
    // live tail. Release the gate before asserting to keep failure cleanup safe.
    LogDirectory directory;const auto &folder=directory.path;
    const auto file_failures=[] {
        const auto value=lemo::logging_status_json();const std::string key="\"write_failures\":";
        const auto position=value.find(key);
        check(position!=std::string::npos);
        return std::stoull(value.substr(position+key.size()));
    };
    const auto initial_failures=file_failures();
    // Exercise a real open-file write/flush error, then restore the same
    // process limit and require a later record to survive in the same sink.
    FileSizeLimit limit;
    lemo::AsyncLogFile recovering(folder/"recovering.log");
    recovering.append_text(std::string(16384,'x'));lemo::drain_logging();
    const auto failures=file_failures();
    check(limit.restore());
    std::vector<lemo::AsyncLogFile> churn;
    for(unsigned i=0;i<130;++i) {
        churn.emplace_back(folder/("recover-churn-"+std::to_string(i)+".log"));
        churn.back().append_text("healthy");
    }
    lemo::drain_logging();churn.clear();
    recovering.append_text("recovered");lemo::drain_logging();
    {std::ifstream input(folder/"recovering.log");std::string row;bool found=false;
        while(std::getline(input,row))if(row=="recovered")found=true;
        check(found && failures>initial_failures);}
    // Payload aliases disappear immediately; accepted spool writes and
    // retirement remain ordered behind a deliberately stalled file writer.
    const auto spool=folder/"spool",payload=folder/"payload",archive=folder/"archive";
    std::filesystem::create_directory(spool);std::filesystem::create_directory(payload);
    {std::ofstream initial(spool/"events.log");}
    std::filesystem::create_hard_link(spool/"events.log",payload/"events.log");
    lemo::AsyncLogFile archived(spool/"events.log");
    {
        lemo::test::FileLogGate gate(folder/"gate.log");
        check(archived.append_text("one") && archived.append_text("two"));
        check(lemo::retire_log_files({archived},spool,archive));
        std::filesystem::remove_all(payload);
        check(std::filesystem::exists(spool) && !std::filesystem::exists(archive));
        gate.open();lemo::drain_logging();
    }
    {std::ifstream input(archive/"events.log");std::string one,two,extra;
        std::getline(input,one);std::getline(input,two);
        check(one=="one" && two=="two" && !std::getline(input,extra) && !std::filesystem::exists(spool));}
    // A failed archive stays advisory and the diagnostic-only spool is
    // reclaimed. Count the asynchronous failure rather than failing release.
    const auto failed_spool=folder/"failed-spool",bad_archive=folder/"bad-archive";
    std::filesystem::create_directory(failed_spool);
    {std::ofstream blocker(bad_archive);blocker<<"not a directory";}
    lemo::AsyncLogFile failed_archive(failed_spool/"events.log");failed_archive.append_text("kept until archive");
    lemo::drain_logging();
    const auto failed_before=file_failures();
    check(lemo::retire_log_files({failed_archive},failed_spool,bad_archive));lemo::drain_logging();
    check(file_failures()>failed_before && !std::filesystem::exists(failed_spool) && std::filesystem::is_regular_file(bad_archive));
    // Use the production admission bound without reducing its capacity.
    const auto rejected_spool=folder/"rejected-spool";
    std::filesystem::create_directory(rejected_spool);
    lemo::AsyncLogFile rejected_file(rejected_spool/"events.log"),pressure(folder/"pressure.log");
    {
        lemo::test::FileLogGate gate(folder/"pressure-gate.log");
        for(unsigned i=0;i<8191;++i)check(pressure.append_text("pressure"));
        check(!lemo::retire_log_files({rejected_file},rejected_spool));
        check(!std::filesystem::exists(rejected_spool));
        gate.open();lemo::drain_logging();
    }
    // Application logs keep main's rotation boundary on the writer thread.
    lemo::AsyncLogFile rotated(folder/"rotated.log",0,{},16);
    rotated.append_text(std::string(20,'a'));rotated.append_text(std::string(20,'b'));lemo::drain_logging();
    {std::ifstream older(folder/"rotated.log.1"),current(folder/"rotated.log");std::string a,b;
        std::getline(older,a);std::getline(current,b);check(a==std::string(20,'a') && b==std::string(20,'b'));}
    // Optional trace and release archive may target the same destination.
    // Close both buffered streams before copying the canonical log over it.
    const auto mirrored_spool=folder/"mirrored-spool",mirror=folder/"mirror";
    std::filesystem::create_directory(mirrored_spool);std::filesystem::create_directory(mirror);
    lemo::AsyncLogFile canonical(mirrored_spool/"events.log"),exported(mirror/"events.log");
    {lemo::test::FileLogGate gate(folder/"mirror-gate.log");
        canonical.append_text("once");exported.append_text("once");
        check(lemo::retire_log_files({canonical,exported},mirrored_spool,mirror));
        gate.open();lemo::drain_logging();}
    {std::ifstream input(mirror/"events.log");std::string first,extra;
        std::getline(input,first);check(first=="once" && !std::getline(input,extra));}
    BlockedSink blocked_sink;std::ostream blocked_output(&blocked_sink);
    struct DrainProcessSink {
        ReleasePromise release;
        ~DrainProcessSink(){release.open();lemo::drain_logging();}
    } process_sink{{blocked_sink.release}};
    lemo::emit_log(blocked_output,lemo::LogRecord("worker","test","INFO","blocked"));
    check(blocked_sink.entered.get_future().wait_for(std::chrono::seconds(5))==std::future_status::ready);
    lemo::AsyncLogFile file(folder/"events.log",32);
    file.append_text(std::string(80,'x'));
    const auto live=file.tail(32);
    const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(3);
    bool written=false;
    while(std::chrono::steady_clock::now()<deadline) {
        std::ifstream input(folder/"events.log");std::string row;
        if(std::getline(input,row) && row==std::string(80,'x')){written=true;break;}
        std::this_thread::yield();
    }
    process_sink.release.open();lemo::drain_logging();
    check(written && live==std::string(31,'x')+'\n');
    std::vector<lemo::AsyncLogFile> files;
    for(unsigned i=0;i<130;++i) {
        files.emplace_back(folder/(std::to_string(i)+".log"));files.back().append_text("first");
    }
    lemo::drain_logging();files.front().append_text("reopened");lemo::drain_logging();
    std::ifstream reopened(folder/"0.log");std::string first_line,next_line;
    std::getline(reopened,first_line);std::getline(reopened,next_line);
    check(first_line=="first" && next_line=="reopened");
    files.clear();file={};lemo::drain_logging();
}

static void record_contracts() {
    LocaleScope locale;
    lemo::LogRecord record("worker", "test", "ERROR", "attempt_diagnostic");
    record.field("message", std::string("line\n\r\t\"\\\0", 10) + "中文")
        .field("duration_ns", UINT64_MAX).field("query_id", "query");
    const auto text = record.str();
    check(text.find("\"log_version\":1,\"timestamp_ms\":") != std::string::npos);
    check(text.find("\"role\":\"worker\"") != std::string::npos);
    check(text.find("\"query_id\":\"query\"") != std::string::npos);
    check(text.find("\"duration_ns\":18446744073709551615") != std::string::npos);
    check(text.find("line\\u000a\\u000d\\u0009\\\"\\\\\\u0000") != std::string::npos);
    check(text.find("中文") != std::string::npos);
    check(text.find('\n') == std::string::npos && text.find('\0') == std::string::npos);
    check(text.back() == '}' && record.str() == text);
    lemo::LogContext context;context.request_id="request";context.query_id="query";
    context.stage_id=0;context.task_id=0;context.attempt_id=0;
    const auto identified=lemo::LogRecord("master","test","INFO","attempt").context(context).str();
    check(identified.find("\"stage_id\":0")!=std::string::npos &&
        identified.find("\"task_id\":0")!=std::string::npos && identified.find("\"attempt_id\":0")!=std::string::npos);
    check(identified.find("stage_round")==std::string::npos && identified.find("registration")==std::string::npos);
    context.stage_round=7;context.registration="registration-old";
    const auto scoped=lemo::LogRecord("worker","test","INFO","attempt").context(context).str();
    check(scoped.find("\"stage_round\":7")!=std::string::npos && scoped.find("registration-old")!=std::string::npos);
    check(lemo::LogRecord("worker","test","INFO","unrelated").str().find("request_id")==std::string::npos);
}

static void process_contracts() {
    std::ostringstream process;
    {
        CaptureStderr capture(process.rdbuf());
        lemo::log_stderr("master", "coordinator", "WARN", "cleanup_failed", "error\n中文",
            {{"query_id", "query\"id"}});
        lemo::drain_logging();
    }
    check(process.str().find("\"event\":\"cleanup_failed\"") != std::string::npos);
    check(process.str().find("error\\u000a中文") != std::string::npos);
    {
        BrokenSink broken;
        CaptureStderr capture(&broken);
        std::cerr.exceptions(std::ios::badbit | std::ios::failbit);
        lemo::log_stderr("worker", "cleanup", "WARN", "cleanup_failed", "original failure");
        lemo::drain_logging();
    }
}

static void redirect_contracts() {
    std::string redirected;
    {
        BufferedSink stdout_buffer(redirected), stderr_buffer(redirected);
        CaptureStream stdout_capture(std::cout,&stdout_buffer), stderr_capture(std::clog,&stderr_buffer);
        lemo::write_log_line(std::cout,std::string(150,'a'));
        lemo::write_log_line(std::clog,std::string(170,'b'));
        lemo::write_log_line(std::cout,std::string(190,'c'),true);
        std::clog.flush();
    }
    check(redirected==std::string(150,'a')+'\n'+std::string(170,'b')+'\n'+std::string(190,'c')+'\n');
}

static void concurrent_contracts() {
    std::ostringstream combined;
    std::ostream first(combined.rdbuf()), second(combined.rdbuf());
    std::vector<std::future<void>> writers;
    for (unsigned thread = 0; thread < 8; ++thread) writers.push_back(std::async(std::launch::async,[&, thread] {
        for (unsigned row = 0; row < 32; ++row)
            lemo::write_log_line(thread % 2 ? first : second,
                lemo::LogRecord("worker", "test", "INFO", "concurrent")
                    .field("message", std::string(2048, 'x')).field("thread", thread).field("row", row).str());
    }));
    for (auto &writer : writers) writer.get();
    std::istringstream lines(combined.str());std::string line;unsigned count = 0;
    while (std::getline(lines,line)) {
        check(!line.empty() && line.front() == '{' && line.back() == '}');
        check(line.find('{', 1) == std::string::npos);
        check(line.find("\"message\":\"" + std::string(2048, 'x') + "\"") != std::string::npos);
        ++count;
    }
    check(count == 256);
}

TEST(LogRecord, CompilationDiagnostics) {
    EXPECT_NO_THROW(compilation_diagnostic_contracts());
}

TEST(LogRecord, QueueAdmissionDrainAndDeferredEncoding) {
    EXPECT_NO_THROW(queue_contracts());
}

TEST(LogRecord, FileRetentionRecoveryAndIndependentProcessSink) {
    EXPECT_NO_THROW(file_contracts());
}

TEST(LogRecord, RecordFormattingAndAsyncLoggingLifecycle) {
    EXPECT_NO_THROW(record_contracts());
}

TEST(LogRecord, ProcessLogAndBrokenSinkIsolation) {
    EXPECT_NO_THROW(process_contracts());
}

TEST(LogRecord, RedirectedLineOrder) {
    EXPECT_NO_THROW(redirect_contracts());
}

TEST(LogRecord, ConcurrentLineAtomicity) {
    EXPECT_NO_THROW(concurrent_contracts());
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
