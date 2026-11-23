#include <cstdlib>
#include <unistd.h>
#include "cspark/task_backend/native_iterator.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/client_context_state.hpp>
#include <duckdb/parser/parser.hpp>
#include <duckdb/planner/binder.hpp>
#include <filesystem>
#include <iostream>
#include <utility>

namespace {
namespace d=duckdb;
namespace fs=std::filesystem;
using Native=cspark::task_backend::NativeTaskIterator;
void check(bool value,const char *message) { if (!value) throw std::runtime_error(message); }
class Context final : public cspark::TaskContextImpl {
public:
    Context() : TaskContextImpl(3,1,2,9001,0,4,{},std::make_shared<LocalProperties>(),{},{},1) {}
    std::vector<std::shared_ptr<cspark::metrics::source::Source>> get_metrics_sources(const std::string &) const override { throw std::logic_error("not connected in lifecycle fixture"); }
    void register_accumulator(std::shared_ptr<cspark::util::AccumulatorV2Node>) override { throw std::logic_error("not connected in lifecycle fixture"); }
};
struct Directory {
    fs::path path;
    Directory() { auto name=(fs::temp_directory_path()/"cspark-task-iterator-XXXXXX").string();auto p=mkdtemp(name.data());if (!p) throw std::runtime_error("private Task directory");path=p; }
    ~Directory() { std::error_code error;fs::remove_all(path,error); }
};
d::unique_ptr<d::LogicalOperator> bind(d::Connection &connection,const std::string &sql) {
    // Fixture only: production supplies the complete native Task tree.
    d::Parser parser(*connection.context);parser.ParseQuery(sql);
    check(parser.statements.size()==1,"one fixture statement");
    d::unique_ptr<d::LogicalOperator> root;
    connection.context->RunFunctionInTransaction([&] {
        auto binder=d::Binder::CreateBinder(*connection.context);
        auto bound=binder->Bind(*parser.statements[0]);root=std::move(bound.plan);
    });
    return root;
}
const std::string rows="SELECT i::BIGINT AS k, CASE WHEN i%7=0 THEN NULL ELSE repeat('r',1024)||i::VARCHAR END AS v FROM range(9000)t(i) ORDER BY i";
cspark::DuckDBPlan plan(const std::string &sql=rows) { return {[sql](d::Connection &connection) { return bind(connection,sql); }}; }
std::shared_ptr<cspark::DuckDBExecutor> engine(const Directory &directory,const std::string &name) {
    return std::make_shared<cspark::DuckDBExecutor>((directory.path/name).string());
}
template<class F> void closed(F action) {
    bool rejected=false;try { action(); } catch (const std::logic_error &error) { rejected=std::string(error.what()).find("closed before EOF")!=std::string::npos; }
    check(rejected,"early close must not masquerade as EOF");
}
void drain(const Directory &directory) {
    auto executor=engine(directory,"drain");std::weak_ptr<cspark::DuckDBExecutor> weak_engine=executor;
    auto context=std::make_shared<Context>();std::weak_ptr<Context> weak_context=context;
    auto native=Native::open(executor,plan(),context);
    std::shared_ptr<cspark::Iterator<d::DataChunk>> iterator=native;
    std::shared_ptr<d::DataChunk> retained;
    int64_t index=0;
    while (iterator->has_next()) {
        const auto stats=native->stats();
        check(iterator->has_next() && iterator->has_next() && native->stats().rows==stats.rows && native->stats().batches==stats.batches,"repeated has_next never advances or duplicates a native batch");
        auto chunk=iterator->next();if (!retained) retained=chunk;
        for (d::idx_t row=0;row<chunk->size();++row,++index) {
            check(chunk->GetValue(0,row).GetValue<int64_t>()==index,"ordered native batches cover every row exactly once");
            const auto value=chunk->GetValue(1,row);
            check(index%7==0?value.IsNull():!value.IsNull() && value.GetValue<std::string>()==std::string(1024,'r')+std::to_string(index),"native NULL and long string payloads retain their values");
        }
    }
    check(index==9000 && native->stats().rows==9000 && native->stats().batches>1 && !iterator->has_next(),"EOF retains complete statistics");
    bool exhausted=false;try { iterator->next(); } catch (const std::out_of_range &) { exhausted=true; }check(exhausted,"next after EOF rejects");
    check(executor->query("SELECT 42").rows==1,"EOF releases engine before Task completion");
    context->mark_task_completed();native->close();check(!iterator->has_next(),"completion/close after real EOF preserves EOF");
    executor.reset();native.reset();iterator.reset();context.reset();
    check(weak_context.expired() && !weak_engine.expired(),"resource callback has no context cycle and batch retains engine");
    check(retained->GetValue(1,1).GetValue<std::string>()==std::string(1024,'r')+"1","native retained batch outlives Task iterator/context");
    retained.reset();check(weak_engine.expired(),"last native lease releases engine");
}
void termination(const Directory &directory) {
    auto executor=engine(directory,"termination");auto context=std::make_shared<Context>();
    auto native=Native::open(executor,plan(),context);check(native->has_next(),"prefetched batch before early Task completion");
    context->mark_task_completed();closed([&] { native->has_next(); });closed([&] { native->next(); });
    check(executor->query("SELECT 42").rows==1,"Task completion closes a retained partially consumed iterator");
    context=std::make_shared<Context>();native=Native::open(executor,plan(),context);auto first=native->next();
    native->close();native->close();closed([&] { native->has_next(); });context->mark_task_completed();
    check(first && first->GetValue(0,0).GetValue<int64_t>()==0 && executor->query("SELECT 42").rows==1,"explicit close is idempotent and preserves returned native batch");
    context=std::make_shared<Context>();native=Native::open(executor,plan(),context);check(native->has_next(),"abandoned iterator reserves native query");native.reset();
    check(executor->query("SELECT 42").rows==1,"iterator destruction closes before its Task callback fires");context->mark_task_completed();
    context=std::make_shared<Context>();native=Native::open(executor,plan("SELECT 1::BIGINT WHERE false"),context);
    check(!native->has_next() && native->stats().rows==0 && native->stats().batches==0,"empty native Task reaches real EOF without phantom batch");context->mark_task_completed();
}
void resource_creation(const Directory &directory) {
    auto executor=engine(directory,"creation");auto context=std::make_shared<Context>();int binds=0;
    cspark::DuckDBPlan input{[&](d::Connection &connection) { ++binds;return bind(connection,rows); }};
    context->pending_interrupt({},"cancel before creation");
    std::exception_ptr killed;
    try { Native::open(executor,input,context); } catch (const cspark::TaskKilledException &) { killed=std::current_exception(); }
    check(killed && binds==0,"pending interruption refuses before opening native resources");context->mark_task_failed(killed);context->mark_task_completed(killed);
    context=std::make_shared<Context>();killed={};
    cspark::DuckDBPlan racing{[&](d::Connection &connection) {
        check(!context->interruptible(),"native resource initialization is uninterruptible");
        context->pending_interrupt([executor] { executor->request_cancel(); },"cancel during creation");
        ++binds;return bind(connection,rows);
    }};
    try { Native::open(executor,racing,context); } catch (const cspark::TaskKilledException &) { killed=std::current_exception(); }
    bool busy=false;try { executor->query("SELECT 42"); } catch (const std::logic_error &) { busy=true; }
    check(killed && busy && binds==1 && context->interruptible(),"pending kill runs after resource creation and listener registration");
    context->mark_task_failed(killed);context->mark_task_completed(killed);
    check(executor->query("SELECT 42").rows==1,"Task completion closes resource even when factory returned by interruption");
    context=std::make_shared<Context>();bool refused=false;
    try { Native::open(executor,{},context); } catch (const std::invalid_argument &) { refused=true; }
    check(refused && context->interruptible() && executor->query("SELECT 42").rows==1,"builder failure restores interruption state without reserving engine");context->mark_task_completed();
}
void interruption(const Directory &directory) {
    auto executor=engine(directory,"interruption");auto context=std::make_shared<Context>();
    auto native=Native::open(executor,plan(),context);check(native->has_next(),"prepared batch before task interruption");
    context->mark_interrupted("Task cancelled");std::exception_ptr killed;
    try { native->has_next(); } catch (const cspark::TaskKilledException &) { killed=std::current_exception(); }
    check(bool(killed),"Task interruption checked even with a prepared batch");context->mark_task_failed(killed);context->mark_task_completed(killed);
    check(executor->query("SELECT 42").rows==1,"interrupted Task closes unread native execution at completion");
    context=std::make_shared<Context>();native=Native::open(executor,plan(),context);native->next();executor->request_cancel();
    std::exception_ptr failure,repeated;
    try { native->has_next(); } catch (const cspark::Cancelled &) { failure=std::current_exception(); }
    try { native->next(); } catch (const cspark::Cancelled &) { repeated=std::current_exception(); }
    check(failure && repeated==failure,"native fetch failure remains the original exception, never EOF or restart");context->mark_task_failed(failure);context->mark_task_completed(failure);
    check(executor->query("SELECT 42").rows==1,"native cancellation releases engine");
    context=std::make_shared<Context>();int binds=0;
    cspark::DuckDBPlan during_creation{[&](d::Connection &connection) {
        check(!context->interruptible(),"native resource creation is protected until callback registration");++binds;
        context->pending_interrupt([executor] { executor->request_cancel(); },"cancelled during native resource creation");
        return bind(connection,rows);
    }};
    killed={};try { Native::open(executor,during_creation,context); } catch (const cspark::TaskKilledException &) { killed=std::current_exception(); }
    check(killed && binds==1 && context->interruptible(),"pending interruption delivered only after resource creation completes");
    context->mark_task_failed(killed);context->mark_task_completed(killed);
    check(executor->query("SELECT 42").rows==1,"cancelled factory still registered its native resource for cleanup");
}
class EndFailure final : public d::ClientContextState {
public:
    bool armed=false;
    void QueryEnd(d::ClientContext &,d::optional_ptr<d::ErrorData>) override { if (std::exchange(armed,false)) throw std::runtime_error("native iterator close error"); }
};
void close_error(const Directory &directory) {
    auto executor=engine(directory,"close-error");auto context=std::make_shared<Context>();d::shared_ptr<EndFailure> hook;
    cspark::DuckDBPlan with_hook{[&](d::Connection &connection) {
        hook=connection.context->registered_state->GetOrCreate<EndFailure>("native-iterator-close");return bind(connection,rows);
    }};
    auto native=Native::open(executor,with_hook,context);native->next();hook->armed=true;
    const auto original=std::make_exception_ptr(std::runtime_error("Task body error"));context->mark_task_failed(original);
    bool retained=false;
    try { context->mark_task_completed(original); } catch (const cspark::util::TaskCompletionListenerException &error) {
        retained=error.previous_error()==original && error.listener_errors().size()==1;
        try { std::rethrow_exception(error.listener_errors()[0].error); } catch (const cspark::DuckDBQueryError &close) {
            retained=retained && close.phase()==cspark::DuckDBQueryPhase::Execute && std::string(close.what())=="native iterator close error";
        }
    }
    check(retained && executor->query("SELECT 42").rows==1,"Task cleanup reports native close error while retaining original Task failure");
    closed([&] { native->next(); });
    context=std::make_shared<Context>();native=Native::open(executor,with_hook,context);
    check(native->has_next(),"abandoned iterator opens native execution");hook->armed=true;native.reset();
    retained=false;
    try { context->mark_task_completed(); } catch (const cspark::util::TaskCompletionListenerException &error) {
        retained=!error.previous_error() && error.listener_errors().size()==1;
        try { std::rethrow_exception(error.listener_errors()[0].error); } catch (const cspark::DuckDBQueryError &close) {
            retained=retained && std::string(close.what())=="native iterator close error";
        }
    }
    check(retained && executor->query("SELECT 42").rows==1,"destructor cleanup defers its error to Task completion rather than silently losing it");
    context->mark_task_completed();
}
} // namespace
int main() {
    try { Directory directory;drain(directory);termination(directory);resource_creation(directory);interruption(directory);close_error(directory);std::cout<<"Native Task Iterator lifecycle passed\n";return 0; }
    catch (const std::exception &error) { std::cerr<<error.what()<<'\n';return 1; }
}
