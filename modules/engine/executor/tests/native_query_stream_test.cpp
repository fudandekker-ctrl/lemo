#include <cstdlib>
#include "lemo/executor/native_plan.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/client_context_state.hpp>
#include <duckdb/parser/parser.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/common/exception/conversion_exception.hpp>
#include <atomic>
#include <filesystem>
#include <iostream>
#include <unistd.h>
namespace {
namespace d=duckdb;
namespace fs=std::filesystem;
void check(bool value,const char *message) { if (!value) throw std::runtime_error(message); }
struct Directory {
    fs::path path;
    Directory() { auto name=(fs::temp_directory_path()/"lemo-native-stream-XXXXXX").string();auto p=mkdtemp(name.data());if (!p) throw std::runtime_error("private cursor directory");path=p; }
    ~Directory() { std::error_code error;fs::remove_all(path,error); }
};
d::unique_ptr<d::LogicalOperator> bind(d::Connection &connection,const std::string &sql) {
    d::Parser parser(*connection.context);parser.ParseQuery(sql);
    check(parser.statements.size()==1,"fixture has one statement");
    d::unique_ptr<d::LogicalOperator> root;
    connection.context->RunFunctionInTransaction([&] {
        auto binder=d::Binder::CreateBinder(*connection.context);
        auto bound=binder->Bind(*parser.statements[0]);root=std::move(bound.plan);
    });
    return root;
}
lemo::DuckDBPlan plan(const std::string &sql) {
    // SQL is fixture input for the engine adapter only. Production callers
    // supply a fully bound native tree; the adapter never parses Task SQL.
    return {[sql](d::Connection &connection) { return bind(connection,sql); }};
}
const std::string rows="SELECT i::BIGINT AS k, CASE WHEN i%7=0 THEN NULL ELSE repeat('z',1024)||i::VARCHAR END AS v FROM range(9000)t(i) ORDER BY i";
void inspect(const std::shared_ptr<d::DataChunk> &chunk) {
    check(chunk && chunk->size()>1 && chunk->GetValue(0,0).GetValue<int64_t>()==0 && chunk->GetValue(1,0).IsNull() &&
        chunk->GetValue(1,1).GetValue<std::string>()==std::string(1024,'z')+"1","native lease retains long strings and NULL after query close");
}
void leases(const Directory &directory) {
    auto executor=std::make_shared<lemo::DuckDBExecutor>((directory.path/"lease").string());
    std::weak_ptr<lemo::DuckDBExecutor> weak=executor;
    auto stream=lemo::NativeQueryStream::open(executor,plan(rows));auto first=stream->fetch();inspect(first);
    bool busy=false;try { executor->query("SELECT 1"); } catch (const std::logic_error &) { busy=true; }
    check(busy,"owned cursor preserves one active query per executor");
    stream->close();stream->close();check(!stream->fetch(),"closed stream is idempotent and cannot resume");
    check(executor->query("SELECT 42").rows==1,"close aborts rather than drains the unfinished query and releases its guard");inspect(first);
    executor.reset();stream.reset();check(!weak.expired(),"outstanding native batch lease retains its executor");inspect(first);
    first.reset();check(weak.expired(),"last lease releases native owner without a cursor cycle");
}
void drain(const Directory &directory) {
    auto executor=std::make_shared<lemo::DuckDBExecutor>((directory.path/"drain").string());
    auto stream=lemo::NativeQueryStream::open(executor,plan(rows));std::shared_ptr<d::DataChunk> first;int64_t next=0;
    while (auto chunk=stream->fetch()) {
        if (!first) first=chunk;
        check(chunk->ColumnCount()==2, "native stream preserves complete output width");
        for (d::idx_t i=0;i<chunk->size();++i) {
            check(chunk->GetValue(0,i).GetValue<int64_t>()==next, "pull iterator covers ordered native batches once");
            const auto payload=chunk->GetValue(1,i);
            check(next%7==0 ? payload.IsNull() : (!payload.IsNull() && payload.GetValue<std::string>()==std::string(1024,'z')+std::to_string(next)),
                "every native batch row preserves independent long-string/NULL payload");
            ++next;
        }
    }
    check(next==9000 && stream->stats().rows==9000 && stream->stats().batches>1 && !stream->fetch(),"EOF closes query and retains exact output statistics");
    check(executor->query("SELECT 42").rows==1,"EOF releases active query even when an earlier native batch is retained");inspect(first);
    auto empty=lemo::NativeQueryStream::open(executor,plan("SELECT 1::BIGINT WHERE false"));
    check(!empty->fetch() && empty->stats().rows==0 && empty->stats().batches==0,"typed empty stream has no phantom batch");
    { auto abandoned=lemo::NativeQueryStream::open(executor,plan(rows));check(bool(abandoned->fetch()),"abandoned stream starts a real query"); }
    check(executor->query("SELECT 42").rows==1,"cursor destruction releases unfinished native execution");
}
class EndFailure final : public d::ClientContextState {
public:
    std::atomic<bool> armed{false};
    void QueryEnd(d::ClientContext &,d::optional_ptr<d::ErrorData>) override {
        if (armed.exchange(false)) throw std::runtime_error("cursor close diagnostic");
    }
};
void errors(const Directory &directory) {
    auto executor=std::make_shared<lemo::DuckDBExecutor>((directory.path/"errors").string());
    bool refused=false;try { lemo::NativeQueryStream::open({},plan(rows)); } catch (const std::invalid_argument &) { refused=true; }
    check(refused,"pull stream requires explicit owning executor");
    refused=false;try { lemo::NativeQueryStream::open(executor,{}); } catch (const std::invalid_argument &) { refused=true; }
    check(refused,"missing native binder refuses without reserving the connection");
    bool original=false;
    try {
        lemo::NativeQueryStream::open(executor,{[](d::Connection &) -> d::unique_ptr<d::LogicalOperator> { throw d::ConversionException("cursor prepare diagnostic"); }});
    } catch (const lemo::DuckDBQueryError &error) { original=error.phase()==lemo::DuckDBQueryPhase::Prepare && error.type()==DUCKDB_ERROR_CONVERSION; }
    check(original && executor->query("SELECT 42").rows==1,"Prepare error retains its native type and releases guard");
    original=false;
    try {
        auto stream=lemo::NativeQueryStream::open(executor,plan("SELECT CASE WHEN i=7 THEN error('cursor row diagnostic') ELSE i END FROM range(9000)t(i)"));
        while (stream->fetch()) {}
    } catch (const lemo::DuckDBQueryError &error) {
        original=(error.phase()==lemo::DuckDBQueryPhase::Fetch || error.phase()==lemo::DuckDBQueryPhase::Pending) &&
            std::string(error.what()).find("cursor row diagnostic")!=std::string::npos;
    }
    check(original && executor->query("SELECT 42").rows==1,"native execution failure is not a successful EOF");
    auto cancelled=lemo::NativeQueryStream::open(executor,plan(rows));auto batch=cancelled->fetch();executor->request_cancel();
    original=false;try { cancelled->fetch(); } catch (const lemo::Cancelled &) { original=true; }
    check(original && executor->query("SELECT 42").rows==1,"cancellation closes cursor and releases one-query guard");inspect(batch);
    d::shared_ptr<EndFailure> hook;
    lemo::DuckDBPlan with_hook{[&](d::Connection &connection) {
        hook=connection.context->registered_state->GetOrCreate<EndFailure>("lemo-stream-fault");
        return bind(connection,rows);
    }};
    auto closing=lemo::NativeQueryStream::open(executor,with_hook);auto retained=closing->fetch();hook->armed=true;
    original=false;try { closing->close(); } catch (const lemo::DuckDBQueryError &error) {
        original=error.phase()==lemo::DuckDBQueryPhase::Execute && std::string(error.what())=="cursor close diagnostic";
    }
    check(original && executor->query("SELECT 42").rows==1,"explicit close surfaces cleanup failure and remains reusable");inspect(retained);
    original=false;
    try {
        executor->query(with_hook,[&](duckdb_data_chunk) -> bool { hook->armed=true;throw std::runtime_error("primary consumer diagnostic"); });
    } catch (const std::runtime_error &error) { original=std::string(error.what())=="primary consumer diagnostic"; }
    check(original && executor->query("SELECT 42").rows==1,"secondary QueryEnd failure never replaces original consumer failure");
}
} // namespace
int main() {
    try { Directory directory;leases(directory);drain(directory);errors(directory);std::cout<<"Native owned query stream contracts passed\n";return 0; }
    catch (const std::exception &error) { std::cerr<<error.what()<<'\n';return 1; }
}
