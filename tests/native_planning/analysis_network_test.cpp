#include "cspark/cli/query_planning.hpp"
#include "cspark/frontend/pg_bridge.h"
#include "cspark/master/query_service.hpp"
#include "cspark/native_planning/analysis.hpp"
#include "cspark/native_planning/query.hpp"
#include "cspark/plan/native_analysis.hpp"
#include "cspark/plan/statement.hpp"
#include "cspark/client/cluster.hpp"
#include "cspark/protocol/result_batch.hpp"
#include "cspark/protocol/read_context.hpp"
#include "cspark/transport/client.hpp"
#include <atomic>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <memory>
#include <poll.h>
#include <set>
#include <sstream>
#include <unistd.h>

namespace {
using namespace cspark;
namespace fs = std::filesystem;
void require(bool condition, const std::string &message) {
    if (!condition) throw std::runtime_error(message);
}
template<class F> void rejects(F action, const char *message) {
    bool rejected = false;
    try { action(); } catch (const std::exception &) { rejected = true; }
    require(rejected, message);
}
Expression observe(uint32_t id, Expression value) {
    BoundExpression expression{ExpressionKind::Scalar, value->type, value->nullable};
    expression.name = "__cspark_native_analysis_expression";
    expression.integer = id; expression.children = {std::move(value)};
    return std::make_shared<const BoundExpression>(std::move(expression));
}
NativeAnalysisRequest request_for_source(const Schema &schema, const SourceSnapshot &snapshot) {
    NativeAnalysisRequest request;
    auto &query = request.query;

    query.native_query_version = 18; query.native_analysis_only = true; query.native_root = 1;
    query.relational = LogicalPlan{};
    TableDefinition definition({}, schema); definition.snapshot = snapshot;
    query.relational->relations = {{1, "orders", "s1", definition}};
    NativeQueryBlock block;
    block.inputs = {{1, 0, "s1", schema}};
    block.joins = {{1, 0, 0, NativeJoinKind::Inner, {}}}; block.join_root = 1;
    const auto value = bind_column(1, "s1", schema, "amount");
    block.projections = {{"amount", observe(41, value)}, {"constant", observe(77, integer_expression(7))}};
    block.output_schema = {{1, "amount", {}, true}, {2, "constant", {}, false}};
    query.native_blocks = {block};
    return request;
}
std::set<std::string> files_under(const fs::path &root) {
    std::set<std::string> result;
    for (const auto &entry : fs::recursive_directory_iterator(root))
        result.insert(fs::relative(entry.path(), root).string());
    return result;
}
void check_no_execution(ClusterClient &client, const fs::path &root,
                        const std::set<std::string> &initial_files) {
    require(client.diagnostics().find("CSPARK_QUERIES 1 0") != std::string::npos,
            "native Describe admitted a Query");
    require(files_under(root) == initial_files, "native Describe created query/WAL/Stage artifacts");
    for (const auto &entry : fs::recursive_directory_iterator(root))
        if (entry.path().filename() == "scheduling.log")
            require(fs::file_size(entry.path()) == 0, "native Describe entered FIFO scheduling");
}
NativeAnalysisResult describe_response(const std::string &response,const std::string &phase,const fs::path &root) {
    // Retain the actual RPC response before decoding so a server-side binding
    // refusal is reported as its SQLSTATE/reason, not an analysis magic error.
    std::ofstream evidence(root / (phase + ".response"),std::ios::binary);
    evidence.write(response.data(),static_cast<std::streamsize>(response.size()));evidence.close();
    try {return decode_native_analysis_result(response);}
    catch(const std::exception &error){throw std::runtime_error("native Describe ["+phase+"] response decoding: "+error.what());}
}
template<class F> void rejected_rpc(F action) {
    rejects(action,"malformed/purpose-confused typed RPC was accepted");
}
template<class F> void sqlstate(F action,const char *state,const char *message) {
    try {action();}
    catch(const ResultFetchError &error) {require(error.sqlstate==state,message);return;}
    throw std::runtime_error(message);
}
using Handle = std::unique_ptr<void, decltype(&cspark_pg_rpc_free)>;
int completed(void *handle, const char **response, CsparkPgError &error) {
    pollfd ready{cspark_pg_rpc_wait_fd(handle), POLLIN, 0};
    require(ready.fd >= 0 && ::poll(&ready, 1, 10000) == 1 && (ready.revents & POLLIN),
            "native Describe did not notify completion");
    return cspark_pg_rpc_poll(handle, response, &error);
}
void run(const fs::path &root) {
    const Schema schema{{1, "user_id", {}, true}, {2, "amount", {}, true}};
    const SourceSnapshot snapshot{"orders-table", 4, "metadata-4", 9};
    const auto absent = root / "never-read.parquet";
    TableDefinition table({absent}, schema); table.snapshot = snapshot;
    const TableCatalog fixed{{"orders", table}};
    const auto request = request_for_source(schema, snapshot);
    const auto wire = encode_native_analysis(request);
    std::atomic<unsigned> lowered{0}, written{0}, described{0}, contexts{0};
    ClusterQueryService service({"127.0.0.1", 0}, "127.0.0.1", root / "master",
        {}, 5000,
        [&](const NativeQuery &, uint32_t, const std::string &,const cspark::PlanningCheck &) -> ExecutionPlan {
            ++lowered; throw std::runtime_error("Describe reached executable plan resolver");
        }, {},
        [&](const std::vector<std::string> &names, const std::string &principal) {
            ++contexts;
            if (principal != "reader") throw ClusterQueryError("42501", "source not authorized");
            require(names == std::vector<std::string>{"orders"}, "source context identity changed");
            return std::vector<SourceBinding>{source_binding("orders", table)};
        }, {},
        [&](const StatementPlan &, uint32_t, const std::string &, const std::string &, bool, const PlanningCheck &) -> PreparedClusterWrite {
            ++written; throw std::runtime_error("Describe reached write resolver");
        },
        [&](const NativeAnalysisRequest &input, const std::string &principal) {
            ++described;
            if (principal != "reader") throw ClusterQueryError("42501", "Describe source not authorized");
            return analyze_native_query(input, fixed);
        });
    ClusterClient client(service.endpoint(), 10000);
    const auto initial_files = files_under(root / "master");
    const auto response = client.describe_native("reader",wire);
    const auto result = describe_response(response,"fixed-source",root);
    require(result.fields.size() == 2 && result.fields[0].name == "amount" &&
            result.fields[0].type.kernel_type == "BIGINT" && result.fields[0].type.public_type == DataType{} &&
            result.expressions.size() == 2 && result.expressions[0].id == 41 && result.expressions[1].id == 77,
            "native Binder Describe lost source types or expression IDs");
    require(response.find("__cspark_native_analysis_expression") == std::string::npos,
            "private observer escaped into Describe result");
    require(!fs::exists(absent), "Describe opened or created nonexistent source data");

    auto wide = request;
    auto &aggregate = wide.query.native_blocks[0]; aggregate.aggregation = true;
    aggregate.aggregates = {{"sum", {}, {bind_column(1, "s1", schema, "amount")}, false, {}}};
    BoundExpression reference{ExpressionKind::Scalar, {}, true};
    reference.name = "__cspark_native_aggregate"; reference.integer = 1;
    aggregate.projections = {{"total", observe(91, std::make_shared<const BoundExpression>(reference))}};
    aggregate.output_schema = {{1, "total", {}, true}};

    const auto wide_result = describe_response(client.describe_native("reader",encode_native_analysis(wide)),"wide-sum",root);
    require(wide_result.fields.size() == 1 && wide_result.fields[0].type.kernel_type == "HUGEINT" &&
            !wide_result.fields[0].type.public_type && wide_result.expressions.size() == 1 &&
            wide_result.expressions[0].id == 91 && !wide_result.expressions[0].public_type,
            "SUM HUGEINT was disguised as a public BIGINT");

    auto values = request;
    values.query.relational->relations.clear();
    NativeQueryInput literal; literal.kind = NativeQueryInputKind::Values; literal.alias = "s1";
    literal.schema = {{1, "n", {TypeKind::Decimal, 38, 0}, true}};
    literal.rows = {{decimal_expression("1.5")}, {decimal_expression("0.125")}};
    literal.infer_numeric_columns = {0};
    auto &block = values.query.native_blocks[0]; block.inputs = {literal};
    block.projections = {{"n", observe(101, bind_column(1, "s1", literal.schema, "n"))}};
    block.output_schema = {{1, "n", {TypeKind::Decimal, 38, 0}, true}};

    const auto values_result = describe_response(client.describe_native("reader",encode_native_analysis(values)),"zero-source-values",root);
    require(values_result.fields.size() == 1 && values_result.fields[0].type.public_type &&
            values_result.fields[0].type.public_type->kind == TypeKind::Decimal &&
            values_result.fields[0].type.public_type->scale == 3 && values_result.expressions[0].id == 101,
            "zero-source VALUES Describe froze the nominal DECIMAL scale");

    sqlstate([&] {client.describe_native("forbidden",wire);},"42501","Describe lost authorization SQLSTATE");
    auto stale=request;stale.query.relational->relations[0].definition.snapshot->snapshot_id++;
    sqlstate([&] {client.describe_native("reader",encode_native_analysis(stale));},"0A000","Describe accepted a stale snapshot");
    const auto before=described.load();
    rejected_rpc([&] {client.describe_native(std::string(257,'r'),wire);});
    rejected_rpc([&] {client.describe_native("reader",wire+" trailing");});
    rejected_rpc([&] {client.describe_native("reader","CSPARK_NATIVE_ANALYSIS 999");});
    rejected_rpc([&] {client.describe_native("reader",std::string(512*1024+1,'x'));});
    require(described == before, "malformed Describe reached the Binder resolver");
    rejects([&] { (void)decode_native_query(wire); }, "executable reader accepted analysis magic");
    rejects([&] { (void)decode_statement(wire); }, "statement reader accepted analysis magic");
    rejects([&] { (void)encode_statement({request.query, {}}); }, "analysis object encoded as executable statement");
    rejects([&] { (void)compile_native_query(request.query, fixed, 5); }, "execution compiler accepted analysis object");
    // Bypass client-side owned validation to prove typed server plan slots
    // reject analysis magic before creating any Query or admission ticket.
    cspark::wire::SubmitPlanRequest confused;confused.set_submission_version(1);
    confused.set_partitions(1);confused.set_principal("reader");
    confused.mutable_plan()->set_native_plan(wire);
    rejected_rpc([&] {client.call<cspark::wire::QuerySubmission>(confused,&cspark::wire::Cluster::Stub::SubmitPlan);});

    rejected_rpc([&] {client.call<cspark::wire::QuerySubmission>(confused,&cspark::wire::Cluster::Stub::SubmitCursorPlan);});
    cspark::wire::SubmitWritePlanRequest confused_write;confused_write.set_submission_version(1);confused_write.set_operation_id("analysis-write");
    confused_write.set_partitions(1);confused_write.set_principal("reader");
    confused_write.mutable_query()->set_native_plan(wire);
    rejected_rpc([&] {client.call<cspark::wire::QuerySubmission>(confused_write,&cspark::wire::Cluster::Stub::SubmitWritePlan);});
    sqlstate([&] {client.explain_plan("reader",1,wire);},"0A000","Explain accepted analysis carrier");
    rejects([&] { (void)decode_native_analysis_result(response + " trailing"); }, "Describe result accepted trailing fields");
    rejects([&] { (void)decode_native_analysis_result("CSPARK_NATIVE_ANALYSIS_RESULT 999"); }, "Describe result accepted unknown version");

    const auto endpoint = service.endpoint().str(); CsparkPgError error{};
    Handle handle(cspark_pg_describe_native_start(endpoint.c_str(), "reader", wire.c_str(), &error), cspark_pg_rpc_free);
    require(bool(handle), error.message);
    const char *async_response = nullptr;
    require(completed(handle.get(), &async_response, error) == 1 && async_response, error.message);
    require(encode_native_analysis_result(describe_response(async_response,"async-fixed-source",root)) == response,
            "async Describe changed Binder result");
    std::unique_ptr<void, decltype(&cspark_pg_native_analysis_result_free)> abi_result(
        cspark_pg_native_analysis_result(async_response, &error), cspark_pg_native_analysis_result_free);
    require(abi_result && cspark_pg_native_analysis_field_count(abi_result.get()) == 2 &&
            cspark_pg_native_analysis_expression_count(abi_result.get()) == 2, "C ABI lost Describe dimensions");
    CsparkPgField field{}; const char *kernel_type = nullptr; int public_type = 0;
    require(cspark_pg_native_analysis_field(abi_result.get(), 0, &field, &kernel_type, &public_type) &&
            public_type && kernel_type && std::string(kernel_type) == "BIGINT", "C ABI lost public/kernel type");
    Handle forbidden(cspark_pg_describe_native_start(endpoint.c_str(), "forbidden", wire.c_str(), &error), cspark_pg_rpc_free);
    require(bool(forbidden), error.message); const char *unexpected = nullptr;
    require(completed(forbidden.get(), &unexpected, error) == -1 && std::string(error.sqlstate) == "42501" && !unexpected,
            "async Describe lost authorization error");
    // Free is abandonment of a bounded RPC, not cancellation of server Binder.
    Handle abandoned(cspark_pg_describe_native_start(endpoint.c_str(), "reader", wire.c_str(), &error), cspark_pg_rpc_free);
    require(bool(abandoned), error.message); abandoned.reset();
    require(describe_response(client.describe_native("reader",wire),"after-early-free",root).fields.size() == 2,
            "early-free Describe poisoned the next request");
    {
        const auto binding_wire=encode_source_binding(source_binding("orders",table));
        const char *bindings[]={binding_wire.c_str()};
        CsparkPgField fields[]={{1,0,0,0,1,"user_id"},{2,0,0,0,1,"amount"}};
        CsparkPgNativeInput input{};input.source=1;input.fields=2;input.alias="s1";input.schema=fields;
        CsparkPgNativeJoin leaf{};leaf.source=1;
        CsparkPgExpr column{CSPARK_PG_COLUMN,0,1,2,0,nullptr,nullptr};
        const CsparkPgExpr *arguments[]={&column};
        CsparkPgExpr observer{CSPARK_PG_SCALAR,0,0,41,1,"__cspark_native_analysis_expression",arguments};
        CsparkPgOutput target{"amount",&observer};CsparkPgField output{1,0,0,0,1,"amount"};
        CsparkPgNativeBlock block{};block.inputs=1;block.input=&input;block.joins=block.join_root=1;block.join=&leaf;
        block.outputs=1;block.schema=&output;block.target=&target;
        CsparkPgQuery query{};query.sources=1;query.bindings=bindings;query.native_blocks=query.native_root=1;query.native_block=&block;
        std::unique_ptr<void,decltype(&cspark_pg_plan_free)> owned(cspark_pg_adapt_native_analysis(&query,&error),cspark_pg_plan_free);
        require(bool(owned),error.message);
        Handle submitted(cspark_pg_describe_native_plan_start(endpoint.c_str(),"reader",owned.get(),&error),cspark_pg_rpc_free);
        require(bool(submitted),error.message);owned.reset();
        const char *result_wire=nullptr;require(completed(submitted.get(),&result_wire,error)==1,error.message);
        const auto typed=describe_response(result_wire,"owned-handle-freed-before-completion",root);
        require(typed.fields.size()==1 && typed.fields[0].name=="amount" && typed.fields[0].type.kernel_type=="BIGINT" &&
            typed.expressions.size()==1 && typed.expressions[0].id==41,"owned Describe changed Binder output");
        std::unique_ptr<void,decltype(&cspark_pg_plan_free)> source(cspark_pg_binding(binding_wire.c_str(),&error),cspark_pg_plan_free);
        Handle confused(cspark_pg_describe_native_plan_start(endpoint.c_str(),"reader",source.get(),&error),cspark_pg_rpc_free);
        require(!confused,"owned Describe accepted a source-binding handle");
    }
    Handle malformed(cspark_pg_describe_native_start(endpoint.c_str(), "reader", "malformed", &error), cspark_pg_rpc_free);
    require(!malformed, "C ABI started malformed analysis RPC");
    std::unique_ptr<void, decltype(&cspark_pg_session_free)> execution(
        cspark_pg_session_start(endpoint.c_str(), wire.c_str(), "reader", 1, 3, 256, &error), cspark_pg_session_free);
    require(!execution, "ordinary execution session accepted analysis wire");
    require(contexts == 0, "Describe implicitly refreshed a source context");
    const auto context=client.read_context("reader",{"orders"});
    require(context.size()==1 && encode_source_binding(context[0])==encode_source_binding(source_binding("orders",table)),
            "Describe integration changed the explicit fixed read-context contract");
    rejected_rpc([&] {client.read_context("forbidden",{"orders"});});
    require(lowered == 0 && written == 0 && contexts == 2,
            "Describe invoked execution or implicitly refreshed source contexts");
    check_no_execution(client, root / "master", initial_files);
    require(!fs::exists(absent), "analysis read or generated source data");
}
} // namespace
int main() {
    const auto root = fs::temp_directory_path() / ("cspark-native-analysis-network-" + std::to_string(getpid()));
    try {
        require(fs::create_directory(root), "fresh analysis network directory required");
        run(root); fs::remove_all(root);
        std::cout << "PASS real metadata-only Binder Describe, source authorization, types/IDs, async RPC and executable-purpose isolation\n";
        return 0;
    } catch (const std::exception &error) {
        std::cerr << error.what() << "; evidence: " << root << '\n'; return 1;
    }
}
