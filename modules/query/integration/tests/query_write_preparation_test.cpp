#include "lemo/cli/query_write_preparation.hpp"
#include <type_traits>
namespace lemo { class CatalogClient; class CatalogStore; class NativePlanningRuntime; }
template<class T, class = void> struct Complete : std::false_type {};
template<class T> struct Complete<T, std::void_t<decltype(sizeof(T))>> : std::true_type {};
static_assert(!Complete<lemo::CatalogClient>::value && !Complete<lemo::CatalogStore>::value &&
    !Complete<lemo::NativePlanningRuntime>::value, "write preparation must hide its implementation collaborators");
#include "lemo/cli/query_preparation.hpp"
#include "lemo/cli/fixed_sources.hpp"
#include "lemo/query/query_error.hpp"
#include "lemo/query/query_result.hpp"
#include "lemo/query/write_execution.hpp"
#include "lemo/native_planning/runtime.hpp"
#include "lemo/catalog/metadata_client.hpp"
#include "lemo/plan/statement.hpp"
#include "description_rpc_fixture.hpp"
#include "../../../../tests/native_query_fixture.hpp"
#include <iostream>
#include <vector>
namespace {
using namespace lemo;
void check(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
ScopedQueryCompiler unused_compiler() {
    FixedSourceResolver resolver({}, {}, {}, {}, false, {}, [](const std::string &) { return std::optional<std::string>{}; });
    return ScopedQueryCompiler({}, {}, [](const std::string &) { return std::optional<std::string>{}; }, {}, {},
        FixedQuerySources(resolver, [](const std::string &) {}, false, false),
        {JoinStrategy::Auto, {}, true, 1024, 1000, true, false, false, false, true, true, true});
}
QueryWritePreparer prepare(QueryWritePreparer::Authorize authorize) {
    return QueryWritePreparer(unused_compiler(), QueryPlanningEngine::Spark, {}, std::move(authorize), {}, {}, {}, {}, {}, false, {},
        [](const std::string &) -> MetadataTable { throw std::runtime_error("unexpected target resolution"); });
}
class NoJobs final : public PlanningJobExecutor {
public:
    DeliveredQueryResult run_job(CompiledQuery) override { throw std::logic_error("unexpected preparation Job"); }
};
void cancellation_and_authorization() {
    NoJobs jobs;
    int authorized = 0;
    auto value = prepare([&](const std::string &) { ++authorized; });
    bool cancelled = false;
    try { value(StatementPlan{}, 1, "reader", "op", false, [] { throw Cancelled(); }, jobs); }
    catch (const Cancelled &) { cancelled = true; }
    check(cancelled && authorized == 0, "write cancellation must precede authorization and validation");
    struct Failure { std::shared_ptr<const int> identity; };
    auto identity = std::make_shared<const int>(9);
    auto denied = prepare([identity](const std::string &) { throw Failure{identity}; });
    bool preserved = false;
    try { denied(StatementPlan{}, 1, "reader", "op", false, {}, jobs); }
    catch (const Failure &failure) { preserved = failure.identity == identity; }
    check(preserved, "write authorization must preserve original failure identity");
}
void target_description_cancellation() {
    using namespace std::chrono_literals;
    struct InputCompilationReached {};
    NoJobs jobs;
    auto runtime = std::make_shared<NativePlanningRuntime>();
    for (const auto method : {test::DescriptionPeer::Method::Catalog, test::DescriptionPeer::Method::Version}) {
        test::DescriptionPeer peer(method);
        unsigned input_compilations = 0;
        FixedSourceResolver resolver({}, {}, {}, {}, false, {},
            [](const std::string &) { return std::optional<std::string>{}; });
        ScopedQueryCompiler compiler({}, {}, [](const std::string &) { return std::optional<std::string>{}; }, {}, {},
            FixedQuerySources(resolver, [&](const std::string &) { ++input_compilations; throw InputCompilationReached{}; }, false, false),
            {JoinStrategy::Auto, {}, true, 1024, 1000, true, true, true, false, true, true, true});
        QueryWritePreparer preparer(compiler, QueryPlanningEngine::Spark, runtime, [](const std::string &) {},
            {}, {}, peer.endpoint, {}, {}, true, {}, [](const std::string &) {
                return MetadataTable{"catalog", "ns", "target"};
            });
        TableDefinition table({}, peer.schema);
        table.snapshot = SourceSnapshot{"fixed-table", 7, "file:///fixed.metadata.json", 11};
        StatementPlan statement;
        statement.query = test::scan_query_fixture("input", table);
        statement.insert_target = source_binding("target", table);
        CancellationSource cancellation;
        const auto context = CancellationContext{}.with(cancellation.token());
        auto future = std::async(std::launch::async, [&] {
            try { (void)preparer(statement, 1, "writer", "operation", false, context, jobs); }
            catch (const Cancelled &) { return true; }
            return false;
        });
        test::OpenDescription release{peer};
        peer.await(); cancellation.cancel();
        check(future.wait_for(5s) == std::future_status::ready && future.get(), "write target Describe did not cancel");
        check(peer.held() && input_compilations == 0, "cancelled target entered input compilation or required server exit");
        check(peer.catalogs == 1 && peer.versions == (method == test::DescriptionPeer::Method::Catalog ? 0u : 1u),
            "cancelled target continued metadata preparation");
        MetadataClient client(peer.endpoint);
        check(client.describe_catalog_v2("independent").catalog.managed, "target cancellation affected independent catalog read");
        const auto catalogs = peer.catalogs.load(), versions = peer.versions.load();
        bool rejected = false;
        try { (void)preparer(statement, 1, "writer", "operation", false, context, jobs); }
        catch (const Cancelled &) { rejected = true; }
        check(rejected && catalogs == peer.catalogs && versions == peer.versions, "pre-cancelled target started RPC");
        peer.open();
        bool compiled = false;
        try { (void)preparer(statement, 1, "writer", "operation", false, {}, jobs); }
        catch (const InputCompilationReached &) { compiled = true; }
        check(compiled && input_compilations == 1 && !peer.wrong_identity,
            "normal target descriptions did not reach input compilation with fixed identity");
    }
}
void copied_receipt_callbacks() {
    struct Denied {};
    struct Authorize {
        std::shared_ptr<std::vector<int>> calls;
        int count = 0;
        void operator()(const std::string &) { calls->push_back(++count); throw Denied{}; }
    };
    auto calls = std::make_shared<std::vector<int>>();
    QueryWriteReceiptLookup first(Authorize{calls}, {}, false);
    auto second = first;
    for (const auto *lookup : {&first, &second}) {
        bool denied = false;
        try { (*lookup)("op", "reader"); } catch (const Denied &) { denied = true; }
        check(denied, "receipt authorization must precede metadata availability checks");
    }
    check(*calls == std::vector<int>({1, 1}), "copied receipt callbacks must have independent state");
}
void schema_rejects_before_dispatch() {
    int authorized = 0;
    QuerySchemaControl value([&](const std::string &) { ++authorized; },
        [](const std::string &) { return MetadataTable{}; },
        [](const std::string &) { return std::optional<std::string>{}; }, {}, false);
    bool malformed = false;
    try { value(std::string(1, char(0xff))); } catch (const std::invalid_argument &) { malformed = true; }
    check(malformed && authorized == 0, "DDL parsing must precede authorization");
    bool unavailable = false;
    try { value(""); } catch (const ClusterQueryError &error) { unavailable = error.sqlstate == "0A000"; }
    check(unavailable && authorized == 1, "DDL authorization must precede metadata availability checks");
}
}
int main() {
    try { target_description_cancellation(); cancellation_and_authorization(); copied_receipt_callbacks(); schema_rejects_before_dispatch(); return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
