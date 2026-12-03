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
    try { cancellation_and_authorization(); copied_receipt_callbacks(); schema_rejects_before_dispatch(); return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
