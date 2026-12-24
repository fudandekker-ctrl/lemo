#include "gtest_runner.hpp"
#include "../src/native_result_budget.hpp"
#include "lemo/cli/query_preparation.hpp"
#include "lemo/cli/fixed_sources.hpp"
#include "lemo/catalog/metadata_client.hpp"
#include "description_rpc_fixture.hpp"
#include <iostream>
#include <memory>
#include <stdexcept>
#include <type_traits>
#include <vector>

namespace lemo { class NativeReadPlanningApplication; }
template<class T, class = void> struct Complete : std::false_type {};
template<class T> struct Complete<T, std::void_t<decltype(sizeof(T))>> : std::true_type {};
static_assert(!Complete<lemo::NativeReadPlanningApplication>::value,
    "query preparation consumers must not require the complete read application");
namespace {
using namespace lemo;
void check(bool ok, const char *message) {
    if (!ok) throw std::runtime_error(message);
}
FixedSourceResolver empty_resolver() {
    return FixedSourceResolver({}, {}, {}, {}, false,
        [](const std::string &) { return std::optional<std::string>{}; });
}
void cancellation_precedes_authorization() {
    int authorized = 0;
    FixedQuerySources sources(empty_resolver(), [&](const std::string &) { ++authorized; }, false, false);
    bool cancelled = false;
    try {
        sources(NativeQuery{}, "reader", SourceAccess::Describe, [] { throw Cancelled(); });
    } catch (const Cancelled &) { cancelled = true; }
    check(cancelled && authorized == 0, "cancellation must precede authorization and source acquisition");
}
void describe_rpc_cancellation() {
    using namespace std::chrono_literals;
    for (const bool historical : {false, true}) {
        test::DescriptionPeer peer(historical ? test::DescriptionPeer::Method::Version : test::DescriptionPeer::Method::Current);
        FixedSourceResolver resolver({}, {{"source", "catalog.ns.target"}}, peer.endpoint, {}, true,
            [](const std::string &) { return std::optional<std::string>{}; });
        const std::optional<SourceSnapshot> snapshot = historical ?
            std::optional<SourceSnapshot>({"fixed-table", 7, "file:///fixed.metadata.json", 11}) : std::nullopt;
        const auto describe = [&](const CancellationContext &context) {
            return resolver("source", snapshot, SourceAccess::Describe, {}, {}, false, {}, nullptr, context);
        };
        CancellationSource cancellation;
        auto future = std::async(std::launch::async, [&] {
            try { (void)describe(CancellationContext{}.with(cancellation.token())); }
            catch (const Cancelled &) { return true; }
            return false;
        });
        test::OpenDescription release{peer};
        peer.await(); cancellation.cancel();
        check(future.wait_for(5s) == std::future_status::ready && future.get(), "source Describe did not cancel");
        check(peer.held(), "source cancellation required server exit");
        MetadataClient client(peer.endpoint);
        const MetadataTable independent{"catalog", "ns", "independent"};
        const auto normal = historical ? client.describe_table_version(independent, "file:///fixed.metadata.json").table :
            client.describe_table(independent);
        check(normal.schema == LogicalSchema{{1, "value", {LogicalTypeId::BigInt}, true}} && normal.table_id == "fixed-table", "independent Describe changed");
        const auto before = historical ? peer.versions.load() : peer.currents.load();
        bool rejected = false;
        try { (void)describe(CancellationContext{}.with(cancellation.token())); }
        catch (const Cancelled &) { rejected = true; }
        check(rejected && before == (historical ? peer.versions.load() : peer.currents.load()),
            "pre-cancelled source Describe started RPC");
        peer.open();
        const auto fixed = describe({});
        check(fixed.schema == peer.schema && fixed.snapshot && fixed.snapshot->catalog_revision == 7 &&
            fixed.snapshot->metadata_uri == "file:///fixed.metadata.json" && !peer.wrong_identity,
            "normal source Describe changed fixed identity");
    }
}
void read_context_source_cancellation() {
    using namespace std::chrono_literals;
    test::DescriptionPeer peer(test::DescriptionPeer::Method::Current);
    FixedSourceResolver resolver({},{{"blocked","catalog.ns.target"},{"next","catalog.ns.independent"}},
        peer.endpoint,{},true,[](const std::string &){return std::optional<std::string>{};});
    unsigned authorized=0;
    const auto authorize=[&](const std::string &principal) {
        check(principal=="reader","ReadContext changed principal");++authorized;
    };
    CancellationSource stop;
    auto pending=std::async(std::launch::async,[&] {
        try {(void)describe_source_bindings(resolver,authorize,{"blocked","next"},"reader",
            CancellationContext{}.with(stop.token()));}
        catch(const Cancelled &) {return true;}
        return false;
    });
    test::OpenDescription release{peer};peer.await();stop.cancel();
    check(pending.wait_for(5s)==std::future_status::ready && pending.get(),"ReadContext source RPC did not cancel");
    check(peer.held() && peer.currents==1,"ReadContext cancellation waited for server exit or read next source");
    const auto before=authorized;bool rejected=false;
    try {(void)describe_source_bindings(resolver,authorize,{"next"},"reader",CancellationContext{}.with(stop.token()));}
    catch(const Cancelled &) {rejected=true;}
    check(rejected && authorized==before && peer.currents==1,"pre-cancelled ReadContext authorized or started RPC");
    const auto independent=describe_source_bindings(resolver,authorize,{"next"},"reader",{});
    check(independent.size()==1 && independent[0].source_name=="next" && independent[0].source_schema==LogicalSchema{{1, "value", {LogicalTypeId::BigInt}, true}},
        "cancelled ReadContext affected independent description");
    peer.open();
    const auto fixed=describe_source_bindings(resolver,authorize,{"next","blocked"},"reader",{});
    check(fixed.size()==2 && fixed[0].source_name=="next" && fixed[1].source_name=="blocked" &&
        fixed[1].snapshot && fixed[1].snapshot->table_id=="fixed-table" &&
        fixed[1].snapshot->catalog_revision==7 && fixed[1].snapshot->metadata_uri=="file:///fixed.metadata.json" &&
        !peer.wrong_identity,"ReadContext changed schema, source ordering or fixed identity");
    const auto calls=peer.currents.load();bool denied=false;
    try {(void)describe_source_bindings(resolver,[](const std::string &){throw std::invalid_argument("denied");},
        {"next"},"reader",{});}
    catch(const std::invalid_argument &) {denied=true;}
    check(denied && peer.currents==calls,"denied ReadContext started source acquisition");
}
void copied_callbacks_keep_independent_state() {
    struct Authorize {
        std::shared_ptr<std::vector<int>> observed;
        int calls = 0;
        void operator()(const std::string &) { observed->push_back(++calls); }
    };
    auto observed = std::make_shared<std::vector<int>>();
    FixedQuerySources first(empty_resolver(), Authorize{observed}, false, false);
    auto second = first;
    check(first(NativeQuery{}, "reader", SourceAccess::Describe).empty(), "empty source domain changed");
    check(second(NativeQuery{}, "reader", SourceAccess::Describe).empty(), "copied source domain changed");
    check(*observed == std::vector<int>({1, 1}), "copying preparation must copy the original callback state");
}
void compiler_preserves_source_failure() {
    struct Failure { std::shared_ptr<const int> identity; };
    const auto identity = std::make_shared<const int>(7);
    FixedQuerySources sources(empty_resolver(), [identity](const std::string &) { throw Failure{identity}; }, false, false);
    ScopedQueryCompiler lower({}, {}, [](const std::string &) { return std::optional<std::string>{}; }, {}, {},
        sources, {JoinStrategy::Auto, {}, true, 10 * 1024 * 1024, 10000,
                  true, false, false, false, true, true, true});
    bool preserved = false;
    try {
        lower(NativeQuery{}, 1, "reader", {}, {}, {}, false);
    } catch (const Failure &failure) { preserved = failure.identity == identity; }
    check(preserved, "query preparation must rethrow the original source failure");
}
}

TEST(QueryPreparation, CancellationPrecedesAuthorization) {
    cancellation_precedes_authorization();
}

TEST(QueryPreparation, DescribeRpcCancellation) {
    describe_rpc_cancellation();
}

TEST(QueryPreparation, ReadContextSourceCancellation) {
    read_context_source_cancellation();
}

TEST(QueryPreparation, CopiedCallbacksKeepIndependentState) {
    copied_callbacks_keep_independent_state();
}

TEST(QueryPreparation, CompilerPreservesSourceFailure) {
    compiler_preserves_source_failure();
}

TEST(QueryPreparation, ResultReuseChargesEveryFileSchema) {
    using lemo::native_result_stage_detail::Budget;
    const lemo::StorageSchema fields{{1, "key", {}}, {2, "payload", {}}};
    const size_t file_bytes = fields.size() * sizeof(lemo::StorageField) + 10;
    Budget budget(2 * file_bytes);
    EXPECT_TRUE(budget.schema(fields));
    EXPECT_TRUE(budget.schema(fields));
    EXPECT_FALSE(budget.schema(fields));
    Budget admission(256 * 1024);
    lemo::StorageSchema wide(256, fields.front());
    ASSERT_TRUE(admission.schema(wide));
    bool admitted = true;
    for (size_t i = 1; i < 256 && admitted; ++i) admitted = admission.schema(wide);
    EXPECT_FALSE(admitted);
    EXPECT_FALSE(admission.charge(SIZE_MAX, sizeof(lemo::StorageField)));
    auto nested = fields;
    nested.front().type.children.emplace_back();
    EXPECT_FALSE(Budget(file_bytes).schema(nested));
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
