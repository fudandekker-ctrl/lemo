#include "gtest_runner.hpp"
#include "lemo/cli/native_materialization_failure.hpp"
#include "lemo/plan/physical_types.hpp"
#include "lemo/common/cancelled.hpp"
#include "lemo/worker/client.hpp"
#include "lemo/transport/grpc.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/query/query_error.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include <filesystem>
#include <any>
#include <optional>
#include <future>
#include <iostream>
#include <thread>
#include <vector>

namespace {
using namespace lemo;
namespace c = catalyst;
namespace e = execution;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class Action> std::exception_ptr failure(Action action) {
    try { action(); } catch (...) { return std::current_exception(); }
    throw std::runtime_error("expected original materialization failure");
}
template<class Error, class Inspect> void retained_original(std::exception_ptr original, Inspect inspect) {
    const void *object = nullptr;
    try { std::rethrow_exception(original); } catch (const Error &error) { object = dynamic_cast<const void *>(&error); }
    e::PlanningHeapHost host;
    c::PlanningFailureHandle retained;
    uint64_t identity = 0;
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto record = capture_native_materialization_failure(access, original);
        identity = record->identity();
        check(record->matches_native_exception(original), "terminal native failure does not refer to its original eptr");
        retained = c::PlanningFailure::export_handle(access, record);
    });
    host.collect();
    std::exception_ptr received;
    try { retained.rethrow(); } catch (const Error &error) {
        check(typeid(error) == typeid(Error) && dynamic_cast<const void *>(&error) == object,
            "materialization replay copies, slices or changes the original exception object");
        inspect(error); received = std::current_exception();
    }
    check(received == original && retained.identity() == identity, "terminal native failure identity changed across collection");
    retained = {}; host.collect(); host.close();
}
template<class Error> void retained_original(Error error) {
    retained_original<Error>(std::make_exception_ptr(error), [](const Error &) {});
}
void closed_stock_runtime_producers() {
    auto cancelled = std::make_exception_ptr(Cancelled());
    e::PlanningHeapHost host;
    bool missing_refused=false;
    try {
        host.invoke([](e::PlanningOwnerAccess &access) { (void)capture_native_materialization_failure(access,{}); });
    } catch (const std::invalid_argument &error) {
        missing_refused=std::string(error.what())=="materialization failure capture requires an actual exception";
    }
    check(missing_refused,"missing materialization exception cannot become a terminal record");
    auto normal = failure([&] { host.invoke([&](e::PlanningOwnerAccess &access) { (void)c::PlanningFailure::capture(access, cancelled); }); });
    check(normal == cancelled, "ordinary planning capture must preserve cancellation control flow");
    host.close();
    retained_original<Cancelled>(cancelled, [](const Cancelled &error) { check(std::string(error.what()) == "query cancelled", "cancellation type/message changed"); });
    retained_original(WorkerCapabilityError("unsupported worker protocol"));
    retained_original(NetworkError("network unavailable"));
    retained_original(RetryableNetworkError("artifact transfer interrupted"));
    retained_original(WorkerBusy("RPC admission full"));
    retained_original(std::runtime_error("stage failure"));
    retained_original(std::logic_error("stage state failure"));
    retained_original(std::invalid_argument("invalid output layout"));
    retained_original(physical::InvalidPhysicalPlan("invalid candidate layout"));
    retained_original(std::system_error(std::make_error_code(std::errc::io_error), "native IO"));
    auto query_error = std::make_exception_ptr(DuckDBQueryError("engine execute failure", DuckDBQueryPhase::Execute, DUCKDB_ERROR_CONVERSION));
    retained_original<DuckDBQueryError>(query_error, [](const DuckDBQueryError &error) {
        check(error.phase() == DuckDBQueryPhase::Execute && error.type() == DUCKDB_ERROR_CONVERSION, "native engine error phase/code changed");
    });
    retained_original<ClusterQueryError>(std::make_exception_ptr(ClusterQueryError("57014", "hook error")), [](const ClusterQueryError &error) {
        check(error.sqlstate == "57014", "ClusterQueryError lost its actual SQL state");
    });
    for (bool dispatched : {false,true}) {
        retained_original<CachePartitionUnavailable>(std::make_exception_ptr(
            CachePartitionUnavailable((uint64_t(1)<<40)+7,9,dispatched)),[&](const CachePartitionUnavailable &error) {
            check(error.generation==(uint64_t(1)<<40)+7 && error.partition==9 && error.dispatched==dispatched &&
                std::string(error.what())=="cache partition unavailable",
                "cache loss replay changed generation, partition or dispatch ownership");
        });
    }
    const std::string details("detail\0bytes", 12);
    retained_original<RpcStatusError>(std::make_exception_ptr(RpcStatusError(grpc::Status(grpc::StatusCode::NOT_FOUND, "RPC missing", details))),
        [&](const RpcStatusError &error) {
            check(error.status.error_code() == grpc::StatusCode::NOT_FOUND && error.status.error_message() == "RPC missing" &&
                error.status.error_details() == details, "gRPC native status fields/binary details changed");
        });
    retained_original(std::filesystem::filesystem_error("native download", "/objects/source", "/objects/destination",
        std::make_error_code(std::errc::permission_denied)));
    std::future<void> broken;
    { std::promise<void> producer; broken = producer.get_future(); }
    auto future_error = failure([&] { broken.get(); });
    retained_original<std::future_error>(future_error, [](const std::future_error &error) {
        check(error.code() == std::make_error_code(std::future_errc::broken_promise), "native future category/code changed");
    });
    retained_original(std::ios_base::failure("native stream"));
    auto any_error=failure([] { (void)std::any_cast<int>(std::any(std::string("wrong native receipt"))); });
    retained_original<std::bad_any_cast>(any_error,[](const std::bad_any_cast &){});
    auto optional_error=failure([] { (void)std::optional<int>{}.value(); });
    retained_original<std::bad_optional_access>(optional_error,[](const std::bad_optional_access &){});
}
std::thread::id replay_thread;
class ReplayThreadError final : public c::AnalysisException {
public:
    using AnalysisException::AnalysisException;
    explicit ReplayThreadError(c::PlanningFailureHandle handle) : AnalysisException(std::move(handle)) { replay_thread = std::this_thread::get_id(); }
    bool is_exact_failure_source() const noexcept override { return typeid(*this) == typeid(ReplayThreadError); }
    c::PlanningFailure::Ptr capture_into(e::PlanningOwnerAccess &access) const override { return capture_exact<ReplayThreadError>(access); }
};
void typed_failure_replay_stays_outside_owner_future() {
    e::PlanningHeapHost host;
    c::PlanningFailureHandle retained;
    uint64_t identity = 0;
    std::thread::id owner_thread;
    host.invoke([&](e::PlanningOwnerAccess &access) {
        owner_thread = std::this_thread::get_id();
        auto record = capture_native_materialization_failure(access, std::make_exception_ptr(
            ReplayThreadError("STAGE_TEST", "XX000", {}, c::Origin{}, "typed terminal failure")));
        identity = record->identity(); retained = c::PlanningFailure::export_handle(access, record);
    });
    host.collect();
    const auto caller = std::this_thread::get_id();
    replay_thread = {};
    try { retained.rethrow(); } catch (const ReplayThreadError &error) {
        check(replay_thread == caller && replay_thread != owner_thread, "external typed failure was thrown into the owner's packaged future");
        host.invoke([&](e::PlanningOwnerAccess &access) {
            auto same = capture_native_materialization_failure(access, std::make_exception_ptr(error));
            check(same->identity() == identity, "typed materialization facade re-capture creates another record");
        });
    }
    retained = {}; host.collect(); host.close();
}
class RootCategory final : public std::error_category {
public:
    explicit RootCategory(c::PlanningFailureHandle root) : root_(std::move(root)) {}
    const char *name() const noexcept override { return "unreviewed planning root category"; }
    std::string message(int) const override { return "custom category"; }
private:
    c::PlanningFailureHandle root_;
};
class UnknownNetworkError final : public NetworkError {
public:
    explicit UnknownNetworkError(c::PlanningFailureHandle root) : NetworkError("plugin payload"), root_(std::move(root)) {}
private:
    c::PlanningFailureHandle root_;
};
void rejects_custom_categories_unknown_plugins_and_nested_errors() {
    e::PlanningHeapHost host;
    c::PlanningFailureHandle root;
    host.invoke([&](e::PlanningOwnerAccess &access) {
        root = c::PlanningFailure::export_handle(access, c::PlanningFailure::capture(access, std::make_exception_ptr(std::runtime_error("hidden Root"))));
    });
    auto category = std::make_shared<RootCategory>(root);
    std::vector<std::exception_ptr> unknown{
        std::make_exception_ptr(std::system_error(std::error_code(1, *category), "unsafe category")),
        std::make_exception_ptr(std::filesystem::filesystem_error("unsafe filesystem category", "/objects/input", std::error_code(1, *category))),
        std::make_exception_ptr(std::ios_base::failure("unsafe stream category", std::error_code(1, *category))),
        std::make_exception_ptr(UnknownNetworkError(root))};
    try { throw UnknownNetworkError(root); } catch (...) {
        unknown.push_back(failure([] { std::throw_with_nested(NetworkError("nested network payload")); }));
    }
    for (const auto &original : unknown) {
        auto received = failure([&] { host.invoke([&](e::PlanningOwnerAccess &access) { (void)capture_native_materialization_failure(access, original); }); });
        check(received == original, "unknown callback payload or custom virtual category was normalized, cached or replaced");
    }
    auto allocation = std::make_exception_ptr(std::bad_alloc());
    check(failure([&] { host.invoke([&](e::PlanningOwnerAccess &access) { (void)capture_native_materialization_failure(access, allocation); }); }) == allocation,
        "allocation failure must remain control flow even at the terminal capture helper");
    unknown.clear(); category.reset(); root = {}; host.collect(); host.close();
}
} // namespace

TEST(NativeMaterializationFailure, ClosedStockRuntimeProducers) {
    closed_stock_runtime_producers();
}

TEST(NativeMaterializationFailure, TypedFailureReplayStaysOutsideOwnerFuture) {
    typed_failure_replay_stays_outside_owner_future();
}

TEST(NativeMaterializationFailure, RejectsCustomCategoriesUnknownPluginsAndNestedErrors) {
    rejects_custom_categories_unknown_plugins_and_nested_errors();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
