#pragma once

#include "../../rdd/tests/context_fixture.hpp"
#include "lemo/spark_task/native_rdd_services.hpp"
#include "lemo/rdd/task_context.hpp"
#include "lemo/rdd/live_listener_bus.hpp"
#include "lemo/configuration/spark_conf.hpp"
#include "lemo/rdd/native_spark_context.hpp"
#include "lemo/storage/storage.hpp"
#include "lemo/executor/executor.hpp"
#include <duckdb.hpp>
#include <algorithm>
#include <atomic>
#include <filesystem>
#include <mutex>
#include <thread>
#include <vector>

namespace lemo::test::native_query {
struct Trace final {
    std::atomic<int> compilations{0}, executors{0}, leases{0}, live_leases{0}, resolutions{0};
    std::atomic<bool> lease_closed_while_active{false}, fail_compile{false}, fail_lease{false};
    std::mutex mutex;
    std::vector<std::weak_ptr<DuckDBExecutor>> engines;
    std::thread::id compilation_thread;
};
class SparkHost final : public RDDProvenanceContext {
public:
    int32_t new_rdd_id() override { return next_++; }
    std::shared_ptr<scheduler::LiveListenerBus> listener_bus() const override { return bus_; }
    std::shared_ptr<ContextCleaner> cleaner() const override { return {}; }
private:
    const std::shared_ptr<scheduler::LiveListenerBus> bus_ =
        std::make_shared<scheduler::LiveListenerBus>(std::make_shared<SparkConf>(false));
    std::atomic<int32_t> next_{0};
};
class CompileSession final : public NativeRDDCompileSession {
public:
    CompileSession() : database_(nullptr), connection_(database_) {}
    duckdb::Connection &connection() override { return connection_; }
private:
    duckdb::DuckDB database_;
    duckdb::Connection connection_;
};
class Lease final : public NativeRDDInputLease {
public:
    Lease(std::vector<std::string> uris, std::shared_ptr<DuckDBExecutor> executor, std::shared_ptr<Trace> trace)
        : uris_(std::move(uris)), executor_(std::move(executor)), trace_(std::move(trace)), storage_(*executor_, uris_) {
        ++trace_->leases; ++trace_->live_leases;
    }
    ~Lease() override {
        // The same real engine check witnesses iterator closure before release.
        try { executor_->query("SELECT 1"); } catch (...) { trace_->lease_closed_while_active = true; }
        --trace_->live_leases;
    }
    std::string resolve_selected_uri(const std::string &uri) override {
        if (std::find(uris_.begin(), uris_.end(), uri) == uris_.end())
            throw std::logic_error("lease received an unselected URI");
        ++trace_->resolutions; return storage_.location(uri);
    }
private:
    const std::vector<std::string> uris_;
    const std::shared_ptr<DuckDBExecutor> executor_;
    const std::shared_ptr<Trace> trace_;
    StorageScanSession storage_;
};
// These final, fixed implementations own only native paths, counters, engines
// and the original native Context. The factory supplies every shared backing;
// callers cannot substitute a deleter, a Context or an opaque callback.
class Services final : public NativeRDDTaskServices {
public:
    static std::shared_ptr<Services> create(std::filesystem::path root, bool with_shuffle=false) {
        auto result = std::shared_ptr<Services>(new Services(std::move(root),with_shuffle));
        result->owner_ = result;
        return result;
    }
    static void validate(const std::shared_ptr<Services> &value) {
        if (!value) throw std::invalid_argument("missing native query test services");
        const auto owner = value->owner_.lock();
        if (!owner || owner.get() != value.get() || owner.owner_before(value) || value.owner_before(owner))
            throw std::invalid_argument("foreign native query test services backing");
    }
    const std::shared_ptr<Trace> &trace() const { return trace_; }
    std::shared_ptr<SparkContext> spark_context() const override { return context_; }
    std::unique_ptr<NativeRDDCompileSession> open_compile_session() const override {
        ++trace_->compilations;
        { std::lock_guard<std::mutex> lock(trace_->mutex); trace_->compilation_thread = std::this_thread::get_id(); }
        if (trace_->fail_compile.exchange(false)) throw std::runtime_error("actual compile service failure");
        return std::make_unique<CompileSession>();
    }
    std::unique_ptr<DuckDBExecutor> create_executor(TaskContext &context) const override {
        if (context.partition_id() < 0) throw std::logic_error("executor requires its actual attempt context");
        return std::make_unique<DuckDBExecutor>((root_ / std::to_string(trace_->executors++)).string());
    }
    std::unique_ptr<NativeRDDInputLease> open_input_lease(const std::vector<std::string> &uris,
            std::shared_ptr<DuckDBExecutor> executor) const override {
        if (trace_->fail_lease.exchange(false)) throw std::runtime_error("actual input lease failure");
        { std::lock_guard<std::mutex> lock(trace_->mutex); trace_->engines.push_back(executor); }
        return std::make_unique<Lease>(uris, std::move(executor), trace_);
    }
private:
    static std::shared_ptr<SparkContext> context(bool with_shuffle) {
        if(!with_shuffle)return std::make_shared<SparkHost>();
        return NativeSparkContext::create_native_safe(
            +[] {return util::CallSite{"native query fixture","Cartesian admission fixture"};},
            NativeShuffleHostOptions(false,NoExternalDriverRegistration{},nullptr));
    }
    explicit Services(std::filesystem::path root,bool with_shuffle)
        : root_(std::move(root)), trace_(std::make_shared<Trace>()), context_(context(with_shuffle)) {}
    const std::filesystem::path root_;
    const std::shared_ptr<Trace> trace_;
    const std::shared_ptr<SparkContext> context_;
    std::weak_ptr<Services> owner_;
};
} // namespace lemo::test::native_query
namespace lemo::catalyst {
template<> struct NativeQualification<std::shared_ptr<test::native_query::Services>> {
    using Value = std::shared_ptr<test::native_query::Services>;
    static Value prepare(Value value) { validate(value); return value; }
    static void validate(const Value &value) { test::native_query::Services::validate(value); }
};
} // namespace lemo::catalyst

namespace lemo::test::native_query {
inline void check_services_backing(const std::filesystem::path &root) {
    auto services = Services::create(root);
    const auto attachment = NativePlanningServicesAttachment::from(catalyst::qualify_native(services));
    if (attachment.get().get() != services.get() || attachment.context() != services->spark_context())
        throw std::runtime_error("native services preparation changed the original provider or Context");
    // Same address with a foreign deleter/control block is not factory backing.
    auto foreign = std::shared_ptr<Services>(services.get(), [retained = services](Services *) {});
    bool rejected = false;
    try { (void)catalyst::qualify_native(foreign); }
    catch (const std::invalid_argument &) { rejected = true; }
    if (!rejected) throw std::runtime_error("foreign native services control block was admitted");
}
} // namespace lemo::test::native_query

#include "lemo/native_planning/runtime.hpp"
#include "lemo/catalyst/trees/planning_callable.hpp"
namespace lemo::test::native_query {
// Planning-only provider preserves the exact certified Runtime/Context. All
// compilation observations belong to owner; no Task service is fabricated.
class PlanningServices final : public NativeRDDPlanningServices {
    class Compile final : public NativeRDDCompileSession {
    public:
        explicit Compile(std::shared_ptr<NativePlanningRuntime> runtime) : runtime_(std::move(runtime)), connection_(runtime_->database()) {}
        duckdb::Connection &connection() override { return connection_; }
    private:
        std::shared_ptr<NativePlanningRuntime> runtime_;
        duckdb::Connection connection_;
    };
public:
    static std::shared_ptr<PlanningServices> create(std::shared_ptr<NativePlanningRuntime> runtime,
            std::shared_ptr<NativeSparkContext> context) {
        if (!NativePlanningRuntime::is_native_safe(runtime) || !NativeSparkContext::is_native_safe(context))
            throw std::invalid_argument("uncertified native planning fixture backing");
        auto value = std::shared_ptr<PlanningServices>(new PlanningServices(std::move(runtime), std::move(context)));
        value->owner_ = value; return value;
    }
    static void validate(const std::shared_ptr<PlanningServices> &value) {
        if (!value) throw std::invalid_argument("missing native planning fixture services");
        const auto owner = value->owner_.lock();
        if (!owner || owner.get() != value.get() || owner.owner_before(value) || value.owner_before(owner) ||
            !NativePlanningRuntime::is_native_safe(value->runtime_) || !NativeSparkContext::is_native_safe(value->context_))
            throw std::invalid_argument("foreign native planning fixture services backing");
    }
    std::shared_ptr<SparkContext> spark_context() const override { return context_; }
    std::unique_ptr<NativeRDDCompileSession> open_compile_session() const override {
        ++compilations; compilation_thread = std::this_thread::get_id(); return std::make_unique<Compile>(runtime_);
    }
    mutable int compilations = 0;
    mutable std::thread::id compilation_thread;
private:
    PlanningServices(std::shared_ptr<NativePlanningRuntime> runtime, std::shared_ptr<NativeSparkContext> context)
        : runtime_(std::move(runtime)), context_(std::move(context)) {}
    std::shared_ptr<NativePlanningRuntime> runtime_;
    std::shared_ptr<NativeSparkContext> context_;
    std::weak_ptr<PlanningServices> owner_;
};
class SplitCounter final : public execution::PlanningHeapObject {
    friend struct catalyst::NodeFactory<SplitCounter>;
    using GCArgs = std::tuple<>;
    static GCArgs prepare(execution::PlanningOwnerAccess &) { return {}; }
public:
    SplitCounter(execution::PlanningOwnerAccess &access, GCArgs &&) noexcept : PlanningHeapObject(access) {}
    mutable int value = 0;
};
template<class T, class... Args> execution::PlanningBorrow<const T> make(Args &&...args) {
    auto access = execution::CurrentAccess::get();
    return catalyst::NodeFactory<T>::make(access, std::forward<Args>(args)...);
}
template<class T, class U> execution::PlanningBorrow<const T> cast(execution::PlanningBorrow<U> value) {
    auto access = execution::CurrentAccess::get(); return access.template cast<const T>(value);
}
} // namespace lemo::test::native_query
namespace lemo::catalyst {
template<> struct NativeQualification<std::shared_ptr<test::native_query::PlanningServices>> {
    using Value = std::shared_ptr<test::native_query::PlanningServices>;
    static Value prepare(Value value) { validate(value); return value; }
    static void validate(const Value &value) { test::native_query::PlanningServices::validate(value); }
};
} // namespace lemo::catalyst
