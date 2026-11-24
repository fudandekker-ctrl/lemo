#include "cspark/catalyst/analysis/planning_failure.hpp"
#include "cspark/catalyst/analysis/planning_native_error.hpp"
#include "cspark/catalyst/analysis/planning_stage_state.hpp"
#include "cspark/catalyst/extended_analysis_exception.hpp"
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include <atomic>
#include <iostream>

struct FailureTestFacts { std::atomic<int> calls{0}, destroyed{0}; };
class ReviewedNativeError;
namespace cspark::catalyst {
template<> struct NativeQualification<ReviewedNativeError> {
    static ReviewedNativeError prepare(ReviewedNativeError);
    static void validate(const ReviewedNativeError &) {}
};
}
class ReviewedNativeError : public std::runtime_error,
        public cspark::catalyst::PlanningNativeError<ReviewedNativeError> {
public:
    ReviewedNativeError() : std::runtime_error("reviewed native failure") {}
};
inline ReviewedNativeError cspark::catalyst::NativeQualification<ReviewedNativeError>::prepare(ReviewedNativeError value) {
    return value; // This exact error has only its standard-library message.
}
class UnknownDerivedError final : public ReviewedNativeError {};

namespace {
using namespace cspark::catalyst;
using namespace cspark::execution;
FailureTestFacts observed[2];
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action) {
    try { action(); } catch (const std::logic_error &) { return; }
    throw std::runtime_error("expected lifetime rejection");
}
class FailureCache final : public PlanningHeapObject {
public:
    LogicalPlan::Ptr value() const {
        return cached_.get([&]() -> LogicalPlan::Ptr {
            ++observed[fields_.get<1>()].calls;
            auto access = CurrentAccess::get();
            throw ExtendedAnalysisException(AnalysisException("CHECK_FAILED", "42000", {{"name", "actual"}}, {}, "checked plan failed"),
                access.local(fields_.get<0>()));
        });
    }
    LogicalPlan::Ptr retry_value() const {
        return retry_.get([&]() -> LogicalPlan::Ptr {
            if (++observed[fields_.get<1>()].calls == 1) throw std::bad_alloc();
            auto access = CurrentAccess::get();
            return access.local(fields_.get<0>());
        });
    }
    ~FailureCache() noexcept override { ++observed[fields_.get<1>()].destroyed; }
    void Trace(cppgc::Visitor *visitor) const override {
        fields_.Trace(visitor); cached_.Trace(visitor); retry_.Trace(visitor); PlanningHeapObject::Trace(visitor);
    }
private:
    friend struct cspark::catalyst::NodeFactory<FailureCache>;
    using GCArgs = std::tuple<cppgc::Member<const LogicalPlan>, int>;
    static GCArgs prepare(PlanningOwnerAccess &access, LogicalPlan::Ptr plan, int facts) {
        if (facts < 0 || facts >= 2) throw std::invalid_argument("invalid test observation slot");
        return {access.member(plan), facts};
    }
public:
    FailureCache(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), fields_(std::move(args)) {}
private:
    PlanningFields<cppgc::Member<const LogicalPlan>, int> fields_;
    mutable PlanningStageState<LogicalPlan> cached_, retry_;
};
void retained_record_and_actual_plan() {
    PlanningHeapHost host;
    auto &facts = observed[0]; facts.calls = 0; facts.destroyed = 0;
    auto cache = host.export_root<const FailureCache>([&](PlanningOwnerAccess &access) {
        auto plan = NodeFactory<OneRowRelation>::make(access);
        return access.export_root(NodeFactory<FailureCache>::make(access, access.cast<const LogicalPlan>(plan), 0));
    });
    PlanningFailureHandle first;
    uint64_t identity = 0;
    for (int attempt = 0; attempt != 2; ++attempt) {
        try { host.invoke([&](PlanningOwnerAccess &access) { access.borrow(cache)->value(); }); }
        catch (const ExtendedAnalysisException &error) {
            check(error.condition == "CHECK_FAILED" && error.parameters.at("name") == "actual", "typed structured error retained");
            if (!first) { first = error.failure(); identity = first.identity(); }
            else check(error.failure().identity() == identity, "same cached record identity rethrown");
            check(!error.get_message().empty(), "external facade renders actual plan on owner");
        }
    }
    check(first && facts.calls == 1, "one failed initializer and external root facade");
    auto actual = first.plan();
    cache.reset();
    host.collect();
    check(facts.destroyed == 1, "failure external root does not retain unrelated failed cache");
    host.invoke([&](PlanningOwnerAccess &access) {
        check(access.borrow(actual)->node_name() == "OneRowRelation", "external failure retains actual checked plan");
    });
    rejects([&] { host.close(); });
    actual.reset(); first = {};
    host.close();
}
void allocation_failure_retries_without_publishing_failure() {
    PlanningHeapHost host;
    auto &facts = observed[1]; facts.calls = 0; facts.destroyed = 0;
    auto cache = host.export_root<const FailureCache>([&](PlanningOwnerAccess &access) {
        auto plan = NodeFactory<OneRowRelation>::make(access);
        return access.export_root(NodeFactory<FailureCache>::make(access, access.cast<const LogicalPlan>(plan), 1));
    });
    bool allocation_failed = false;
    try { host.invoke([&](PlanningOwnerAccess &access) { access.borrow(cache)->retry_value(); }); }
    catch (const std::bad_alloc &) { allocation_failed = true; }
    for (int i = 0; i != 2; ++i) host.invoke([&](PlanningOwnerAccess &access) {
        check(bool(access.borrow(cache)->retry_value()), "retry publishes the actual plan");
    });
    check(allocation_failed && facts.calls == 2, "bad_alloc does not complete/cache the failed initialization");
    cache.reset(); host.close();
}
void native_error_identity_and_closed_adapter() {
    PlanningHeapHost host;
    auto original = std::make_exception_ptr(ReviewedNativeError());
    std::exception_ptr received;
    try { host.invoke([&](PlanningOwnerAccess &access) {
        auto failure = PlanningFailure::capture(access, original);
        PlanningFailure::rethrow(access, failure);
    }); } catch (...) { received = std::current_exception(); }
    check(received == original, "reviewed native leaf preserves original exception pointer identity");
    auto unknown = std::make_exception_ptr(UnknownDerivedError());
    received = {};
    try { host.invoke([&](PlanningOwnerAccess &access) { (void)PlanningFailure::capture(access, unknown); }); }
    catch (...) { received = std::current_exception(); }
    check(received == unknown, "unknown derived payload cannot inherit native leaf eligibility");
    host.close();
}
}
int main() {
    try { retained_record_and_actual_plan(); allocation_failure_retries_without_publishing_failure(); native_error_identity_and_closed_adapter(); }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
    std::cout << "planning failure record tests passed\n";
}
