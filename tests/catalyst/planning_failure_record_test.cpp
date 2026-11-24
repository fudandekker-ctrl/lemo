#include "cspark/catalyst/analysis/planning_failure.hpp"
#include "cspark/catalyst/analysis/planning_native_error.hpp"
#include "cspark/catalyst/analysis/planning_stage_state.hpp"
#include "cspark/catalyst/extended_analysis_exception.hpp"
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/catalyst/catalog/catalog_errors.hpp"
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
class ReviewedNativeLeaf;
namespace cspark::catalyst {
template<> struct NativeQualification<ReviewedNativeLeaf> {
    static ReviewedNativeLeaf prepare(ReviewedNativeLeaf);
    static void validate(const ReviewedNativeLeaf &) {}
};
}
class ReviewedNativeLeaf : public ReviewedNativeError {
public:
    bool is_exact_native_type() const noexcept override {
        return cspark::catalyst::PlanningNativeErrorAdapter<ReviewedNativeLeaf>::is_exact(*this);
    }
    void validate_native_error() const override {
        cspark::catalyst::PlanningNativeErrorAdapter<ReviewedNativeLeaf>::validate(*this);
    }
    const std::string label = "exact native leaf";
};
inline ReviewedNativeLeaf cspark::catalyst::NativeQualification<ReviewedNativeLeaf>::prepare(ReviewedNativeLeaf value) { return value; }
class UnknownNativeLeaf final : public ReviewedNativeLeaf {};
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
    auto cache = host.export_root([&](PlanningOwnerAccess &access) {
        auto plan = NodeFactory<OneRowRelation>::make(access);
        return NodeFactory<FailureCache>::make(access, access.cast<const LogicalPlan>(plan), 0);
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
    auto cache = host.export_root([&](PlanningOwnerAccess &access) {
        auto plan = NodeFactory<OneRowRelation>::make(access);
        return NodeFactory<FailureCache>::make(access, access.cast<const LogicalPlan>(plan), 1);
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
void single_source_native_leaf_preserves_exact_exception() {
    PlanningHeapHost host;
    const auto original = std::make_exception_ptr(ReviewedNativeLeaf());
    std::exception_ptr received;
    try { host.invoke([&](PlanningOwnerAccess &access) {
        auto record = PlanningFailure::capture(access, original);
        PlanningFailure::rethrow(access, record);
    }); } catch (const ReviewedNativeError &error) {
        check(typeid(error) == typeid(ReviewedNativeLeaf), "native replay preserves reviewed descendant dynamic type through original parent catch");
        check(dynamic_cast<const ReviewedNativeLeaf &>(error).label == "exact native leaf", "native leaf fields are not sliced");
        received = std::current_exception();
    }
    check(received == original, "one inherited Source preserves original native exception pointer");
    const auto unknown = std::make_exception_ptr(UnknownNativeLeaf());
    try { host.invoke([&](PlanningOwnerAccess &access) { (void)PlanningFailure::capture(access, unknown); }); }
    catch (...) { received = std::current_exception(); }
    check(received == unknown, "a reviewed descendant cannot confer native eligibility on an unknown child");
    host.close();
}
template<class Leaf> void structured_catalog_leaf(Leaf original) {
    PlanningHeapHost host;
    uint64_t identity = 0;
    PlanningFailureHandle saved;
    try { host.invoke([&](PlanningOwnerAccess &access) {
        auto record = PlanningFailure::capture(access, std::make_exception_ptr(original));
        identity = record->identity();
        PlanningFailure::rethrow(access, record);
    }); } catch (const AnalysisException &error) {
        check(typeid(error) == typeid(Leaf), "structured replay preserves exact catalog leaf and its AnalysisException catch hierarchy");
        check(error.condition == original.condition && error.sql_state == original.sql_state &&
            error.parameters == original.parameters && error.get_simple_message() == original.get_simple_message(),
            "catalog leaf loses original structured fields");
        check(error.failure().identity() == identity, "leaf facade refers to its actual cached record");
        saved = error.failure();
    }
    check(bool(saved), "catalog replay did not throw its typed facade");
    host.collect();
    try { saved.rethrow(); } catch (const Leaf &error) {
        check(error.failure().identity() == identity, "catalog leaf repeated replay keeps its record identity across collection");
        host.invoke([&](PlanningOwnerAccess &access) {
            auto same = PlanningFailure::capture(access, std::make_exception_ptr(error));
            check(same->identity() == identity, "capturing the exact leaf facade imports the same record without a new snapshot");
        });
    }
    if constexpr (std::is_base_of_v<NoSuchDatabaseException, Leaf>) {
        try { saved.rethrow(); } catch (const NoSuchDatabaseException &error) {
            check(typeid(error)==typeid(Leaf), "namespace replay preserves the intermediate NoSuchDatabase catch hierarchy");
        }
    }
    saved = {}; host.collect(); host.close();
}
void catalog_leaf_preserves_actual_plan_cause_and_origin() {
    PlanningHeapHost host;
    PlanningFailureHandle retained;
    uint64_t identity=0, cause_identity=0;
    execution::PlanningRoot<const LogicalPlan> actual;
    try { host.invoke([&](PlanningOwnerAccess &access) {
        auto plan=NodeFactory<OneRowRelation>::make(access);
        actual=access.export_root(access.cast<const LogicalPlan>(plan));
        auto cause=PlanningFailure::capture(access,std::make_exception_ptr(std::runtime_error("catalog root cause")));
        cause_identity=cause->identity();
        Origin origin;origin.line=7;origin.start_position=9;
        origin.sql_text=std::make_shared<const std::u16string>(u"missing table");
        NoSuchTableException error("TABLE_OR_VIEW_NOT_FOUND","42P01",{{"relationName","`db`.`table`"}},origin,
            "table failure",PlanningFailure::export_handle(access,cause));
        auto first=PlanningFailure::capture(access,std::make_exception_ptr(error));
        auto record=PlanningFailure::from_fields(access,*first->value(),access.cast<const AnyTreeNode>(plan),first->cause(),
            {PlanningFailureKind::Analysis,+[](PlanningFailureHandle handle){throw NoSuchTableException(std::move(handle));}});
        identity=record->identity();PlanningFailure::rethrow(access,record);
    }); } catch(const NoSuchTableException &error) {
        check(error.origin.line==7 && error.origin.start_position==9 && error.origin.sql_text &&
            *error.origin.sql_text==u"missing table", "exact catalog facade loses structured source location");
        check(error.cause.identity()==cause_identity,"exact catalog facade loses actual cause record identity");
        retained=error.failure();
    }
    check(retained && retained.identity()==identity,"catalog actual-plan replay lost its same record facade");
    host.collect();
    auto facade_plan=retained.plan();
    host.invoke([&](PlanningOwnerAccess &access){
        check(access.same_identity(access.borrow(actual),access.borrow(facade_plan)),"catalog replay substitutes or clones its actual checked plan");
        try {retained.rethrow();}catch(const NoSuchTableException &error){
            auto same=PlanningFailure::capture(access,std::make_exception_ptr(error));
            check(same->identity()==identity && same->cause()->identity()==cause_identity &&
                access.same_identity(same->actual(),access.cast<const AnyTreeNode>(access.borrow(actual))),
                "catalog facade recapture loses plan/cause/record identity");
        }
    });
    actual.reset();facade_plan.reset();retained={};host.collect();host.close();
}

class UnknownTableLeaf final : public NoSuchTableException {
public:
    UnknownTableLeaf() : NoSuchTableException(std::vector<std::string>{"db", "table"}) {}
};
void actual_catalog_failure_hierarchy() {
    structured_catalog_leaf(NoSuchTableException(std::vector<std::string>{"db", "table"}));
    structured_catalog_leaf(NoSuchFunctionException("db", "function"));
    structured_catalog_leaf(NoSuchDatabaseException("DB_TEST", "42704", {{"database", "db"}}, Origin{}, "database failure"));
    structured_catalog_leaf(NoSuchNamespaceException(std::vector<std::string>{"db", "namespace"}));
    PlanningHeapHost host;
    auto unknown = std::make_exception_ptr(UnknownTableLeaf()); std::exception_ptr received;
    try { host.invoke([&](PlanningOwnerAccess &access) { (void)PlanningFailure::capture(access, unknown); }); }
    catch (...) { received = std::current_exception(); }
    check(received == unknown, "unknown catalog-derived payload is rethrown unchanged and cannot borrow its parent's adapter");
    auto catalog_error = std::make_exception_ptr(CatalogNotFoundException("missing.catalog"));
    try { host.invoke([&](PlanningOwnerAccess &access) {
        auto record = PlanningFailure::capture(access, catalog_error); PlanningFailure::rethrow(access, record);
    }); } catch (const NameResolutionError &error) {
        check(typeid(error) == typeid(CatalogNotFoundException) && error.condition == "CATALOG_NOT_FOUND" &&
            error.sql_state == "42P08" && error.parameters.at("catalogName") == "`missing`.`catalog`", "native catalog leaf keeps actual producer fields and parent catch");
        received = std::current_exception();
    }
    check(received == catalog_error, "native CatalogNotFound preserves the actual original exception pointer");
    host.close();
}

}
int main() {
    try { retained_record_and_actual_plan(); allocation_failure_retries_without_publishing_failure(); native_error_identity_and_closed_adapter(); single_source_native_leaf_preserves_exact_exception(); actual_catalog_failure_hierarchy(); catalog_leaf_preserves_actual_plan_cause_and_origin(); }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
    std::cout << "planning failure record tests passed\n";
}
