#include "gtest_runner.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/analysis/planning_failure.hpp"
#include "lemo/catalyst/analysis/planning_native_error.hpp"
#include "lemo/catalyst/analysis/planning_stage_state.hpp"
#include "lemo/catalyst/extended_analysis_exception.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include "lemo/catalyst/catalog/catalog_errors.hpp"
#include <atomic>
#include <iostream>
#include <system_error>

struct FailureTestFacts { std::atomic<int> calls{0}, destroyed{0}; };
class ReviewedNativeError;
namespace lemo::catalyst {
template<> struct NativeQualification<ReviewedNativeError> {
    static ReviewedNativeError prepare(ReviewedNativeError);
    static void validate(const ReviewedNativeError &) {}
};
}
class ReviewedNativeError : public std::runtime_error,
        public lemo::catalyst::PlanningNativeError<ReviewedNativeError> {
public:
    ReviewedNativeError() : std::runtime_error("reviewed native failure") {}
};
inline ReviewedNativeError lemo::catalyst::NativeQualification<ReviewedNativeError>::prepare(ReviewedNativeError value) {
    return value; // This exact error has only its standard-library message.
}
class ReviewedNativeLeaf;
namespace lemo::catalyst {
template<> struct NativeQualification<ReviewedNativeLeaf> {
    static ReviewedNativeLeaf prepare(ReviewedNativeLeaf);
    static void validate(const ReviewedNativeLeaf &) {}
};
}
class ReviewedNativeLeaf : public ReviewedNativeError {
public:
    bool is_exact_native_type() const noexcept override {
        return lemo::catalyst::PlanningNativeErrorAdapter<ReviewedNativeLeaf>::is_exact(*this);
    }
    void validate_native_error() const override {
        lemo::catalyst::PlanningNativeErrorAdapter<ReviewedNativeLeaf>::validate(*this);
    }
    const std::string label = "exact native leaf";
};
inline ReviewedNativeLeaf lemo::catalyst::NativeQualification<ReviewedNativeLeaf>::prepare(ReviewedNativeLeaf value) { return value; }
class UnknownNativeLeaf final : public ReviewedNativeLeaf {};
class UnknownDerivedError final : public ReviewedNativeError {};

class ExternalNativeTestError;
namespace lemo::catalyst {
template<> struct ExternalPlanningNativeErrorQualification<ExternalNativeTestError> {
    static bool allows(const ExternalNativeTestError &);
};
}
std::atomic<bool> reject_external_domain{false}, fail_external_validation_allocation{false};
// No project Source/CRTP; this stands for one separately reviewed stock type.
class ExternalNativeTestError : public std::runtime_error {
public:
    explicit ExternalNativeTestError(int code) : std::runtime_error("external native payload"), code(code) {}
    const int code;
};
inline bool lemo::catalyst::ExternalPlanningNativeErrorQualification<ExternalNativeTestError>::allows(
        const ExternalNativeTestError &original) {
    if (fail_external_validation_allocation) throw std::bad_alloc();
    return original.code==7 && !reject_external_domain;
}
class UnknownExternalNativeError final : public ExternalNativeTestError {
public:
    explicit UnknownExternalNativeError(lemo::catalyst::PlanningFailureHandle hidden)
        : ExternalNativeTestError(7), hidden_(std::move(hidden)) {}
private:
    lemo::catalyst::PlanningFailureHandle hidden_;
};

namespace {
using namespace lemo::catalyst;
using namespace lemo::execution;
class ScopedFlag {
public:
    explicit ScopedFlag(std::atomic<bool> &flag) : flag_(flag), previous_(flag.exchange(true)) {}
    ~ScopedFlag() { flag_.store(previous_); }
private:
    std::atomic<bool> &flag_;
    const bool previous_;
};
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
    friend struct lemo::catalyst::NodeFactory<FailureCache>;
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
        try { host.invoke([&](PlanningOwnerAccess &access) {
            access.borrow(cache)->value();
            throw std::runtime_error("cached analysis failure unexpectedly returned a value");
        }); }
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
        auto original_pointer = std::make_exception_ptr(original);
        auto record = PlanningFailure::capture(access, original_pointer);
        check(!record->matches_native_exception(original_pointer), "structured facade exceptions must not become native eptr identity fields");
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
    lemo::execution::PlanningRoot<const LogicalPlan> actual;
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

static_assert(!std::is_default_constructible_v<PlanningNativeErrorWitness> &&
    !std::is_constructible_v<PlanningNativeErrorWitness,std::exception_ptr>, "native witnesses cannot be forged from an unchecked eptr");
static_assert(!PlanningFieldTraits<PlanningNativeErrorWitness>::allowed,
    "the witness is not a generic field eligibility escape hatch");
void external_native_witness_preserves_original_object() {
    PlanningHeapHost host;
    auto original=std::make_exception_ptr(ExternalNativeTestError(7));
    const void *object=nullptr;
    try {std::rethrow_exception(original);}catch(const ExternalNativeTestError &error){object=dynamic_cast<const void *>(&error);}
    auto witness=PlanningNativeErrorWitness::certify<ExternalNativeTestError>(original);
    PlanningFailureHandle retained;
    host.invoke([&](PlanningOwnerAccess &access){
        auto failure=PlanningFailure::capture_native(access,original,witness);
        check(failure->matches_native_exception(original) && !failure->matches_native_exception({}),
            "native failure identity matcher must directly compare the retained exception pointer");
        retained=PlanningFailure::export_handle(access,failure);
    });
    host.collect();
    std::exception_ptr received;
    try {retained.rethrow();}catch(const ExternalNativeTestError &error){
        check(typeid(error)==typeid(ExternalNativeTestError) && dynamic_cast<const void *>(&error)==object && error.code==7,
            "external native replay copies or slices the authenticated original object");
        received=std::current_exception();
    }
    check(received==original,"external native record must rethrow the same runtime exception allocation across collection");
    host.invoke([&](PlanningOwnerAccess &access){
        auto same=PlanningFailure::import_handle(access,retained);
        check(same->matches_native_exception(received),"external native record loses its original eptr after facade replay");
    });
    received={};
    try {host.invoke([&](PlanningOwnerAccess &access){(void)PlanningFailure::capture(access,original);});}
    catch(...){received=std::current_exception();}
    check(received==original,"a local external witness must not silently register its type for generic capture");
    auto other=std::make_exception_ptr(ExternalNativeTestError(7));
    try {host.invoke([&](PlanningOwnerAccess &access){(void)PlanningFailure::capture_native(access,other,witness);});}
    catch(...){received=std::current_exception();}
    check(received==other,"a witness for another exception allocation cannot certify this pointer/object");
    {
        ScopedFlag rejected_domain(reject_external_domain);
        try {host.invoke([&](PlanningOwnerAccess &access){(void)PlanningFailure::capture_native(access,original,witness);});}
        catch(...){received=std::current_exception();}
    }
    check(received==original,"record publication must revalidate the original object's certified domain");
    bool allocation_failed=false;
    {
        ScopedFlag allocation_fault(fail_external_validation_allocation);
        try {host.invoke([&](PlanningOwnerAccess &access){(void)PlanningFailure::capture_native(access,original,witness);});}
        catch(const std::bad_alloc &){allocation_failed=true;}
    }
    check(allocation_failed,"qualification allocation failure must remain retryable rather than being replaced or cached");
    retained={};host.collect();host.close();
}
void external_native_witness_rejects_unknown_graph_and_nested_payloads() {
    PlanningHeapHost host;
    std::exception_ptr unknown;
    host.invoke([&](PlanningOwnerAccess &access){
        auto root=PlanningFailure::export_handle(access,PlanningFailure::capture(access,
            std::make_exception_ptr(std::runtime_error("hidden managed failure root"))));
        unknown=std::make_exception_ptr(UnknownExternalNativeError(root));
    });
    std::exception_ptr received;
    try {(void)PlanningNativeErrorWitness::certify<ExternalNativeTestError>(unknown);}catch(...){received=std::current_exception();}
    check(received==unknown,"an unknown external derived type with a hidden GC root cannot inherit a stock type witness");
    auto outside=std::make_exception_ptr(ExternalNativeTestError(8));
    try {(void)PlanningNativeErrorWitness::certify<ExternalNativeTestError>(outside);}catch(...){received=std::current_exception();}
    check(received==outside,"an exact external type outside the closed payload domain must propagate its original exception");
    std::exception_ptr nested;
    try {throw std::runtime_error("nested source");}catch(...){
        try {std::throw_with_nested(ExternalNativeTestError(7));}catch(...){nested=std::current_exception();}
    }
    try {(void)PlanningNativeErrorWitness::certify<ExternalNativeTestError>(nested);}catch(...){received=std::current_exception();}
    check(received==nested,"throw_with_nested stock wrappers are unknown dynamic types, not reviewed native leaves");
    rejects([&]{host.close();}); // The rejected original still owns its explicit hidden Root.
    unknown={};received={};outside={};nested={};host.collect();host.close();
}

class RootBearingCategory final : public std::error_category {
public:
    explicit RootBearingCategory(PlanningFailureHandle root) : root_(std::move(root)) {}
    const char *name() const noexcept override { return "root-bearing custom category"; }
    std::string message(int) const override { return "unreviewed category payload"; }
private:
    PlanningFailureHandle root_;
};
void system_error_requires_stock_category_provenance() {
    PlanningHeapHost host;
    for (const auto *stock : {&std::generic_category(), &std::system_category()}) {
        auto original = std::make_exception_ptr(std::system_error(std::error_code(7,*stock),"stock native category"));
        std::exception_ptr received;
        try { host.invoke([&](PlanningOwnerAccess &access) {
            auto record=PlanningFailure::capture(access,original);PlanningFailure::rethrow(access,record);
        }); } catch (...) { received=std::current_exception(); }
        check(received==original,"standard generic/system native categories lost original exception identity");
    }
    std::shared_ptr<RootBearingCategory> category;
    host.invoke([&](PlanningOwnerAccess &access) {
        category = std::make_shared<RootBearingCategory>(PlanningFailure::export_handle(access,
            PlanningFailure::capture(access, std::make_exception_ptr(std::runtime_error("actual category Root")))));
    });
    auto original = std::make_exception_ptr(std::system_error(std::error_code(7,*category),"custom native category"));
    std::exception_ptr received;
    try { host.invoke([&](PlanningOwnerAccess &access) { (void)PlanningFailure::capture(access,original); }); }
    catch (...) { received=std::current_exception(); }
    check(received==original,"exact system_error cannot hide an unreviewed virtual category behind builtin eligibility");
    rejects([&]{host.close();});
    original={};received={};category.reset();host.collect();host.close();
}

}

TEST(PlanningFailureRecord, RetainedRecordAndActualPlan) {
    retained_record_and_actual_plan();
}

TEST(PlanningFailureRecord, AllocationFailureRetriesWithoutPublishingFailure) {
    allocation_failure_retries_without_publishing_failure();
}

TEST(PlanningFailureRecord, NativeErrorIdentityAndClosedAdapter) {
    native_error_identity_and_closed_adapter();
}

TEST(PlanningFailureRecord, SingleSourceNativeLeafPreservesExactException) {
    single_source_native_leaf_preserves_exact_exception();
}

TEST(PlanningFailureRecord, ActualCatalogFailureHierarchy) {
    actual_catalog_failure_hierarchy();
}

TEST(PlanningFailureRecord, CatalogLeafPreservesActualPlanCauseAndOrigin) {
    catalog_leaf_preserves_actual_plan_cause_and_origin();
}

TEST(PlanningFailureRecord, ExternalNativeWitnessPreservesOriginalObject) {
    external_native_witness_preserves_original_object();
}

TEST(PlanningFailureRecord, ExternalNativeWitnessRejectsUnknownGraphAndNestedPayloads) {
    external_native_witness_rejects_unknown_graph_and_nested_payloads();
}

TEST(PlanningFailureRecord, SystemErrorRequiresStockCategoryProvenance) {
    system_error_requires_stock_category_provenance();
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
