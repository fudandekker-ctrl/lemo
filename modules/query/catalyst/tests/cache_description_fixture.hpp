#include "lemo/execution/columnar.hpp"
#include "lemo/execution/input_adapter.hpp"
#include "lemo/execution/whole_stage_codegen_exec.hpp"
#pragma once
#include "lemo/execution/columnar/in_memory_relation.hpp"
#include "lemo/execution/empty_relation_exec.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/rdd/rdd_base.hpp"
namespace lemo::test::cache_description {
namespace c=lemo::catalyst;
class DescriptionCacheRuntime final : public lemo::execution::columnar::CacheRuntime {
    struct GCArgs {}; friend struct c::NodeFactory<DescriptionCacheRuntime>;
    static GCArgs prepare(c::PlanningOwnerAccess &) {return {};}
public:
    DescriptionCacheRuntime(c::PlanningOwnerAccess &a,GCArgs &&) noexcept:CacheRuntime(a){}
    using R=lemo::execution::PlanningRDD::Ptr; using S=lemo::storage::StorageLevel::Ptr;
    using Conf=lemo::sql::internal::SQLConf;
    R encode(R,const Attributes &,S,const Conf &,bool) const override {throw std::logic_error("unexpected cache encode");}
    R filter(R,const std::vector<lemo::execution::columnar::CacheBatchFilter::Ptr> &,const Attributes &) const override {throw std::logic_error("unexpected cache filter");}
    R decode(R,const Attributes &,const Attributes &,const Conf &,bool,lemo::execution::SparkPlan::Ptr) const override {throw std::logic_error("unexpected cache decode");}
    R persist(R,S,const std::string &,const lemo::execution::columnar::CacheStatisticsCounters &) const override {throw std::logic_error("unexpected cache persist");}
    void unpersist(R,bool) const override {throw std::logic_error("unexpected cache unpersist");}
    R with_scan_metrics(R,const lemo::execution::columnar::CacheScanCounters &,bool) const override {throw std::logic_error("unexpected cache scan");}
};
class DescriptionCacheSession final : public lemo::execution::QueryExecutionSession {
    struct GCArgs {cppgc::Member<const lemo::execution::columnar::CacheRuntime> runtime;}; friend struct c::NodeFactory<DescriptionCacheSession>;
    static GCArgs prepare(c::PlanningOwnerAccess &a,lemo::execution::columnar::CacheRuntime::Ptr r) {return {a.member(r)};}
public:
    DescriptionCacheSession(c::PlanningOwnerAccess &a,GCArgs &&args) noexcept:QueryExecutionSession(a),runtime_(args.runtime){}
    std::unique_ptr<ActiveScope> activate() const override {throw std::logic_error("unexpected cache session activation");}
    c::PlanningBorrow<const c::Analyzer> analyzer() const override {throw std::logic_error("unexpected cache analyzer");}
    c::PlanningBorrow<const c::Optimizer> optimizer() const override {throw std::logic_error("unexpected cache optimizer");}
    c::PlanningBorrow<const lemo::execution::SparkPlanner> planner() const override {throw std::logic_error("unexpected cache planner");}
    std::shared_ptr<const lemo::sql::internal::SQLConf> sql_conf() const override {return lemo::sql::internal::SQLConf::get();}
    LogicalRules plan_normalization_rules() const override {throw std::logic_error("unexpected cache normalization");}
    bool unsupported_operation_check_enabled() const override {return false;}
    void check_for_batch(LogicalPtr) const override {throw std::logic_error("unexpected cache batch check");}
    void analysis_error(c::PlanningBorrow<const lemo::execution::QueryExecution>,c::PlanningFailure::Ptr) const override {throw std::logic_error("unexpected cache analysis error");}
    std::shared_ptr<lemo::SparkContext> spark_context() const override {
        class Context final : public lemo::SparkContext {
        public: int32_t new_rdd_id() override {throw std::logic_error("metadata fixture must not create RDDs");}
            std::shared_ptr<lemo::ContextCleaner> cleaner() const override {return {};}
        };
        return std::make_shared<Context>();
    }
    lemo::execution::columnar::CacheRuntime::Ptr cache_runtime() const override {return c::CurrentAccess::get().local(runtime_);}
    void Trace(cppgc::Visitor *v) const override {QueryExecutionSession::Trace(v);v->Trace(runtime_);}
private: cppgc::Member<const lemo::execution::columnar::CacheRuntime> runtime_;
};

// A real transition marker for source tree-shape/observation tests only.
// It never implements row conversion, codegen, a cache payload or an RDD.
class DescriptionColumnarTransition final : public lemo::execution::ColumnarToRowTransition {
    struct GCArgs { GCBase base; bool fail_display; bool fail_mode; };
    friend struct c::NodeFactory<DescriptionColumnarTransition>;
    static GCArgs prepare(c::PlanningOwnerAccess &access, Ptr child, bool fail_display = false, bool fail_mode = false) {
        return {prepare_base(access, child), fail_display, fail_mode};
    }
public:
    DescriptionColumnarTransition(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : ColumnarToRowTransition(access, std::move(args.base)), fail_display_(args.fail_display), fail_mode_(args.fail_mode) {}
    Attributes output() const override { return child()->output(); }
    bool supports_columnar() const override { if (fail_mode_) throw std::runtime_error("cache mode unavailable"); return false; }
    std::string simple_string(int32_t = 25) const override { if (fail_display_) throw std::runtime_error("cache display unavailable"); return "DescriptionColumnarTransition"; }
    std::string node_name() const override { return "DescriptionColumnarTransition"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override { auto access = c::CurrentAccess::get(); return c::NodeFactory<DescriptionColumnarTransition>::make(access, children.at(0), fail_display_, fail_mode_); }
    Ptr copy_with_expressions(Expressions) const override { return copy_with_children({child()}); }
    bool same_parameters(const lemo::execution::SparkPlan &p) const override { const auto &other = static_cast<const DescriptionColumnarTransition &>(p); return fail_display_ == other.fail_display_ && fail_mode_ == other.fail_mode_; }
    size_t parameter_hash() const override { return size_t(fail_display_) + 2 * size_t(fail_mode_); }
    lemo::execution::PlanningRDD::Ptr do_execute() const override { throw std::logic_error("unexpected transition execution"); }
private:
    const bool fail_display_, fail_mode_;
};

inline auto make_relation(c::PlanningOwnerAccess &access,c::LogicalPlan::Attributes attributes) {
    namespace col=lemo::execution::columnar;
    const auto runtime=c::NodeFactory<DescriptionCacheRuntime>::make(access);
    const auto session=c::NodeFactory<DescriptionCacheSession>::make(access,runtime);
    const auto serializer=c::NodeFactory<col::DefaultCachedBatchSerializer>::make(access,runtime);
    const auto logical=c::NodeFactory<c::LocalRelation>::make(access,attributes);
    const auto physical=c::NodeFactory<lemo::execution::EmptyRelationExec>::make(access,logical);
    const auto builder=c::NodeFactory<col::CachedRDDBuilder>::make(access,serializer,lemo::storage::StorageLevel::memory_only(),physical,std::optional<std::string>("cache table"),logical,session);
    return c::NodeFactory<col::InMemoryRelation>::make(access,attributes,builder,c::SortOrder::Ordering{});
}
}
