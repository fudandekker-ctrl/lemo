#include "gtest_runner.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/query_execution.hpp"
#include "lemo/rdd/native_spark_context.hpp"
#include "lemo/execution/python/eval_python_exec.hpp"
#include "lemo/execution/python/batch_python_execs.hpp"
#include "lemo/execution/python/attach_distributed_sequence_exec.hpp"
#include "lemo/catalyst/plans/logical/attach_distributed_sequence.hpp"
#include "lemo/catalyst/plans/logical/python_batch_map_descriptions.hpp"
#include "lemo/catalyst/plans/logical/python_group_descriptions.hpp"
#include "lemo/catalyst/plans/logical/python_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/r_object_descriptions.hpp"
#include "lemo/execution/r_object_execs.hpp"
#include "lemo/execution/joins/cartesian_product_exec.hpp"
#include "lemo/execution/joins/broadcast_nested_loop_join_exec.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include "lemo/execution/experimental_methods.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/limit.hpp"
#include "lemo/execution/adaptive/logical_query_stage.hpp"
#include "lemo/execution/adaptive/logical_query_stage_strategy.hpp"
#include "lemo/execution/columnar/in_memory_scans.hpp"
#include "lemo/execution/rdd_scan_exec.hpp"
#include "lemo/execution/datasources/v2/data_source_v2_strategy.hpp"
#include "lemo/execution/datasources/v2/batch_scan_exec.hpp"
#include "lemo/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/plans/logical/return_answer.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <iostream>
#include <type_traits>
#include <atomic>
#include "managed_physical_fixture.hpp"
namespace {
namespace c=lemo::catalyst;namespace e=lemo::execution;
using lemo::test::physical::make;using lemo::test::physical::cast;
using LP=c::LogicalPlan::Ptr;using PP=e::SparkPlan::Ptr;using Candidates=std::vector<PP>;
void check(bool b,const char *m){if(!b)throw std::runtime_error(m);}
template<class F>void rejects(F f){try{f();}catch(const std::exception&){return;}throw std::runtime_error("expected planning rejection");}
template<class F> void rejects_provider(F action, const char *message) {
    try { action(); } catch (const std::invalid_argument &error) {
        if (std::string(error.what()).find(message) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("matched planning domain failed to reject its missing provider");
}
class Physical final:public e::SparkPlan {
    using StoredChildren=c::FieldCodec<Children>::Stored;using StoredAttrs=c::FieldCodec<Attributes>::Stored;
    struct GCArgs{PreparedOrigin origin;std::tuple<std::string,StoredChildren,StoredAttrs> fields;};friend struct c::NodeFactory<Physical>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,std::string name,Children children={},Attributes output={}){return {capture_origin(),{std::move(name),c::FieldCodec<Children>::store(access,children),c::FieldCodec<Attributes>::store(access,output)}};}
public:
    Physical(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkPlan(access,std::move(args.origin)),fields_(std::move(args.fields)){}
    c::PlanningChildrenView<const e::SparkPlan> children()const override{return member_view(fields_.get<1>());}
    Attributes output()const override{auto access=c::CurrentAccess::get();return c::FieldRead<StoredAttrs>::read(access,fields_.get<2>());}
    std::string node_name()const override{return fields_.get<0>();}std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
    void Trace(cppgc::Visitor *visitor)const override{SparkPlan::Trace(visitor);fields_.Trace(visitor);}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{return make<Physical>(node_name(),children,output());}
    Ptr copy_with_expressions(Expressions es)const override{check(es.empty(),"fixture has no expression fields");return copy_with_children(Children(children().begin(),children().end()));}
    bool same_parameters(const e::SparkPlan &p)const override{return node_name()==static_cast<const Physical&>(p).node_name();}
    size_t parameter_hash()const override{return std::hash<std::string>{}(node_name());}
    e::PlanningRDD::Ptr do_execute()const override{throw std::logic_error("no native execution provider in planner fixture");}
private:c::PlanningFields<std::string,StoredChildren,StoredAttrs> fields_;
};
class Strategy final:public e::SparkStrategy {
public:using Apply=c::PlanningClosure<Candidates(const Strategy&,const LP&)>;
private:
    using StoredApply=c::FieldCodec<Apply>::Stored;
    struct GCArgs{std::tuple<StoredApply> fields;};friend struct c::NodeFactory<Strategy>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Apply apply){return {{c::FieldCodec<Apply>::store(access,apply)}};}
public:
    Strategy(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkStrategy(access),fields_(std::move(args.fields)){}
    Candidates apply(const LP &p)const override{auto access=c::CurrentAccess::get();return c::FieldRead<StoredApply>::read(access,fields_.get<0>())(*this,p);}
    PP defer(const LP &p)const{return plan_later(p);}
    void Trace(cppgc::Visitor *visitor)const override{SparkStrategy::Trace(visitor);fields_.Trace(visitor);}
private:c::PlanningFields<StoredApply> fields_;
};
template<class Captures,class Fn>auto make_strategy(const Captures &captures,Fn function){auto access=c::CurrentAccess::get();return make<Strategy>(Strategy::Apply::make(access,captures,function));}
// Closed native finalization observation; no graph address, callback or root.
class LifeCount final {
public:
    LifeCount():value_(std::make_shared<std::atomic<int>>(0)){}
    void signal()const noexcept{++*value_;}int value()const noexcept{return value_->load();}
private:std::shared_ptr<std::atomic<int>> value_;
};
} // namespace
namespace lemo::catalyst {template<>struct NativeQualification<::LifeCount>{static ::LifeCount prepare(::LifeCount value){validate(value);return value;}static void validate(const ::LifeCount&) {}};}
namespace {
class Planner final:public e::SparkPlanner {
    using StoredStrategies=c::FieldCodec<std::vector<StrategyPtr>>::Stored;
    struct GCArgs{std::tuple<StoredStrategies,c::QualifiedNative<LifeCount>> fields;};friend struct c::NodeFactory<Planner>;
    static GCArgs prepare(e::PlanningOwnerAccess &,LifeCount life={}){return {{StoredStrategies{},c::qualify_native(std::move(life))}};}
public:
    Planner(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkPlanner(access),fields_(std::move(args.fields)){}
    ~Planner()noexcept override{fields_.get<1>().get().signal();}
    void configured(std::vector<StrategyPtr> values)const{auto access=c::CurrentAccess::get();fields_.get<0>()=c::FieldCodec<std::vector<StrategyPtr>>::store(access,values);}
    std::vector<StrategyPtr> strategies()const override{auto access=c::CurrentAccess::get();return c::FieldRead<StoredStrategies>::read(access,fields_.get<0>());}
    Placeholders placeholders(const PP &p)const{return collect_placeholders(p);}
    void Trace(cppgc::Visitor *visitor)const override{SparkPlanner::Trace(visitor);fields_.Trace(visitor);}
private:mutable c::PlanningFields<StoredStrategies,c::QualifiedNative<LifeCount>> fields_;
};
class TraceState final:public e::PlanningHeapObject {
    using Visits=c::FieldCodec<std::vector<LP>>::Stored;
    struct GCArgs{};friend struct c::NodeFactory<TraceState>;static GCArgs prepare(e::PlanningOwnerAccess &){return {};}
public:
    using Ptr=e::PlanningBorrow<const TraceState>;
    TraceState(e::PlanningOwnerAccess &access,GCArgs &&)noexcept:PlanningHeapObject(access),fields_(std::make_tuple(Visits{},cppgc::Member<const e::SparkPlan>{},0)){}
    void visit(LP plan)const{auto access=c::CurrentAccess::get();fields_.get<0>().push_back(access.member(plan));}
    std::vector<LP> visits()const{auto access=c::CurrentAccess::get();return c::FieldRead<Visits>::read(access,fields_.get<0>());}
    void produced(PP plan)const{auto access=c::CurrentAccess::get();fields_.get<1>()=access.member(plan);}
    PP produced()const{return c::CurrentAccess::get().local(fields_.get<1>());}
    int &late_calls()const{return fields_.get<2>();}
    void Trace(cppgc::Visitor *visitor)const override{PlanningHeapObject::Trace(visitor);fields_.Trace(visitor);}
private:mutable c::PlanningFields<Visits,cppgc::Member<const e::SparkPlan>,int> fields_;
};
class HintHandler final : public c::HintErrorHandler {
    struct GCArgs{};friend struct c::NodeFactory<HintHandler>;static GCArgs prepare(e::PlanningOwnerAccess &){return {};}
public:
    HintHandler(e::PlanningOwnerAccess &access,GCArgs &&)noexcept:HintErrorHandler(access){}
    void hint_not_recognized(const std::string &, const std::vector<c::Expression::Ptr> &) const override { throw std::logic_error("unexpected hint"); }
    void hint_relations_not_found(const std::string &, const std::vector<std::any> &, const std::set<std::vector<std::string>> &) const override { throw std::logic_error("unexpected hint"); }
    void join_not_found_for_join_hint(const c::HintInfo &) const override { throw std::logic_error("unexpected hint"); }
    void join_hint_not_supported(const c::HintInfo &, const std::string &) const override { throw std::logic_error("unexpected hint"); }
    void hint_overridden(const c::HintInfo &) const override { throw std::logic_error("unexpected hint"); }
};
class Backend final : public e::SparkPlannerBackend {
    using Aggregate = c::PlanningClosure<PP(e::aggregate::AggregateExecRequest)>;
    using Normalize = c::PlanningClosure<c::Expression::Ptr(const c::Expression::Ptr &)>;
    using Default = c::PlanningClosure<e::PlanningBorrow<const c::Literal>(const c::Expression::Ptr &)>;
    using Hash = c::PlanningClosure<bool(const c::Expression::Ptr &)>;
    using Order = c::PlanningClosure<bool(const c::Expression::Children &)>;
    using AggregateStored = c::FieldCodec<Aggregate>::Stored;
    using NormalizeStored = c::FieldCodec<Normalize>::Stored;
    using DefaultStored = c::FieldCodec<Default>::Stored;
    using HashStored = c::FieldCodec<Hash>::Stored;
    using OrderStored = c::FieldCodec<Order>::Stored;
    using Fields = c::PlanningFields<cppgc::Member<const c::HintErrorHandler>, AggregateStored,
        NormalizeStored, DefaultStored, HashStored, OrderStored, int, int, int>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<Backend>;
    static GCArgs prepare(e::PlanningOwnerAccess &access) {
        return {Fields(std::make_tuple(access.member(make<HintHandler>()),
            c::FieldCodec<Aggregate>::store(access, Aggregate{}),
            c::FieldCodec<Normalize>::store(access, Normalize{}),
            c::FieldCodec<Default>::store(access, Default{}),
            c::FieldCodec<Hash>::store(access, Hash{}),
            c::FieldCodec<Order>::store(access, Order{}), 0, 0, 0))};
    }
public:
    Backend(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : SparkPlannerBackend(access), fields_(std::move(args.fields)) {}
    PP make_aggregate(e::aggregate::AggregateExecRequest request) const override {
        auto access = c::CurrentAccess::get();
        return c::FieldRead<AggregateStored>::read(access, fields_.get<1>())(std::move(request));
    }
    c::Expression::Ptr normalize_key(const c::Expression::Ptr &key) const override {
        auto access = c::CurrentAccess::get();
        return c::FieldRead<NormalizeStored>::read(access, fields_.get<2>())(key);
    }
    e::PlanningBorrow<const c::Literal> default_literal(const c::Expression::Ptr &key) const override {
        ++fields_.get<6>();
        auto access = c::CurrentAccess::get();
        return c::FieldRead<DefaultStored>::read(access, fields_.get<3>())(key);
    }
    bool hash_key_supported(const c::Expression::Ptr &key) const override {
        ++fields_.get<7>();
        auto access = c::CurrentAccess::get();
        return c::FieldRead<HashStored>::read(access, fields_.get<4>())(key);
    }
    bool orderable_keys(const c::Expression::Children &keys) const override {
        ++fields_.get<8>();
        auto access = c::CurrentAccess::get();
        return c::FieldRead<OrderStored>::read(access, fields_.get<5>())(keys);
    }
    int default_calls() const { return fields_.get<6>(); }
    int hash_calls() const { return fields_.get<7>(); }
    int order_calls() const { return fields_.get<8>(); }
    e::PlanningBorrow<const c::HintErrorHandler> hint_error_handler() const override {
        return c::CurrentAccess::get().local(fields_.get<0>());
    }
    void Trace(cppgc::Visitor *visitor) const override { SparkPlannerBackend::Trace(visitor); fields_.Trace(visitor); }
private:
    mutable Fields fields_;
};
auto backend(){return make<Backend>();}
class AssembledPlanner final:public e::SparkPlanner {
    using StoredStrategies=c::FieldCodec<std::vector<StrategyPtr>>::Stored;
    struct GCArgs{GCBase base;};friend struct c::NodeFactory<AssembledPlanner>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,e::SparkPlannerSettings settings,lemo::sql::ExperimentalMethods::Ptr methods){return {prepare_planner(access,std::move(settings),backend(),methods)};}
public:
    AssembledPlanner(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkPlanner(access,std::move(args.base)),fields_(std::make_tuple(StoredStrategies{})){}
    void extra(std::vector<StrategyPtr> values)const{auto access=c::CurrentAccess::get();fields_.get<0>()=c::FieldCodec<std::vector<StrategyPtr>>::store(access,values);}
    std::vector<StrategyPtr> extra_planning_strategies()const override{auto access=c::CurrentAccess::get();return c::FieldRead<StoredStrategies>::read(access,fields_.get<0>());}
    void Trace(cppgc::Visitor *visitor)const override{SparkPlanner::Trace(visitor);fields_.Trace(visitor);}
private:mutable c::PlanningFields<StoredStrategies> fields_;
};
// Metadata-only source: reaching to_batch would be an erroneous read during
// planning. No fake reader or data-producing backend is supplied by this test.
class PlanningScan final : public c::Scan {
    struct GCArgs{std::tuple<c::QualifiedNative<c::PlanSchema>,int> fields;};friend struct c::NodeFactory<PlanningScan>;
    static GCArgs prepare(e::PlanningOwnerAccess &,c::PlanSchema schema){return {{c::qualify_native(std::move(schema)),0}};}
public:
    PlanningScan(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:Scan(access),fields_(std::move(args.fields)){}
    c::PlanSchema read_schema() const override { return fields_.get<0>().get(); }
    c::Batch::Ptr to_batch() const override {
        ++batch_calls();
        throw std::logic_error("planning must not create a source reader");
    }
    int &batch_calls()const{return fields_.get<1>();}
private:
    mutable c::PlanningFields<c::QualifiedNative<c::PlanSchema>,int> fields_;
};
class PlanningTable final : public c::Table {
    struct GCArgs{};friend struct c::NodeFactory<PlanningTable>;static GCArgs prepare(e::PlanningOwnerAccess &){return {};}
public:
    PlanningTable(e::PlanningOwnerAccess &access,GCArgs &&)noexcept:Table(access){}
    std::string name() const override { return "planning_scan"; }
    c::PlanSchema schema() const override { return {{{"key", duckdb::LogicalType::BOOLEAN, true, {}, {}}}}; }
    std::vector<c::Column::Ptr> columns() const override {
        auto access=c::CurrentAccess::get();return {c::Column::create(access,"key", c::AnnotatedType(duckdb::LogicalType::BOOLEAN), true)};
    }
    std::set<c::TableCapability> capabilities() const override { return {c::TableCapability::BATCH_READ}; }
};
void default_scan_planning() {
    auto access=c::CurrentAccess::get();
    auto table = make<PlanningTable>();
    auto source = c::DataSourceV2Relation::create(access,table);
    auto scan = make<PlanningScan>(table->schema());
    auto relation = make<c::DataSourceV2ScanRelation>(source, scan, source->output());
    auto filtered = make<c::Filter>(source->output()[0], relation);
    auto alias = make<c::Alias>(source->output()[0], "result");
    auto logical = make<c::Project>(c::Project::ProjectList{alias}, filtered);
    auto planner = make<e::SparkPlanner>(e::SparkPlannerSettings{}, backend(),
        make<lemo::sql::ExperimentalMethods>());
    auto result = planner->plan(make<c::ReturnAnswer>(logical)).next();
    auto project = cast<e::ProjectExec>(result);
    check(bool(project), "default planner selects V2 scan and retains projection");
    auto filter = cast<e::FilterExec>(project->child());
    check(bool(filter), "default source planning retains residual Filter");
    auto physical_scan = cast<e::datasources::v2::BatchScanExec>(filter->child());
    check(physical_scan && physical_scan->scan() == scan && physical_scan->table() == table &&
        physical_scan->output() == source->output() && project->project_list()[0] == alias &&
        filter->condition() == source->output()[0] && result->logical_link() == logical,
        "real default ScanRelation consumer preserves source, residuals and output identities");
    check(scan->batch_calls() == 0, "default planning does not materialize or read input partitions");
    rejects([&] { planner->plan(source); });
}
void assembled_strategy_order() {
    auto experimental = make<lemo::sql::ExperimentalMethods>();
    e::SparkPlannerSettings settings;
    settings.join_selection.join_selection.num_shuffle_partitions = 17;
    auto planner = make<AssembledPlanner>(settings, experimental);
    settings.join_selection.join_selection.num_shuffle_partitions = 1;
    check(planner->num_partitions() == 17, "planner owns immutable session settings snapshot");
    auto sequence = planner->strategies();
    check(sequence.size() == 10 && bool(cast<e::adaptive::LogicalQueryStageStrategy>(sequence[0])) &&
        bool(cast<e::PythonEvals>(sequence[1])) && bool(cast<e::datasources::v2::DataSourceV2Strategy>(sequence[2])) &&
        bool(cast<e::SpecialLimits>(sequence[3])) && bool(cast<e::Aggregation>(sequence[4])) &&
        bool(cast<e::Window>(sequence[5])) && bool(cast<e::WindowGroupLimit>(sequence[6])) &&
        bool(cast<e::JoinSelection>(sequence[7])) && bool(cast<e::columnar::InMemoryScans>(sequence[8])) &&
        bool(cast<e::BasicOperators>(sequence[9])),
        "source AQE stage strategy precedes ordinary planning and preserves the implemented source order");
    auto local = make<c::LocalRelation>(c::LogicalPlan::Attributes{});
    const auto stage_physical = make<Physical>("materialized");
    const auto stage_logical = make<e::adaptive::LogicalQueryStage>(local, stage_physical);
    const auto stage_candidates = sequence.front()->apply(stage_logical);
    check(stage_candidates.size() == 1 && stage_candidates.front() == stage_physical,
        "default stage strategy must preserve the actual physical plan of LogicalQueryStage");
    rejects([&] { (void)planner->plan(stage_logical).next(); }); // Only the actual AQE owner may install stage back-links.
    auto first = make<Physical>("experimental"), second = make<Physical>("extension");
    auto user = make_strategy(std::tuple<PP>{first},+[](e::PlanningOwnerAccess &,const std::tuple<PP> &caps,const Strategy &,const LP &)->Candidates{return {std::get<0>(caps)};});
    auto extra = make_strategy(std::tuple<PP>{second},+[](e::PlanningOwnerAccess &,const std::tuple<PP> &caps,const Strategy &,const LP &)->Candidates{return {std::get<0>(caps)};});
    experimental->set_extra_strategies({user, user}); planner->extra({extra});
    sequence = planner->strategies();
    check(sequence.size() == 13 && sequence[0] == user && sequence[1] == user && sequence[2] == extra,
        "experimental then extension then defaults preserves duplicates and order");
    auto old_cursor = planner->plan(local);
    experimental->set_extra_strategies({});
    check(old_cursor.next() == first && planner->plan(local).next() == second,
        "new planning reads replaced experimental list while existing cursor retains its sequence");
    planner->extra({});
    auto filter = make<c::Filter>(c::Literal::true_literal(), local);
    auto project = make<c::Project>(c::Project::ProjectList{}, filter);
    auto planned = planner->plan(make<c::ReturnAnswer>(project)).next();
    check(bool(cast<e::ProjectExec>(planned)) && bool(cast<e::FilterExec>(planned->children()[0])) &&
        planned->logical_link() == project, "real default strategies recursively plan relational input and preserve links");
    check(bool(cast<e::RDDScanExec>(planner->plan(make<c::OneRowRelation>()).next())),
        "ordinary OneRowRelation retains its existing RDDScan plan with the default stage strategy installed");
    rejects([&] { make<e::SparkPlanner>(e::SparkPlannerSettings{}, backend(), nullptr); });
    // Only the actual diagnostic handler is supplied. No fake key/hash/default
    // or aggregate providers are needed for the unrelated permanent read path.
    auto partial_backend = backend();
    auto read_only = make<e::SparkPlanner>(e::SparkPlannerSettings{}, partial_backend, experimental);
    check(bool(read_only->plan(project).next()), "read Planner accepts absent Aggregate/Join providers");
    auto aggregate = make<c::Aggregate>(c::Expression::Children{}, c::Aggregate::AggregateList{}, local);
    auto join = make<c::Join>(local, local, make<c::Inner>(), std::nullopt, c::JoinHint::NONE);
    rejects_provider([&] { read_only->plan(aggregate).next(); }, "missing planning callback");
    // Fixed SparkStrategies non-equi selection uses size/hints, without
    // consuming hash/order/default roles that are unrelated to this branch.
    auto non_equi = read_only->plan(join).next();
    check((cast<e::joins::CartesianProductExec>(non_equi) ||
        cast<e::joins::BroadcastNestedLoopJoinExec>(non_equi)) &&
        partial_backend->default_calls() == 0 && partial_backend->hash_calls() == 0 &&
        partial_backend->order_calls() == 0,
        "non-equi selection succeeds without consuming absent hash/order/default roles");
    auto left_key = make<c::AttributeReference>("left_key", duckdb::LogicalType::BOOLEAN);
    auto right_key = make<c::AttributeReference>("right_key", duckdb::LogicalType::BOOLEAN);
    check(left_key->expr_id() != right_key->expr_id(), "equi negative uses distinct left/right expression identities");
    auto left = make<c::LocalRelation>(c::LogicalPlan::Attributes{left_key});
    auto right = make<c::LocalRelation>(c::LogicalPlan::Attributes{right_key});
    c::NativeComparisonBinding equality;
    equality.input_type = duckdb::LogicalType::BOOLEAN;
    equality.consistent = true;
    equality.volatile_expression = false;
    equality.can_throw = false;
    equality.null_intolerant = true;
    equality.substitution_safe = true;
    auto condition = make<c::EqualTo>(left_key, right_key, equality);
    auto equi = make<c::Join>(left, right, make<c::Inner>(), condition, c::JoinHint::NONE);
    rejects_provider([&] { read_only->plan(equi).next(); }, "missing planning callback");
    check(partial_backend->hash_calls() == 1 && partial_backend->default_calls() == 0 &&
        partial_backend->order_calls() == 0,
        "equi selection consumes the absent hash role and fails before unrelated providers");
    e::SparkPlannerSettings invalid;
    invalid.join_selection.join_selection.num_shuffle_partitions = 0;
    rejects([&] { make<e::SparkPlanner>(invalid, backend(), experimental); });
    invalid = e::SparkPlannerSettings{};
    invalid.leaf_node_default_parallelism = 0;
    rejects([&] { make<e::SparkPlanner>(invalid, backend(), experimental); });
    auto unconfigured = make<Planner>();
    rejects([&] { unconfigured->settings(); });
}
void scan_projection_contracts() {
    auto planner = make<e::SparkPlanner>(e::SparkPlannerSettings{}, backend(), make<lemo::sql::ExperimentalMethods>());
    auto a = make<c::AttributeReference>("a", duckdb::LogicalType::BOOLEAN);
    auto b = make<c::AttributeReference>("b", duckdb::LogicalType::BOOLEAN);
    e::SparkPlan::Attributes requested;
    auto scan = [&](const e::SparkPlan::Attributes &columns) -> PP { requested = columns; return make<Physical>("scan", Candidates{}, columns); };
    auto keep = [](const c::Expression::Children &predicates) { return predicates; };
    auto result = planner->prune_filter_project({b, a, b}, {a}, keep, scan);
    check(requested == e::SparkPlan::Attributes({b, a, b}) && bool(cast<e::FilterExec>(result)) &&
        !bool(cast<e::ProjectExec>(result)), "attribute-only scan preserves projection occurrence order and duplicates");
    result = planner->prune_filter_project({a}, {b}, [](const c::Expression::Children &) { return c::Expression::Children{}; }, scan);
    check(requested == e::SparkPlan::Attributes({a, b}) && bool(cast<e::ProjectExec>(result)) &&
        result->children()[0]->node_name() == "scan", "original filter references stay in scan even after pushed filter removal");
    auto alias = make<c::Alias>(a, "renamed");
    result = planner->prune_filter_project({alias}, {a, b}, keep, scan);
    auto project = cast<e::ProjectExec>(result);
    auto filter = cast<e::FilterExec>(result->children()[0]);
    auto conjunction = cast<c::And>(filter->condition());
    check(project && project->project_list()[0] == alias && requested == e::SparkPlan::Attributes({a, b}) &&
        conjunction && conjunction->children()[0] == a && conjunction->children()[1] == b,
        "alias identity requires Project and filter order follows source reduceLeft");
    result = planner->prune_filter_project({alias}, {a, b},
        [](const c::Expression::Children &predicates) { return c::Expression::Children{predicates.at(1)}; }, scan);
    project = cast<e::ProjectExec>(result);
    filter = cast<e::FilterExec>(result->children()[0]);
    check(project && project->project_list()[0] == alias && requested == e::SparkPlan::Attributes({a, b}) &&
        filter && filter->condition() == b && filter->child()->node_name() == "scan",
        "partial filter pushdown keeps the residual below the public alias projection");
    result = planner->prune_filter_project({}, {}, keep, scan);
    check(requested.empty() && result->node_name() == "scan", "zero-column scan remains valid");
    rejects([&] { planner->prune_filter_project({a}, {}, {}, scan); });
    rejects([&] { planner->prune_filter_project({a}, {}, keep, {}); });
    rejects([&] { planner->prune_filter_project({a}, {}, keep, [](const auto &) -> PP { return {}; }); });
    rejects([&] { planner->prune_filter_project({a}, {}, [](const auto &) { throw std::runtime_error("pruning failed"); return c::Expression::Children{}; }, scan); });
}
void source_nodes() {
    static_assert(!std::is_abstract_v<e::SparkPlanner>);
    auto one=make<c::OneRowRelation>();auto output=make<c::Alias>(c::Literal::true_literal(),"a");auto a=output->to_attribute();auto logical=make<c::Project>(c::Project::ProjectList{output},one);
    auto answer=make<c::ReturnAnswer>(logical);
    check(answer->children()[0]==logical && answer->output()[0]->fast_equals(*a) && answer->max_rows()==logical->max_rows(),"ReturnAnswer delegates source output and maxRows");
    check(answer->expressions().empty() && answer->clone()->fast_equals(*answer) && answer->output_ordering().empty(),"ReturnAnswer is a real unary LP without invented ordering");
    auto later=make<e::PlanLater>(logical),same=make<e::PlanLater>(logical);
    check(later->children().empty() && later->plan()==logical && later->output()[0]->fast_equals(*a) && later->produced_attributes().contains(*a),"PlanLater is physical leaf with logical Product field");
    check(later!=same && later->fast_equals(*same) && later->hash_code()==same->hash_code(),"placeholder identity distinct from case class equality");
    auto clone=cast<e::PlanLater>(later->clone());check(clone && clone->plan()==logical && clone->id()!=later->id(),"copy preserves logical field and refreshes physical lifecycle");
    rejects([&]{later->execute();});rejects([&]{later->execute_columnar();});rejects([&]{later->execute_broadcast<int>();});rejects([&]{make<e::PlanLater>(LP{});});
    auto planner=make<Planner>();auto pair=make<Physical>("pair",Candidates{later,same,later});
    auto placeholders=planner->placeholders(pair);
    check(placeholders.size()==3 && placeholders[0].first==later && placeholders[1].first==same && placeholders[2].first==later && placeholders[0].second==logical,"source collect preserves occurrence order, identities and duplicate pairs");
    check(planner->placeholders(later).size()==1 && later->subqueries().empty(),"root placeholder collected, logical Product field not a PlanExpression");
}
void recursive_planning_and_links() {
    auto one=make<c::OneRowRelation>();auto filter=make<c::Filter>(c::Literal::true_literal(),one);
    auto project=make<c::Project>(c::Project::ProjectList{},filter);auto answer=make<c::ReturnAnswer>(project);
    auto planner=make<Planner>();auto trace=make<TraceState>();
    using RecursiveCaptures=std::tuple<TraceState::Ptr,LP>;
    planner->configured({make_strategy(RecursiveCaptures{trace,one},+[](e::PlanningOwnerAccess &,const RecursiveCaptures &caps,const Strategy &strategy,const LP &p)->Candidates{
        auto trace=std::get<0>(caps);trace->visit(p);
        if(auto root=cast<c::ReturnAnswer>(p))return {strategy.defer(root->child())};
        if(auto project=cast<c::Project>(p))return {make<Physical>("projection",Candidates{strategy.defer(project->child())})};
        if(auto predicate=cast<c::Filter>(p))return {make<Physical>("filter",Candidates{strategy.defer(predicate->child())})};
        if(p==std::get<1>(caps)){trace->produced(make<Physical>("one"));return {trace->produced()};}return {};
    })});
    auto plans=planner->plan(answer);
    check(trace->visits()==std::vector<LP>({answer,project,filter,one}) && trace->produced() && !trace->produced()->logical_link(),"source availability checks recurse but logical link map waits for next");
    check(plans.has_next() && !trace->produced()->logical_link(),"hasNext does not tag lazy candidates");
    auto physical=plans.next();check(!plans.has_next() && planner->placeholders(physical).empty(),"real SparkPlanner expands every placeholder");
    check(physical->logical_link()==project && physical->children()[0]->logical_link()==filter && physical->children()[0]->children()[0]->logical_link()==one,"ReturnAnswer tags inner root; child direct logical boundaries survive ancestor tagging");
    check(physical->node_name()=="projection" && physical->children()[0]->node_name()=="filter", "same source physical structure retained");
    auto linked=physical->clone();check(linked->logical_link()==project,"ordinary copy retains assigned logical links");
    check(physical->output_partitioning()->num_partitions()==0,"planner does not invent single output partition");
}
void candidates_errors_and_lifetime() {
    auto one=make<c::OneRowRelation>();auto logical=make<c::Project>(c::Project::ProjectList{},one);
    auto planner=make<Planner>();auto trace=make<TraceState>();
    auto first=make<Physical>("first"),second=make<Physical>("second");
    planner->configured({make_strategy(std::tuple<PP>{first},+[](e::PlanningOwnerAccess &,const std::tuple<PP> &caps,const Strategy &,const LP &)->Candidates{return {std::get<0>(caps)};}),
        make_strategy(std::tuple<TraceState::Ptr,PP>{trace,second},+[](e::PlanningOwnerAccess &,const std::tuple<TraceState::Ptr,PP> &caps,const Strategy &,const LP &)->Candidates{++std::get<0>(caps)->late_calls();return {std::get<1>(caps)};})});
    auto plans=planner->plan(one);check(!first->logical_link() && trace->late_calls()==0,"prunePlans returns source iterator without eager strategy scan or link writes");
    check(plans.next()==first && first->logical_link()==one && trace->late_calls()==0,"first candidate preserves identity and tags on consumption");
    check(plans.next()==second && trace->late_calls()==1 && second->logical_link()==one && !plans.has_next(),"later strategy remains available in fixed order");
    auto unplannable=make<Planner>();unplannable->configured({make_strategy(std::tuple<LP,LP>{logical,one},+[](e::PlanningOwnerAccess &,const std::tuple<LP,LP> &caps,const Strategy &strategy,const LP &p)->Candidates{return p==std::get<0>(caps)?Candidates{strategy.defer(std::get<1>(caps)),make<Physical>("fallback")}:Candidates{};})});
    rejects([&]{unplannable->plan(logical);});
    auto empty=make<Planner>();rejects([&]{empty->plan(one);});
    auto error=make<Planner>();error->configured({make_strategy(std::tuple<>{},+[](e::PlanningOwnerAccess &,const std::tuple<> &,const Strategy &,const LP &)->Candidates{throw std::runtime_error("strategy failure");})});rejects([&]{error->plan(one);});

}
class PythonPlannerSession final : public e::QueryExecutionSession {
    using GCArgs = std::tuple<>;
    friend struct c::NodeFactory<PythonPlannerSession>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    PythonPlannerSession(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : QueryExecutionSession(access) {}
    std::unique_ptr<ActiveScope> activate() const override { return std::make_unique<ActiveScope>(); }
    std::shared_ptr<lemo::SparkContext> spark_context() const override {
        static const auto context = lemo::NativeSparkContext::create_native_safe(
            +[]() -> lemo::util::CallSite { return {"Python planner test", "Python planner test"}; });
        return context;
    }
    std::shared_ptr<const lemo::sql::internal::SQLConf> sql_conf() const override { return {}; }
    e::PlanningBorrow<const c::Analyzer> analyzer() const override { return {}; }
    e::PlanningBorrow<const c::Optimizer> optimizer() const override { return {}; }
    e::PlanningBorrow<const e::SparkPlanner> planner() const override { return {}; }
    LogicalRules plan_normalization_rules() const override { return {}; }
    bool unsupported_operation_check_enabled() const override { return false; }
    void check_for_batch(LogicalPtr) const override {}
    void analysis_error(e::QueryExecution::Ptr, c::PlanningFailure::Ptr) const override {
        throw std::logic_error("Python planner fixture does not analyze queries");
    }
};
void python_udtf_strategy_contract() {
    const auto session = make<PythonPlannerSession>();
    const auto active = session->activate_query();
    const auto argument = make<c::AttributeReference>("argument", duckdb::LogicalType::INTEGER, false);
    const auto carried = make<c::AttributeReference>("carried", duckdb::LogicalType::INTEGER, true);
    const auto result = make<c::AttributeReference>("result", duckdb::LogicalType::INTEGER, true);
    const auto input = make<c::LocalRelation>(c::LogicalPlan::Attributes{argument, carried});
    const auto element_type = duckdb::LogicalType::STRUCT({{"result", duckdb::LogicalType::INTEGER}});
    const auto function = make<c::PythonUDTF>("test_table_function",
        c::PlanningBorrow<const c::NativeTableFunction>{},
        c::AnnotatedType(element_type, c::TypeAnnotations::native_empty(element_type)),
        c::PythonUDTF::AnalyzeResult{}, c::Expression::Children{argument}, 301, true);
    const c::LogicalPlan::Attributes required{carried}, results{result};
    const auto strategy = make<e::PythonEvals>();
    const auto batch = strategy->apply(make<c::BatchEvalPythonUDTF>(function, required, results, input));
    const auto arrow = strategy->apply(make<c::ArrowEvalPythonUDTF>(function, required, results, input, 301));
    check(batch.size() == 1 && arrow.size() == 1, "each Python UDTF has one physical candidate");
    const auto batch_exec = cast<e::python::BatchEvalPythonUDTFExec>(batch.front());
    const auto arrow_exec = cast<e::python::ArrowEvalPythonUDTFExec>(arrow.front());
    check(batch_exec && batch_exec->eval_type() == 300 && arrow_exec && arrow_exec->eval_type() == 301,
        "Python UDTF strategy preserves batch and Arrow execution roles");
    for (const auto &candidate : {batch.front(), arrow.front()}) {
        const auto exec = cast<e::python::EvalPythonUDTFExec>(candidate);
        const auto child = cast<e::PlanLater>(exec->child());
        check(child && child->plan() == input && exec->udtf() == function &&
            exec->required_child_output() == required && exec->result_attrs() == results &&
            exec->output() == c::LogicalPlan::Attributes({carried, result}),
            "Python UDTF keeps deferred input and publishes only the requested child and result attributes");
    }
}
void python_batch_map_strategy_contract() {
    const auto session = make<PythonPlannerSession>();
    const auto active = session->activate_query();
    const auto input = make<c::OneRowRelation>();
    const auto function = make<c::Literal>(duckdb::Value::INTEGER(1));
    const c::LogicalPlan::Attributes output{
        make<c::AttributeReference>("batch_output", duckdb::LogicalType::INTEGER, true)};
    const c::PlanningBorrow<const c::ResourceProfileDescription> profile;
    const auto strategy = make<e::BasicOperators>();
    const auto pandas = cast<e::python::MapInPandasExec>(strategy->apply(
        make<c::MapInPandas>(function, output, input, true, profile)).at(0));
    const auto arrow = cast<e::python::MapInArrowExec>(strategy->apply(
        make<c::MapInArrow>(function, output, input, false, profile)).at(0));
    check(pandas && arrow && pandas->is_barrier() && !arrow->is_barrier(),
        "batch map planning preserves the concrete runtime role and barrier request");
    check(pandas->func() == function && arrow->func() == function &&
        pandas->output() == output && arrow->output() == output,
        "batch map planning keeps function and output identity");
    const auto pandas_child = cast<e::PlanLater>(pandas->child());
    const auto arrow_child = cast<e::PlanLater>(arrow->child());
    check(pandas_child && arrow_child && pandas_child->plan() == input && arrow_child->plan() == input,
        "both batch map candidates defer their actual logical input");

    const auto left_key = make<c::AttributeReference>("left_key", duckdb::LogicalType::INTEGER, false);
    const auto right_key = make<c::AttributeReference>("right_key", duckdb::LogicalType::INTEGER, false);
    const auto left = make<c::LocalRelation>(c::LogicalPlan::Attributes{left_key});
    const auto right = make<c::LocalRelation>(c::LogicalPlan::Attributes{right_key});
    const auto result_type = duckdb::LogicalType::STRUCT({{"batch_output", duckdb::LogicalType::INTEGER}});
    const auto cogroup_function = make<c::PythonUDF>("cogroup_arrow",
        c::PlanningBorrow<const c::NativeScalarFunction>{}, c::AnnotatedType(result_type),
        c::Expression::Children{}, 210, true);
    const auto cogroup = cast<e::python::FlatMapCoGroupsInArrowExec>(strategy->apply(
        make<c::FlatMapCoGroupsInArrow>(1, 1, cogroup_function, output, left, right)).at(0));
    check(cogroup && cogroup->left_group() == c::LogicalPlan::Attributes{left_key} &&
        cogroup->right_group() == c::LogicalPlan::Attributes{right_key},
        "Arrow cogroup keeps each grouping key on its original side");
    const auto order = cogroup->required_child_ordering();
    check(order.size() == 2 && order[0].size() == 1 && order[1].size() == 1 &&
        order[0][0]->child() == left_key && order[1][0]->child() == right_key,
        "Arrow cogroup requires sorting each input by its own key");

    const auto sequence = make<c::AttributeReference>("sequence", duckdb::LogicalType::BIGINT, false);
    const auto sequence_exec = cast<e::python::AttachDistributedSequenceExec>(strategy->apply(
        make<c::AttachDistributedSequence>(sequence, left)).at(0));
    check(sequence_exec && sequence_exec->output() == c::LogicalPlan::Attributes({sequence, left_key}),
        "distributed sequence planning puts the generated ordinal before the original output");
    const auto sequence_child = cast<e::PlanLater>(sequence_exec->child());
    check(sequence_child && sequence_child->plan() == left,
        "distributed sequence planning defers the original input");
}
void r_arrow_batch_strategy_contract() {
    const auto input = make<c::OneRowRelation>();
    const auto function = make<c::RByteArrayDescription>(std::vector<int8_t>{1, 2});
    const auto packages = make<c::RByteArrayDescription>(std::vector<int8_t>{3});
    const auto broadcasts = make<c::RBroadcastArrayDescription>(
        std::vector<c::PlanningBorrow<const c::RBroadcastDescription>>{});
    const c::LogicalPlan::Attributes output{
        make<c::AttributeReference>("r_output", duckdb::LogicalType::INTEGER, true)};
    const auto logical = make<c::MapPartitionsInRWithArrow>(
        function, packages, broadcasts, c::PlanSchema{}, output, input);
    const auto candidates = make<e::BasicOperators>()->apply(logical);
    check(candidates.size() == 1, "R Arrow map must produce one candidate");
    const auto physical = cast<e::MapPartitionsInRWithArrowExec>(candidates.front());
    check(physical && physical->func() == function && physical->package_names() == packages &&
        physical->broadcast_vars() == broadcasts && physical->output() == output,
        "R Arrow map must preserve its payloads and output in the physical candidate");
    const auto child = cast<e::PlanLater>(physical->child());
    check(child && child->plan() == input, "R Arrow map must defer its original input");
}
void folded_bigint_slice_counts() {
    const auto input=make<c::OneRowRelation>();
    const auto basic=make<e::BasicOperators>();
    const auto special=make<e::SpecialLimits>();
    const auto count=make<c::Literal>(duckdb::Value::BIGINT(2));
    const auto limit=c::Limit::apply(count,input);
    const auto global=cast<e::GlobalLimitExec>(basic->apply(limit).at(0));
    check(global && global->limit()==2,"folded BIGINT Limit keeps its exact physical count");
    const auto terminal=cast<e::CollectLimitExec>(special->apply(make<c::ReturnAnswer>(limit)).at(0));
    check(terminal && terminal->limit()==2,"terminal folded BIGINT Limit keeps its exact count");
    const auto skip=cast<e::GlobalLimitExec>(basic->apply(make<c::Offset>(count,input)).at(0));
    check(skip && skip->limit()==-1 && skip->offset()==2,"folded BIGINT Offset keeps its exact skip");
    const auto zero=make<c::Literal>(duckdb::Value::BIGINT(0));
    const auto zero_offset=make<c::Offset>(zero,input);
    check(cast<e::PlanLater>(basic->apply(zero_offset).at(0))->plan()==input &&
        cast<e::PlanLater>(special->apply(make<c::ReturnAnswer>(zero_offset)).at(0))->plan()==input,
        "folded zero BIGINT Offset leaves its actual input unchanged");
    const auto too_wide=make<c::Literal>(duckdb::Value::BIGINT(int64_t{INT32_MAX}+1));
    check(basic->apply(c::Limit::apply(too_wide,input)).empty() &&
        basic->apply(make<c::Offset>(too_wide,input)).empty(),"physical slice nodes never narrow out-of-range BIGINT counts");
}
void cursor_lifetime() {
    e::PlanningHeapHost host;LifeCount life;
    auto cursor_root=host.export_root([&](e::PlanningOwnerAccess &){
        auto owned=make<Planner>(life);owned->configured({make_strategy(std::tuple<>{},+[](e::PlanningOwnerAccess &,const std::tuple<> &,const Strategy &,const LP &)->Candidates{return {make<Physical>("owned")};})});
        return owned->plan(make<c::OneRowRelation>()).state();
    });
    host.collect();
    host.invoke([&](e::PlanningOwnerAccess &access){
        e::SparkPlanner::Plans cursor(access.borrow(cursor_root));
        check(life.value()==0 && cursor.next()->logical_link()->node_name()=="OneRowRelation","source cursor keeps concrete planner alive");
        check(!cursor.has_next(),"cursor exhausted");
    });
    cursor_root.reset();host.collect();
    check(life.value()==1,"no planner retention after candidate cursor is released");host.close();
}

}

TEST(SparkPlanner, SourceNodes) {
    lemo::test::physical::owner_run([] {
        source_nodes();
    });
}

TEST(SparkPlanner, RecursivePlanningAndLinks) {
    lemo::test::physical::owner_run([] {
        recursive_planning_and_links();
    });
}

TEST(SparkPlanner, CandidatesErrorsAndLifetime) {
    lemo::test::physical::owner_run([] {
        candidates_errors_and_lifetime();
    });
}

TEST(SparkPlanner, AssembledStrategyOrder) {
    lemo::test::physical::owner_run([] {
        assembled_strategy_order();
    });
}

TEST(SparkPlanner, ScanProjectionContracts) {
    lemo::test::physical::owner_run([] {
        scan_projection_contracts();
    });
}

TEST(SparkPlanner, DefaultScanPlanning) {
    lemo::test::physical::owner_run([] {
        default_scan_planning();
    });
}

TEST(SparkPlanner, PythonUdtfStrategyContract) {
    lemo::test::physical::owner_run([] {
        python_udtf_strategy_contract();
    });
}

TEST(SparkPlanner, PythonBatchMapStrategyContract) {
    lemo::test::physical::owner_run([] {
        python_batch_map_strategy_contract();
    });
}

TEST(SparkPlanner, RArrowBatchStrategyContract) {
    lemo::test::physical::owner_run([] {
        r_arrow_batch_strategy_contract();
    });
}

TEST(SparkPlanner, CursorLifetime) {
    cursor_lifetime();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}

TEST(SparkPlanner, FoldedBigintSliceCounts) {
    lemo::test::physical::owner_run(folded_bigint_slice_counts);
}
