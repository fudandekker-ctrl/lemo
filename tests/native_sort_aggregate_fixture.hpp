#pragma once
#include "../modules/engine/duckdb/tests/native_rdd_fixture.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/fixed_input.hpp"
#include "lemo/native_planning/catalyst_query.hpp"
#include "lemo/native_planning/runtime.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/cli/detail/native_rdd_lowering.hpp"
#include "lemo/rdd/native_spark_context.hpp"
#include "lemo/rdd/dynamic_variable.hpp"
#include "lemo/execution/native_preparations.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/execution/sample_exec.hpp"
#include "lemo/execution/generate_exec.hpp"
#include "lemo/catalyst/expressions/generators.hpp"
#include "lemo/catalyst/expressions/complex_type_creator.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/execution/aggregate/sort_aggregate_exec.hpp"
#include "lemo/execution/aggregate/hash_aggregate_exec.hpp"
#include "lemo/execution/aggregate/agg_utils.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/spark_task/aggregate.hpp"
#include "lemo/execution/sql_execution_rdd.hpp"
#include "lemo/execution/datasources/v2/batch_scan_exec.hpp"
#include "lemo/execution/datasources/v2/v2_scan_relation_push_down.hpp"
#include "lemo/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/table/parquet.hpp"
#include "lemo/executor/executor.hpp"
#include <atomic>
#include <set>
#include <filesystem>
#include <unistd.h>
namespace lemo::test::sort_aggregate {
namespace c=catalyst; namespace e=execution; namespace a=e::aggregate; namespace d=duckdb;
inline void check(bool value,const char *message) { if(!value)throw std::runtime_error(message); }
template<class F> void rejects(F action) {
    try { action(); } catch(const std::exception &) { return; }
    throw std::runtime_error("invalid SortAggregate boundary accepted");
}
struct Directory {
    std::filesystem::path path; bool success=false;
    Directory() {
        auto pattern=(std::filesystem::temp_directory_path()/"lemo-sort-aggregate-XXXXXX").string();
        if(!mkdtemp(pattern.data()))throw std::runtime_error("SortAggregate fixture directory");
        path=pattern;
    }
    ~Directory() { if(success){std::error_code error;std::filesystem::remove_all(path,error);} }
};
class Compile final : public NativeRDDCompileSession {
public:
    explicit Compile(std::shared_ptr<NativePlanningRuntime> runtime)
        : runtime_(std::move(runtime)),owner_(NativePlanningConnection::create(std::make_unique<d::Connection>(runtime_->database()))) {}
    d::Connection &connection() override { return *owner_.get(); }
    NativePlanningConnection owner() const {return owner_;}
private:
    const std::shared_ptr<NativePlanningRuntime> runtime_; NativePlanningConnection owner_;
};
class Services final : public NativeRDDPlanningServices {
public:
    static std::shared_ptr<Services> create(std::shared_ptr<NativePlanningRuntime> runtime,std::shared_ptr<NativeSparkContext> context) {
        if(!NativePlanningRuntime::is_native_safe(runtime) || !NativeSparkContext::is_native_safe(context))throw std::invalid_argument("uncertified SortAggregate native owners");
        auto value=std::shared_ptr<Services>(new Services(std::move(runtime),std::move(context)));value->owner_=value;return value;
    }
    static void validate(const std::shared_ptr<Services> &value) {
        if(!value)throw std::invalid_argument("missing SortAggregate services");
        auto owner=value->owner_.lock();
        if(!owner || owner.get()!=value.get() || owner.owner_before(value) || value.owner_before(owner) ||
            !NativePlanningRuntime::is_native_safe(value->runtime_) || !NativeSparkContext::is_native_safe(value->context_))throw std::invalid_argument("foreign SortAggregate services backing");
    }
    std::shared_ptr<SparkContext> spark_context() const override { return context_; }
    std::unique_ptr<NativeRDDCompileSession> open_compile_session() const override { return std::make_unique<Compile>(runtime_); }
private:
    Services(std::shared_ptr<NativePlanningRuntime> runtime,std::shared_ptr<NativeSparkContext> context):runtime_(std::move(runtime)),context_(std::move(context)){}
    std::weak_ptr<Services> owner_;
    const std::shared_ptr<NativePlanningRuntime> runtime_; const std::shared_ptr<NativeSparkContext> context_;
};
} // namespace lemo::test::sort_aggregate
namespace lemo::catalyst {
template<> struct NativeQualification<std::shared_ptr<test::sort_aggregate::Services>> {
    using Value=std::shared_ptr<test::sort_aggregate::Services>;
    static Value prepare(Value value){validate(value);return value;}
    static void validate(const Value &value){test::sort_aggregate::Services::validate(value);}
};
}
namespace lemo::test::sort_aggregate {
inline a::AggregateExecRequest request(const a::HashAggregateExec &n) {
    return {n.required_child_distribution_expressions(),n.is_streaming(),n.num_shuffle_partitions(),n.grouping_expressions(),
        n.aggregate_expressions(),n.aggregate_attributes(),n.initial_input_buffer_offset(),n.result_expressions(),n.child()};
}
inline a::AggregateExecRequest request(const a::SortAggregateExec &n) {
    return {n.required_child_distribution_expressions(),n.is_streaming(),n.num_shuffle_partitions(),n.grouping_expressions(),
        n.aggregate_expressions(),n.aggregate_attributes(),n.initial_input_buffer_offset(),n.result_expressions(),n.child()};
}
inline e::PlanningBorrow<const a::SortAggregateExec> sort_node(const a::AggregateExecRequest &r) {
    return native_rdd::make<a::SortAggregateExec>(r.required_child_distribution_expressions,r.is_streaming,r.num_shuffle_partitions,
        r.grouping_expressions,r.aggregate_expressions,r.aggregate_attributes,r.initial_input_buffer_offset,r.result_expressions,r.child);
}
enum class GeneratedInput { None, Duplicates, Empty, Null };
enum class GeneratedProjection { None, Aliases, ParentOnly };
struct Fixture {
    std::shared_ptr<NativePlanningRuntime> runtime=NativePlanningRuntime::create_native_safe();
    std::shared_ptr<NativeSparkContext> context=NativeSparkContext::create_native_safe(
        [] { return util::CallSite{"SortAggregate fixture","actual sorted AggUtils phases"}; },
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    std::shared_ptr<Services> services=Services::create(runtime,context);
    e::PlanningBorrow<const NativeSparkPlanRDDBackend> backend=native_rdd::backend(services);
    native_rdd::Counter splits=native_rdd::Counter::create();
    e::SparkPlan::Ptr prepared;
    e::PlanningBorrow<const e::SQLPlanningRDD> wrapper;
    std::vector<e::PlanningBorrow<const NativeAggregatePlanningRDD>> aggregates;
    Fixture(const Fixture &)=delete;
    Fixture &operator=(const Fixture &)=delete;
    // Request-local record: every Borrow below belongs to this constructor's
    // explicit owner frame; callers export only sealed cores/native artifacts.
    Fixture(e::PlanningOwnerAccess &access,const TableDefinition &fixed,bool enabled,bool complete,bool empty=false,bool single_final=false,bool cleanup_enabled=true,
            GeneratedInput generated=GeneratedInput::None,bool outer=false,std::optional<double> sample_fraction={},
            GeneratedProjection projection=GeneratedProjection::None) {
        BoundRelation relation{9,"orders","o",fixed};
        relation.definition.files.clear();relation.definition.object_uris.clear();
        relation.definition.file_statistics.clear();relation.definition.file_row_groups.clear();
        using Capture=std::tuple<c::QualifiedNative<native_rdd::Counter>>;
        auto split=NativeFixedSplitProvider::make(access,Capture{c::qualify_native(splits)},
            [](e::PlanningOwnerAccess &,const Capture &capture,physical::SourcePartitionDomain domain){
                std::get<0>(capture).get().increment();return physical::fixed_source_domain_partitions(domain);
            });
        auto table=native_rdd::make<NativeQueryTable>(relation,make_native_fixed_read_builder(access,{{"orders",fixed}},split));
        auto logical=native_rdd::make<e::datasources::v2::V2ScanRelationPushDown>()->apply(c::DataSourceV2Relation::create(access,table));
        auto scan_relation=native_rdd::cast<c::DataSourceV2ScanRelation>(logical);
        check(bool(scan_relation),"actual V2 scan builder did not produce ScanRelation");
        auto scan=native_rdd::make<e::datasources::v2::BatchScanExec>(scan_relation->output(),scan_relation->scan(),
            e::SparkPlan::Expressions{},std::optional<c::SortOrder::Ordering>{},table);
        scan->set_logical_link(logical);
        auto metadata=services->open_compile_session();
        auto key=scan->output()[0];auto value=scan->output()[1];
        e::SparkPlan::Ptr input=scan;
        if(generated!=GeneratedInput::None) {
            check(!complete,"generated fixture retains its real Partial/Shuffle/Final pair");
            c::Expression::Ptr collection;
            const auto list=d::LogicalType::LIST(key->data_type());
            if(generated==GeneratedInput::Duplicates)
                collection=native_rdd::make<c::CreateArray>(c::Expression::Children{
                    key,key,native_rdd::make<c::Literal>(d::Value(key->data_type()))});
            else collection=native_rdd::make<c::Literal>(generated==GeneratedInput::Empty?
                d::Value::LIST(key->data_type(),{}):d::Value(list));
            auto generator=native_rdd::make<c::Explode>(collection);
            const auto fields=c::LocalRelation::from_schema(access,c::PlanSchema{generator->element_schema_annotations()->fields()})->output();
            input=native_rdd::make<e::GenerateExec>(generator,e::SparkPlan::Attributes{value},outer,fields,input);
            logical=native_rdd::make<c::Generate>(generator,std::vector<int32_t>{0},outer,
                std::optional<std::string>{},fields,logical);
            input->set_logical_link(logical);
            key=fields[0];
        }
        if(projection!=GeneratedProjection::None) {
            check(generated!=GeneratedInput::None,"generated projection requires an actual Generate parent");
            // Retain NULL generated elements; filter on the retained parent
            // value so the oracle can distinguish filtering from expansion.
            auto condition=native_rdd::make<c::IsNotNull>(value);
            input=native_rdd::make<e::FilterExec>(condition,input);
            logical=native_rdd::make<c::Filter>(condition,logical);
            auto projected_key=native_rdd::make<c::Alias>(
                projection==GeneratedProjection::ParentOnly?value:key,"key");
            auto projected_value=native_rdd::make<c::Alias>(value,"value");
            e::ProjectExec::NamedList projects{projected_key,projected_value};
            input=native_rdd::make<e::ProjectExec>(projects,input);
            logical=native_rdd::make<c::Project>(projects,logical);
            input->set_logical_link(logical);
            key=projected_key->to_attribute();value=projected_value->to_attribute();
        }
        auto count=native_rdd::make<c::AggregateExpression>(bind_native_count(metadata->connection(),value),
            c::AggregateMode::Complete,false,native_rdd::make<c::IsNull>(key));
        auto star=bind_native_count_star(metadata->connection())->to_aggregate_expression();
        a::AggUtils::NamedList groups{key},results{key,native_rdd::make<c::Alias>(count->result_attribute(),"filtered"),
            native_rdd::make<c::Alias>(star->result_attribute(),"rows")};
        a::AggUtils utils(native_rdd::make<native_rdd::PlannerBackend>(dynamic_cast<Compile &>(*metadata).owner()));
        if(empty)input=native_rdd::make<e::FilterExec>(c::Literal::false_literal(),input);
        if(sample_fraction) {
            check(generated==GeneratedInput::None,"Sample fixture requires its actual fixed-source input");
            if(empty) logical=native_rdd::make<c::Filter>(c::Literal::false_literal(),logical);
            logical=native_rdd::make<c::Sample>(0.0,*sample_fraction,false,int64_t(123),logical);
            input=native_rdd::make<e::SampleExec>(0.0,*sample_fraction,false,int64_t(123),input);
            input->set_logical_link(logical);
        }
        if(complete) {
            // This real Gather is part of the original input, not an artifact
            // introduced to materialize the later core/local-Sort split.
            input=native_rdd::make<e::exchange::ShuffleExchangeExec>(native_rdd::make<c::SinglePartition>(),input);
            input=native_rdd::make<e::SortExec>(c::SortOrder::Ordering{native_rdd::make<c::SortOrder>(key,c::SortDirection::ascending())},false,input);
        }
        auto plan=utils.plan_aggregate_without_distinct(groups,{count,star},results,input).front();
        auto logical_aggregate=native_rdd::make<c::Aggregate>(c::Expression::Children{key},c::Aggregate::AggregateList{key,native_rdd::make<c::Alias>(count,"filtered"),native_rdd::make<c::Alias>(star,"rows")},logical);
        plan->set_logical_link(logical_aggregate);
        e::NativeBatchPreparationOptions options;
        options.requirements.num_shuffle_partitions=options.requirements.default_num_shuffle_partitions=4;
        plan=native_rdd::make<e::exchange::EnsureRequirements>(true,e::PlanningBorrow<const c::Distribution>{},options.requirements)->apply(plan);
        if(single_final) {
            check(!complete,"grouped Single Final fixture must retain separate Partial and Final");
            plan=plan->transform_up([](const e::SparkPlan::Ptr &node)->std::optional<e::SparkPlan::Ptr> {
                const auto exchange=native_rdd::cast<e::exchange::ShuffleExchangeExec>(node);
                if(!exchange)return {};
                return native_rdd::make<e::exchange::ShuffleExchangeExec>(native_rdd::make<c::SinglePartition>(),
                    exchange->child(),exchange->shuffle_origin(),exchange->advisory_partition_size());
            });
        }
        if(!complete)plan=plan->transform_up([](const e::SparkPlan::Ptr &node)->std::optional<e::SparkPlan::Ptr> {
            auto hash=native_rdd::cast<a::HashAggregateExec>(node);if(!hash)return {};
            c::SortOrder::Ordering order;
            for(const auto &group:hash->grouping_expressions())order.push_back(native_rdd::make<c::SortOrder>(group,c::SortDirection::ascending()));
            return hash->with_new_children({native_rdd::make<e::SortExec>(order,false,hash->child())});
        });
        // The cleanup rule may remove this only after the aggregate's own
        // ordering guarantee is established; Worker output must still be sorted.
        plan=native_rdd::make<e::SortExec>(c::SortOrder::Ordering{native_rdd::make<c::SortOrder>(plan->output()[0],c::SortDirection::ascending())},false,plan);
        options.replace_hash_with_sort_aggregate=enabled;
        options.remove_redundant_sorts=cleanup_enabled;
        options.remove_redundant_projects=cleanup_enabled;
        prepared=e::prepare_native_batch_plan(plan,options);
        const auto root_sort=native_rdd::cast<e::SortExec>(prepared);
        check(bool(root_sort)==(!enabled || !cleanup_enabled),"optional Sort cleanup did not preserve its actual switch and ordering proof");
        prepared->foreach([&](const e::SparkPlan::Ptr &node){node->bind_rdd_backend(backend);});
        auto rdd=prepared->execute();
        auto native=native_rdd::cast<NativeBatchPlanningRDD>(rdd);
        std::vector<NativeBatchPlanningRDD::Ptr> pending{native};std::set<const NativeBatchRDD*> seen;
        while(!pending.empty()) {
            auto current=pending.back();pending.pop_back();check(bool(current),"native lineage lost actual RDD");
            if(!seen.insert(current->native_core().get()).second)continue;
            if(auto aggregate=native_rdd::cast<NativeAggregatePlanningRDD>(current)){aggregates.push_back(aggregate);pending.push_back(aggregate->parent());}
            else if(auto narrow=native_rdd::cast<NativeNarrowPlanningRDD>(current))pending.push_back(narrow->parent());
            else if(auto shuffle=native_rdd::cast<NativeShuffledPlanningRDD>(current))pending.push_back(shuffle->parent());
        }
        check(aggregates.size()==size_t(enabled&&complete?1:2),"original rule changed phase count unexpectedly");
        for(const auto &aggregate:aggregates)check(aggregate->phase_binding()->is_sort_aggregate()==enabled,
            "enabled/disabled plan lost exact aggregate implementation identity");
        sql::internal::SQLConf conf;conf.set_conf_string("spark.sql.adaptive.enabled","false");
        wrapper=native_rdd::make<e::SQLPlanningRDD>(rdd,conf);
        check(splits.value()==1,"aggregate preparation recomputed fixed source partitions");
    }
};
}
