#pragma once
#include "cspark/spark_task/native_rdd.hpp"
#include "cspark/native_planning/catalyst_aggregate.hpp"
#include "cspark/native_planning/fixed_input.hpp"
#include "cspark/native_planning/catalyst_query.hpp"
#include "cspark/native_planning/runtime.hpp"
#include "cspark/native_planning/task.hpp"
#include "cspark/cli/native_rdd_execution.hpp"
#include "cspark/rdd/native_spark_context.hpp"
#include "cspark/rdd/dynamic_variable.hpp"
#include "cspark/execution/native_preparations.hpp"
#include "cspark/execution/basic_physical_operators.hpp"
#include "cspark/execution/sort_exec.hpp"
#include "cspark/execution/aggregate/sort_aggregate_exec.hpp"
#include "cspark/execution/aggregate/hash_aggregate_exec.hpp"
#include "cspark/execution/aggregate/agg_utils.hpp"
#include "cspark/execution/exchange/shuffle_exchange_exec.hpp"
#include "cspark/spark_task/aggregate.hpp"
#include "cspark/execution/sql_execution_rdd.hpp"
#include "cspark/execution/datasources/v2/batch_scan_exec.hpp"
#include "cspark/execution/datasources/v2/v2_scan_relation_push_down.hpp"
#include "cspark/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/table/parquet.hpp"
#include "cspark/executor/executor.hpp"
#include <atomic>
#include <set>
#include <filesystem>
#include <unistd.h>
namespace cspark::test::sort_aggregate {
namespace c=catalyst; namespace e=execution; namespace a=e::aggregate; namespace d=duckdb;
inline void check(bool value,const char *message) { if(!value)throw std::runtime_error(message); }
template<class F> void rejects(F action) {
    try { action(); } catch(const std::exception &) { return; }
    throw std::runtime_error("invalid SortAggregate boundary accepted");
}
struct Directory {
    std::filesystem::path path; bool success=false;
    Directory() {
        auto pattern=(std::filesystem::temp_directory_path()/"cspark-sort-aggregate-XXXXXX").string();
        if(!mkdtemp(pattern.data()))throw std::runtime_error("SortAggregate fixture directory");
        path=pattern;
    }
    ~Directory() { if(success){std::error_code error;std::filesystem::remove_all(path,error);} }
};
class Compile final : public NativeRDDCompileSession {
public:
    explicit Compile(std::shared_ptr<NativePlanningRuntime> runtime)
        : runtime_(std::move(runtime)),connection_(runtime_->database()) {}
    d::Connection &connection() override { return connection_; }
private:
    const std::shared_ptr<NativePlanningRuntime> runtime_; d::Connection connection_;
};
class Services final : public NativeRDDPlanningServices {
public:
    Services(std::shared_ptr<NativePlanningRuntime> runtime,std::shared_ptr<SparkContext> context)
        : runtime_(std::move(runtime)),context_(std::move(context)) {}
    std::shared_ptr<SparkContext> spark_context() const override { return context_; }
    std::unique_ptr<NativeRDDCompileSession> open_compile_session() const override { return std::make_unique<Compile>(runtime_); }
private:
    const std::shared_ptr<NativePlanningRuntime> runtime_; const std::shared_ptr<SparkContext> context_;
};
inline a::AggregateExecRequest request(const a::HashAggregateExec &n) {
    return {n.required_child_distribution_expressions(),n.is_streaming(),n.num_shuffle_partitions(),n.grouping_expressions(),
        n.aggregate_expressions(),n.aggregate_attributes(),n.initial_input_buffer_offset(),n.result_expressions(),n.child()};
}
inline a::AggregateExecRequest request(const a::SortAggregateExec &n) {
    return {n.required_child_distribution_expressions(),n.is_streaming(),n.num_shuffle_partitions(),n.grouping_expressions(),
        n.aggregate_expressions(),n.aggregate_attributes(),n.initial_input_buffer_offset(),n.result_expressions(),n.child()};
}
inline std::shared_ptr<a::SortAggregateExec> sort_node(const a::AggregateExecRequest &r) {
    return std::make_shared<a::SortAggregateExec>(r.required_child_distribution_expressions,r.is_streaming,r.num_shuffle_partitions,
        r.grouping_expressions,r.aggregate_expressions,r.aggregate_attributes,r.initial_input_buffer_offset,r.result_expressions,r.child);
}
struct Fixture {
    std::shared_ptr<NativePlanningRuntime> runtime=std::make_shared<NativePlanningRuntime>();
    std::shared_ptr<NativeSparkContext> context=std::make_shared<NativeSparkContext>(
        [] { return util::CallSite{"SortAggregate fixture","actual sorted AggUtils phases"}; },
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    std::shared_ptr<Services> services=std::make_shared<Services>(runtime,context);
    std::shared_ptr<NativeSparkPlanRDDBackend> backend=std::make_shared<NativeSparkPlanRDDBackend>(services);
    std::shared_ptr<std::atomic<int>> splits=std::make_shared<std::atomic<int>>(0);
    e::SparkPlan::Ptr prepared;
    std::shared_ptr<e::SQLExecutionRDD> wrapper;
    std::vector<std::shared_ptr<NativeAggregateRDD>> aggregates;
    Fixture(const TableDefinition &fixed,bool enabled,bool complete,bool empty=false,bool single_final=false,bool cleanup_enabled=true) {
        BoundRelation relation{9,"orders","o",fixed};
        relation.definition.files.clear();relation.definition.object_uris.clear();
        relation.definition.file_statistics.clear();relation.definition.file_row_groups.clear();
        auto table=std::make_shared<NativeQueryTable>(relation,make_native_fixed_read_builder({{"orders",fixed}},
            [counter=splits](physical::SourcePartitionDomain domain) { ++*counter;return physical::fixed_source_domain_partitions(domain); }));
        auto logical=e::datasources::v2::V2ScanRelationPushDown().apply(c::DataSourceV2Relation::create(table));
        auto scan_relation=std::dynamic_pointer_cast<const c::DataSourceV2ScanRelation>(logical);
        check(bool(scan_relation),"actual V2 scan builder did not produce ScanRelation");
        auto scan=std::make_shared<e::datasources::v2::BatchScanExec>(scan_relation->output(),scan_relation->scan(),
            e::SparkPlan::Expressions{},std::optional<c::SortOrder::Ordering>{},table);
        scan->set_logical_link(logical);
        auto metadata=services->open_compile_session();const auto key=scan->output()[0],value=scan->output()[1];
        auto count=std::make_shared<c::AggregateExpression>(bind_native_count(metadata->connection(),value),
            c::AggregateMode::Complete,false,std::make_shared<c::IsNull>(key));
        auto star=bind_native_count_star(metadata->connection())->to_aggregate_expression();
        a::AggUtils::NamedList groups{key},results{key,std::make_shared<c::Alias>(count->result_attribute(),"filtered"),
            std::make_shared<c::Alias>(star->result_attribute(),"rows")};
        a::AggUtils utils([&](a::AggregateExecRequest r) {
            auto support=qualify_native_hash_aggregate(metadata->connection(),r);
            return std::make_shared<a::HashAggregateExec>(r.required_child_distribution_expressions,r.is_streaming,r.num_shuffle_partitions,
                r.grouping_expressions,r.aggregate_expressions,r.aggregate_attributes,r.initial_input_buffer_offset,r.result_expressions,r.child,support);
        });
        e::SparkPlan::Ptr input=scan;
        if(empty)input=std::make_shared<e::FilterExec>(c::Literal::false_literal(),input);
        if(complete) {
            // This real Gather is part of the original input, not an artifact
            // introduced to materialize the later core/local-Sort split.
            input=std::make_shared<e::exchange::ShuffleExchangeExec>(std::make_shared<c::SinglePartition>(),input);
            input=std::make_shared<e::SortExec>(c::SortOrder::Ordering{std::make_shared<c::SortOrder>(key,c::SortDirection::ascending())},false,input);
        }
        auto plan=utils.plan_aggregate_without_distinct(groups,{count,star},results,input).front();
        auto logical_aggregate=std::make_shared<c::Aggregate>(c::Expression::Children{key},c::Aggregate::AggregateList{key,std::make_shared<c::Alias>(count,"filtered"),std::make_shared<c::Alias>(star,"rows")},logical);
        plan->set_logical_link(logical_aggregate);
        e::NativeBatchPreparationOptions options;
        options.requirements.num_shuffle_partitions=options.requirements.default_num_shuffle_partitions=4;
        plan=e::exchange::EnsureRequirements(true,{},options.requirements).apply(plan);
        if(single_final) {
            check(!complete,"grouped Single Final fixture must retain separate Partial and Final");
            plan=plan->transform_up([](const e::SparkPlan::Ptr &node)->std::optional<e::SparkPlan::Ptr> {
                const auto exchange=std::dynamic_pointer_cast<const e::exchange::ShuffleExchangeExec>(node);
                if(!exchange)return {};
                return std::make_shared<e::exchange::ShuffleExchangeExec>(std::make_shared<c::SinglePartition>(),
                    exchange->child(),exchange->shuffle_origin(),exchange->advisory_partition_size());
            });
        }
        if(!complete)plan=plan->transform_up([](const e::SparkPlan::Ptr &node)->std::optional<e::SparkPlan::Ptr> {
            auto hash=std::dynamic_pointer_cast<const a::HashAggregateExec>(node);if(!hash)return {};
            c::SortOrder::Ordering order;
            for(const auto &group:hash->grouping_expressions())order.push_back(std::make_shared<c::SortOrder>(group,c::SortDirection::ascending()));
            return hash->with_new_children({std::make_shared<e::SortExec>(order,false,hash->child())});
        });
        // The cleanup rule may remove this only after the aggregate's own
        // ordering guarantee is established; Worker output must still be sorted.
        plan=std::make_shared<e::SortExec>(c::SortOrder::Ordering{std::make_shared<c::SortOrder>(plan->output()[0],c::SortDirection::ascending())},false,plan);
        options.replace_hash_with_sort_aggregate=enabled;
        options.remove_redundant_sorts=cleanup_enabled;
        options.remove_redundant_projects=cleanup_enabled;
        prepared=e::prepare_native_batch_plan(plan,options);
        const auto root_sort=std::dynamic_pointer_cast<const e::SortExec>(prepared);
        check(bool(root_sort)==(!enabled || !cleanup_enabled),"optional Sort cleanup did not preserve its actual switch and ordering proof");
        prepared->foreach([&](const e::SparkPlan::Ptr &node){node->bind_rdd_backend(backend);});
        auto rdd=prepared->execute();
        auto native=std::dynamic_pointer_cast<NativeBatchRDD>(rdd);
        std::vector<std::shared_ptr<NativeBatchRDD>> pending{native};std::set<const NativeBatchRDD*> seen;
        while(!pending.empty()) {
            auto current=pending.back();pending.pop_back();check(bool(current),"native lineage lost actual RDD");
            if(!seen.insert(current.get()).second)continue;
            if(auto aggregate=std::dynamic_pointer_cast<NativeAggregateRDD>(current)){aggregates.push_back(aggregate);pending.push_back(aggregate->parent());}
            else if(auto narrow=std::dynamic_pointer_cast<NativeNarrowRDD>(current))pending.push_back(narrow->parent());
            else if(auto shuffle=std::dynamic_pointer_cast<NativeShuffledRDD>(current))pending.push_back(shuffle->parent());
        }
        check(aggregates.size()==size_t(enabled&&complete?1:2),"original rule changed phase count unexpectedly");
        for(const auto &aggregate:aggregates)check(aggregate->phase_binding()->is_sort_aggregate()==enabled,
            "enabled/disabled plan lost exact aggregate implementation identity");
        sql::internal::SQLConf conf;conf.set_conf_string("spark.sql.adaptive.enabled","false");
        wrapper=std::make_shared<e::SQLExecutionRDD>(rdd,conf);
        check(*splits==1,"aggregate preparation recomputed fixed source partitions");
    }
};
}
