#include "lemo/execution/datasources/v2/batch_scan_exec.hpp"
#include "lemo/execution/sample_exec.hpp"
#include "lemo/execution/generate_exec.hpp"
#include "lemo/catalyst/expressions/generators.hpp"
#include "lemo/catalyst/expressions/native_integer_series.hpp"
#include "lemo/common/compilation_diagnostic_scope.hpp"
#include "lemo/execution/replicate_rows_exec.hpp"
#include "lemo/execution/window/window_group_limit_exec.hpp"
#include "lemo/execution/expand_exec.hpp"
#include "lemo/execution/collect_metrics_exec.hpp"
#include "lemo/execution/joins/native_broadcast_join.hpp"
#include "lemo/execution/joins/broadcast_nested_loop_join_exec.hpp"
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include "lemo/execution/joins/cartesian_product_exec.hpp"
#include "lemo/execution/rdd_scan_exec.hpp"
/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/query_execution.hpp"
#include "lemo/catalyst/expressions/binary_operator.hpp"
#include "lemo/execution/columnar/in_memory_table_scan_exec.hpp"
#include "native_rdd_plan_validation.hpp"
#include "lemo/execution/dynamicpruning/plan_dynamic_pruning_filters.hpp"
#include "lemo/execution/plan_subqueries.hpp"
#include "lemo/execution/reuse/reuse_exchange_and_subquery.hpp"
#include "lemo/execution/remove_redundant_projects.hpp"
#include "lemo/execution/insert_sort_for_limit_and_offset.hpp"
#include "lemo/execution/replace_hash_with_sort_agg.hpp"
#include "lemo/execution/remove_redundant_sorts.hpp"
#include "lemo/execution/remove_redundant_window_group_limits.hpp"
#include "lemo/execution/adaptive/adaptive_execution_context.hpp"
#include "lemo/execution/adaptive/adaptive_rules_holder.hpp"
#include "lemo/execution/adaptive/adaptive_spark_plan_exec.hpp"
#include "lemo/execution/adaptive/aqe_optimizer.hpp"
#include "lemo/execution/adaptive/cost_evaluator.hpp"
#include "lemo/execution/sql_execution_rdd.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/datasources/v2/batch_scan_exec.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/execution/joins/broadcast_hash_join_exec.hpp"
#include "lemo/execution/exchange/broadcast_exchange_exec.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/execution/limit.hpp"
#include "lemo/execution/local_table_scan_exec.hpp"
#include "lemo/execution/empty_relation_exec.hpp"
#include "lemo/execution/range_exec.hpp"
#include "lemo/execution/window/window_exec.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include "lemo/catalyst/expressions/ranking_window_functions.hpp"
#include "lemo/catalyst/expressions/nth_value.hpp"
#include "lemo/catalyst/expressions/aggregate/native_aggregate.hpp"
#include "lemo/execution/aggregate/hash_aggregate_exec.hpp"
#include "lemo/execution/aggregate/sort_aggregate_exec.hpp"
#include "lemo/catalyst/analysis/analyzer.hpp"
#include "lemo/catalyst/analysis/lazy_expression.hpp"
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "lemo/catalyst/plans/logical/command.hpp"
#include "lemo/catalyst/plans/logical/return_answer.hpp"
#include "lemo/execution/command_result.hpp"
#include "lemo/execution/sql_execution.hpp"
#include "lemo/execution/cache_manager.hpp"
#include "lemo/execution/columnar/cached_batch_serializer.hpp"
#include "lemo/common/cancelled.hpp"
#include <algorithm>
#include <atomic>
#include <unordered_set>
#include <variant>
namespace lemo::execution {
catalyst::StatisticsOptions QueryExecutionSession::cache_statistics_options() const {
    throw UnsupportedQueryExecutionPath("actual cache planning statistics snapshot unavailable");
}
PlanningBorrow<const CacheManager> QueryExecutionSession::cache_manager() const {
    auto access = catalyst::CurrentAccess::get();
    // SharedState owns one registry per application planning heap. This is a
    // traced managed service, never a native/global Root to a query graph.
    return access.host_service<CacheManager>("spark-cache-manager", [](PlanningOwnerAccess &owner) {
        return catalyst::NodeFactory<CacheManager>::make(owner);
    });
}
PlanningBorrow<const columnar::CachedBatchSerializer> QueryExecutionSession::cached_batch_serializer() const {
    const auto runtime = cache_runtime();
    if (!runtime) throw UnsupportedQueryExecutionPath("actual native cache runtime unavailable");
    auto access = catalyst::CurrentAccess::get();
    // Source serializer is application shared; class loading is supplied by
    // the explicit native provider rather than JVM reflection.
    return access.host_service<columnar::DefaultCachedBatchSerializer>("spark-native-cache-serializer",
        [&](PlanningOwnerAccess &owner) {
            return catalyst::NodeFactory<columnar::DefaultCachedBatchSerializer>::make(owner, runtime);
        });
}
QueryExecutionSession::LogicalPtr QueryExecutionSession::use_cached_data(LogicalPtr normalized) const {
    return cache_manager()->use_cached_data(normalized);
}
namespace {
const QueryExecutionSession *&active_query_session() {
    static thread_local const QueryExecutionSession *value = nullptr;
    return value;
}
class ActiveQueryScope final : public QueryExecutionSession::ActiveScope {
public:
    ActiveQueryScope(const QueryExecutionSession *session,
            std::unique_ptr<QueryExecutionSession::ActiveScope> native)
        : previous_(active_query_session()), current_(session), native_(std::move(native)) {
        active_query_session() = current_;
    }
    ~ActiveQueryScope() override {
        if (active_query_session() != current_) std::terminate();
        native_.reset();
        active_query_session() = previous_;
    }
private:
    const QueryExecutionSession *previous_, *current_;
    std::unique_ptr<QueryExecutionSession::ActiveScope> native_;
};
}
std::unique_ptr<QueryExecutionSession::ActiveScope> QueryExecutionSession::activate_query() const {
    auto native = activate();
    if (!native) throw UnsupportedQueryExecutionPath("actual query Session activation unavailable");
    return std::make_unique<ActiveQueryScope>(this, std::move(native));
}
QueryExecutionSession::Ptr QueryExecutionSession::active_session() {
    const auto *active = active_query_session();
    return active ? active->local_self<QueryExecutionSession>() : Ptr{};
}
PlanningBorrow<const QueryExecution> QueryExecutionSession::execute_plan(LogicalPtr logical,
        CommandExecutionMode mode) const {
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<QueryExecution>::make(access,
        local_self<QueryExecutionSession>(), logical, catalyst::QueryPlanningTracker::Ptr{}, mode);
}
std::shared_ptr<SparkContext> QueryExecutionSession::spark_context() const {
    const auto backend = native_rdd_backend();
    if (!backend) throw UnsupportedQueryExecutionPath("actual Session SparkContext backend unavailable");
    const auto context = backend->spark_context();
    if (!context) throw std::logic_error("Session native backend returned no actual SparkContext");
    return context;
}
int32_t QueryExecutionSession::leaf_node_default_parallelism() const {
    const auto selected = planner();
    if (!selected) throw UnsupportedQueryExecutionPath("Session leaf parallelism requires its actual planner");
    const auto value = selected->settings().leaf_node_default_parallelism;
    if (!value || *value <= 0)
        throw UnsupportedQueryExecutionPath("actual Session leafNodeDefaultParallelism unavailable");
    return *value;
}
namespace {
SparkPlan::Ptr prepare_native_session_plan(QueryExecutionSession::Ptr session,const SparkPlan::Ptr &plan,
        const NativeBatchPreparationOptions &options,catalyst::PlanChangeLogSettings logging,
        PlanningBorrow<const adaptive::AdaptiveExecutionContext> pruning_context = {}) {
    auto active=session->activate_query();
    if (!active) throw UnsupportedQueryExecutionPath("native subquery preparation requires its actual Session");
    auto access=catalyst::CurrentAccess::get();
    // QueryExecution.scala:543: PlanSubqueries precedes the bounded cleanup /
    // requirements sequence. It recursively prepares optimized child LPs with
    // this same Session; no re-analysis, execution or alternate planner occurs.
    const auto rule=catalyst::NodeFactory<PlanSubqueries>::make(access,session);
    catalyst::PlanChangeLogger<SparkPlan> logger(logging);
    auto input=plan;
    const auto conf=session->sql_conf();
    if (conf->dynamic_partition_pruning_enabled() && !conf->exchange_reuse_enabled() &&
            !conf->dynamic_partition_pruning_reuse_broadcast_only()) {
        const auto dpp=catalyst::NodeFactory<dynamicpruning::PlanDynamicPruningFilters>::make(access,session,true,pruning_context);
        input=dpp->apply(plan);
        logger.log_rule(dpp->rule_name(),plan,input);
    }
    auto planned=rule->apply(input);
    logger.log_rule(rule->rule_name(),input,planned);
    auto effective = options;
    effective.subquery_reuse = options.subquery_reuse && conf->subquery_reuse_enabled();
    return prepare_native_batch_plan(planned,effective,std::move(logging));
}
}
QueryExecution::PhysicalRules QueryExecution::preparations(QueryExecutionSession::Ptr session,
        PlanningBorrow<const catalyst::Rule<SparkPlan>> adaptive_rule, bool subquery) {
    if (!session) throw std::invalid_argument("physical preparations require their actual Session");
    auto access = catalyst::CurrentAccess::get();
    const auto conf = session->sql_conf();
    if (!conf) throw UnsupportedQueryExecutionPath("physical preparations require query SQLConf");
    // This is the source Session preparation chain. The separate legacy
    // native profile does not replace its query-owned SQLConf policy.
    NativeBatchPreparationOptions options;
    options.requirements.num_shuffle_partitions = conf->num_shuffle_partitions();
    options.requirements.default_num_shuffle_partitions = conf->default_num_shuffle_partitions();
    options.requirements.max_single_partition_bytes = conf->max_single_partition_bytes();
    options.requirements.shuffle_spec.require_all_cluster_keys_for_co_partition = conf->require_all_cluster_keys_for_co_partition();
    options.requirements.statistics.cbo_enabled = conf->cbo_enabled();
    options.remove_redundant_projects = conf->remove_redundant_projects();
    options.ordering_aware_limit_offset = conf->ordering_aware_limit_offset();
    options.replace_hash_with_sort_aggregate = conf->replace_hash_with_sort_agg();
    options.remove_redundant_sorts = conf->remove_redundant_sorts();
    options.exchange_reuse = conf->exchange_reuse_enabled();
    options.subquery_reuse = conf->subquery_reuse_enabled();
    // QueryExecution.scala:531-563: eagerly assemble the original relation
    // preparation sequence before any rule runs. Missing dependencies fail
    // construction; callers never receive a partially assembled rule list.
    PhysicalRules rules;
    if (adaptive_rule) rules.push_back(adaptive_rule);
    rules.push_back(catalyst::NodeFactory<dynamicpruning::PlanDynamicPruningFilters>::make(access, session));
    rules.push_back(catalyst::NodeFactory<PlanSubqueries>::make(access, session));
    rules.push_back(catalyst::NodeFactory<RemoveRedundantProjects>::make(access, options.remove_redundant_projects));
    rules.push_back(catalyst::NodeFactory<exchange::EnsureRequirements>::make(access, options.optimize_out_repartition,
        exchange::EnsureRequirements::DistributionPtr{}, options.requirements));
    rules.push_back(catalyst::NodeFactory<InsertSortForLimitAndOffset>::make(access, options.ordering_aware_limit_offset));
    rules.push_back(catalyst::NodeFactory<ReplaceHashWithSortAgg>::make(access, options.replace_hash_with_sort_aggregate));
    rules.push_back(catalyst::NodeFactory<RemoveRedundantSorts>::make(access, options.remove_redundant_sorts));
    rules.push_back(catalyst::NodeFactory<RemoveRedundantWindowGroupLimits>::make(access, options.remove_redundant_window_group_limits));
    // Source ApplyColumnarRulesAndInsertTransitions / CollapseCodegenStages
    // belong to the JVM's local engine. This backend hands native columnar
    // regions to DuckDB's Task compiler instead (to_rdd / native lowering).
    // No JVM row conversion/codegen identity rules or plugin claims are added.
    if (!subquery)
        rules.push_back(catalyst::NodeFactory<reuse::ReuseExchangeAndSubquery>::make(access,
            options.exchange_reuse, options.subquery_reuse));
    return rules;
}
QueryExecution::PhysicalPtr QueryExecution::prepare_executed_plan(QueryExecutionSession::Ptr session, PhysicalPtr plan) {
    if (!session || !plan) throw std::invalid_argument("subquery preparation requires its actual Session and physical plan");
    auto active = session->activate_query();
    if (!active) throw UnsupportedQueryExecutionPath("subquery Session activation unavailable");
    const auto conf = session->sql_conf();
    if (!conf) throw UnsupportedQueryExecutionPath("subquery preparation requires query SQLConf");
    auto logging=catalyst::rule_executor_settings_from_sql_conf(std::const_pointer_cast<sql::internal::SQLConf>(conf)).plan_change_log;
    if (const auto options=session->native_batch_preparation_options())
        return prepare_native_session_plan(session,plan,*options,std::move(logging));
    return prepare_for_execution(preparations(session, {}, true),plan,std::move(logging));
}
QueryExecution::PhysicalPtr QueryExecution::prepare_executed_plan(QueryExecutionSession::Ptr session, LogicalPtr logical) {
    if (!session || !logical) throw std::invalid_argument("subquery preparation requires its actual Session and logical plan");
    auto active = session->activate_query();
    if (!active) throw UnsupportedQueryExecutionPath("subquery Session activation unavailable");
    auto planner = session->planner();
    if (!planner) throw UnsupportedQueryExecutionPath("subquery planner unavailable");
    // The source accepts an already optimized LP: do not re-analyze/re-optimize.
    return prepare_executed_plan(session, create_spark_plan(*planner, logical->clone()));
}
QueryExecution::PhysicalPtr QueryExecution::prepare_executed_plan(QueryExecutionSession::Ptr session,
        LogicalPtr logical, PlanningBorrow<const adaptive::AdaptiveExecutionContext> context) {
    if (!session || !logical || !context || context->session() != session)
        throw std::invalid_argument("adaptive subquery requires its actual Session and shared context");
    auto active = session->activate_query();
    if (!active) throw UnsupportedQueryExecutionPath("adaptive subquery Session activation unavailable");
    auto planner = session->planner();
    if (!planner) throw UnsupportedQueryExecutionPath("adaptive subquery planner unavailable");
    const auto physical = create_spark_plan(*planner, logical->clone());
    const auto rules = session->adaptive_subquery_preparations(context);
    return prepare_for_execution(rules, physical->clone(),
        catalyst::rule_executor_settings_from_sql_conf(std::const_pointer_cast<sql::internal::SQLConf>(session->sql_conf())).plan_change_log);
}

namespace c = catalyst;
PlanningBorrow<const adaptive::AdaptiveRulesHolder> QueryExecutionSession::adaptive_rules_holder() const {
    auto access = c::CurrentAccess::get();
    if (!adaptive_rules_) adaptive_rules_ = access.member(c::NodeFactory<adaptive::AdaptiveRulesHolder>::make(access));
    return access.local(adaptive_rules_);
}
adaptive::AQEOptimizerInputs QueryExecutionSession::adaptive_optimizer_inputs() const {
    throw UnsupportedQueryExecutionPath("native AQE optimizer collaborators unavailable");
}
PlanningBorrow<const adaptive::CostEvaluator> QueryExecutionSession::adaptive_cost_evaluator(const std::string &name) const {
    throw UnsupportedQueryExecutionPath("custom AQE cost evaluator unavailable: " + name);
}
void QueryExecutionSession::Trace(cppgc::Visitor *visitor) const {
    PlanningHeapObject::Trace(visitor);
    visitor->Trace(adaptive_rules_);
}
namespace {
std::atomic<int64_t> next_execution_id{0};
template<class T, class U> PlanningBorrow<T> plan_cast(const PlanningBorrow<U> &value) {
    auto access = CurrentAccess::get();
    return access.cast<T>(value);
}
template<class T> PlanningBorrow<const T> require(PlanningBorrow<const T> value, const char *name) {
    if (!value) throw UnsupportedQueryExecutionPath(name);
    return value;
}
template<class T> std::shared_ptr<const T> require(std::shared_ptr<const T> value, const char *name) {
    if (!value) throw UnsupportedQueryExecutionPath(name);
    return value;
}
QueryExecution::LogicalPtr require_logical(QueryExecution::LogicalPtr plan) {
    if (!plan) throw std::logic_error("QueryExecution collaborator returned null logical plan");
    return plan;
}
void require_window_group_limit(PlanningBorrow<const window::WindowGroupLimitExec> node) {
    const auto function=node?plan_cast<const c::RankingWindowFunction>(node->rank_like_function()):nullptr;
    const bool supported=function && (function->kind()==c::RankingWindowKind::RowNumber ||
        function->kind()==c::RankingWindowKind::Rank || function->kind()==c::RankingWindowKind::DenseRank);
    if(!node || node->limit()<=0 || node->order_spec().empty() || !supported ||
        !function->binding_matches_input() || function->data_type()!=duckdb::LogicalType::BIGINT || function->nullable() ||
        !exchange::ValidateRequirements::validate_node(*node))
        throw UnsupportedQueryExecutionPath("native WindowGroupLimit requires its positive ordered bound ranking");
    const c::AttributeSeq attributes(node->child()->output());
    const auto direct=[&](const c::Expression::Ptr &expression) {
        const auto key=plan_cast<const c::AttributeReference>(expression);
        const auto ordinal=key?attributes.index_of(key->expr_id()):-1;
        if(!key || ordinal<0 || (!key->nullable() && node->child()->output()[size_t(ordinal)]->nullable()) ||
            !key->with_qualifier({})->with_nullability(node->child()->output()[size_t(ordinal)]->nullable())->fast_equals(
                *node->child()->output()[size_t(ordinal)]->with_qualifier({})))
            throw UnsupportedQueryExecutionPath("native WindowGroupLimit requires exact direct input keys");
    };
    for(const auto &key:node->partition_spec())direct(key);
    for(const auto &order:node->order_spec())direct(order->child());
    for(const auto &order:node->output_ordering())direct(order->child());
    if(node->mode()==window::WindowGroupLimitMode::Final) {
        // Runtime lowering separately certifies the complete Single/Hash domain,
        // including computed children for which requirements are already met.
        const auto sorted=plan_cast<const SortExec>(node->child());
        const auto shuffle=sorted && !sorted->global()?plan_cast<const exchange::ShuffleExchangeExec>(sorted->child()):nullptr;
        const auto partial=shuffle?plan_cast<const window::WindowGroupLimitExec>(shuffle->child()):nullptr;
        if(partial) {
            if(partial->mode()!=window::WindowGroupLimitMode::Partial || partial->limit()!=node->limit() ||
                partial->partition_spec().size()!=node->partition_spec().size() ||
                partial->order_spec().size()!=node->order_spec().size())
                throw UnsupportedQueryExecutionPath("native WindowGroupLimit Final differs from its actual Partial");
            for(size_t i=0;i<node->partition_spec().size();++i)
                if(!partial->partition_spec()[i]->fast_equals(*node->partition_spec()[i]))
                    throw UnsupportedQueryExecutionPath("native WindowGroupLimit Partial/Final PARTITION differs");
            for(size_t i=0;i<node->order_spec().size();++i)
                if(!partial->order_spec()[i]->fast_equals(*node->order_spec()[i]))
                    throw UnsupportedQueryExecutionPath("native WindowGroupLimit Partial/Final ORDER differs");
            const auto original=plan_cast<const c::RankingWindowFunction>(partial->rank_like_function());
            if(!original || !original->definition() || !function->definition()->equals(*original->definition()))
                throw UnsupportedQueryExecutionPath("native WindowGroupLimit Partial/Final function differs");
            require_window_group_limit(partial);
        }
    } else if(node->mode()!=window::WindowGroupLimitMode::Partial)
        throw UnsupportedQueryExecutionPath("native WindowGroupLimit mode is unsupported");
}
} // namespace
namespace detail {
void require_native_rdd_plan(const SparkPlan::Ptr &root) {
    struct UnionFrame {
        PlanningBorrow<const UnionExec> node;
        SparkPlan::Attributes output;
        SparkPlan::Attributes first;
        std::vector<bool> nullable;
        size_t next_child = 0;
    };
    struct LeaveNode { SparkPlan::Ptr node; };
    using Work = std::variant<SparkPlan::Ptr, UnionFrame, LeaveNode>;
    std::vector<Work> pending{root};
    std::unordered_set<const SparkPlan *> active;
    const auto visit = [&](const SparkPlan::Ptr &node) { pending.emplace_back(node); };
    const auto visit_pair = [&](const SparkPlan::Ptr &first, const SparkPlan::Ptr &second) {
        visit(second);
        visit(first);
    };
    const auto check_node = [&](const SparkPlan::Ptr &node) {
        if (const auto scan = plan_cast<const columnar::InMemoryTableScanExec>(node)) {
            if (!scan->relation()->cache_builder()->uses_disk_fill() || !scan->is_materialized() ||
                !scan->session()->native_rdd_backend())
                throw UnsupportedQueryExecutionPath("native cache scan requires its materialized disk generation and backend");
            return;
        }
        if (const auto collector = plan_cast<const CollectMetricsExec>(node)) {
            visit(collector->child());
            return; // The actual backend qualifies every native aggregate state.
        }
        if (const auto sample = plan_cast<const SampleExec>(node)) {
            sample->validate_native_parameters(0);
            auto input = sample->child();
            while (plan_cast<const ProjectExec>(input) || plan_cast<const FilterExec>(input)) input = input->children()[0];
            if (!plan_cast<const datasources::v2::BatchScanExec>(input))
                throw UnsupportedQueryExecutionPath("native Sample currently requires fixed scan/P/F input");
            visit(sample->child()); return;
        }
        if (const auto generate = plan_cast<const GenerateExec>(node)) {
            if (const auto series = plan_cast<const c::NativeIntegerSeriesGenerator>(generate->generator());
                    series && !generate->outer() && (series->project_set() || series->lateral_ordinal() ||
                        (series->fixed_zero_step() && generate->required_child_output().empty()))) {
                visit(generate->child());
                return;
            }
            if (const auto stack = plan_cast<const c::Stack>(generate->generator())) {
                if (!stack->resolved() || !stack->deterministic() || !stack->binding_matches_input() || stack->num_rows() <= 0)
                    throw UnsupportedQueryExecutionPath("native Stack requires its resolved deterministic values and positive bound Int row count");
                visit(generate->child());
                return; // Native compilation rechecks the actual control value and column layout.
            }
            const auto collection = plan_cast<const c::CollectionGenerator>(generate->generator());
            const bool inline_generator = bool(plan_cast<const c::Inline>(generate->generator()));
            if (!collection || (!plan_cast<const c::Explode>(generate->generator()) &&
                    !plan_cast<const c::PosExplode>(generate->generator()) && !inline_generator) || !collection->resolved() ||
                    !collection->deterministic() || (collection->collection_type().id() != duckdb::LogicalTypeId::LIST &&
                    collection->collection_type().id() != duckdb::LogicalTypeId::ARRAY &&
                    (inline_generator || collection->collection_type().id() != duckdb::LogicalTypeId::MAP)))
                throw UnsupportedQueryExecutionPath("native Generate requires deterministic array/Map Explode/PosExplode or array-of-struct Inline");
            visit(generate->child());
            return; // Actual slots/schema and streaming-series graph are authenticated by the backend/Worker.
        }
        if (const auto replicate = plan_cast<const ReplicateRowsExec>(node)) {
            visit(replicate->child());
            return; // Typed narrow backend and Worker authenticate the restricted range graph.
        }
        if (const auto expand = plan_cast<const ExpandExec>(node)) {
            if (expand->projections().empty() || expand->children().size() != 1)
                throw UnsupportedQueryExecutionPath("native Expand requires its unary projection domain");
            for (const auto &projection : expand->projections()) {
                if (projection.size() != expand->output().size())
                    throw UnsupportedQueryExecutionPath("native Expand projection width differs from output");
                for (const auto &expression : projection)
                    if (!expression || !expression->deterministic())
                        throw UnsupportedQueryExecutionPath("native Expand requires deterministic projections");
            }
            // The typed backend authenticates the actual child, complete
            // storage layout and OneToOne domain; each consumer retains its
            // own Sort/Limit/Exchange or aggregate-phase certificate.
            visit(expand->child());
            return;
        }
        if(const auto candidate=plan_cast<const window::WindowGroupLimitExec>(node)) {
            require_window_group_limit(candidate);
            visit(candidate->child());return;
        }
        if(const auto window_node=plan_cast<const window::WindowExec>(node)) {
            if(window_node->window_expressions().empty() ||
                !exchange::ValidateRequirements::validate_node(*node) ||
                window_node->child()->output_partitioning()->num_partitions()<=0)
                throw UnsupportedQueryExecutionPath("native Window requires its actual complete Single or Hash domain");
            for(const auto &partition:window_node->partition_spec())
                if(!plan_cast<const c::AttributeReference>(partition))
                    throw UnsupportedQueryExecutionPath("native Window requires actual direct partition attributes");
            const auto candidate=plan_cast<const window::WindowGroupLimitExec>(window_node->child());
            if(candidate) {
                require_window_group_limit(candidate);
                if(candidate->mode()!=window::WindowGroupLimitMode::Final ||
                    candidate->partition_spec().size()!=window_node->partition_spec().size() ||
                    candidate->order_spec().size()!=window_node->order_spec().size())
                    throw UnsupportedQueryExecutionPath("native Window requires its matching WindowGroupLimit Final");
                for(size_t i=0;i<window_node->partition_spec().size();++i)
                    if(!candidate->partition_spec()[i]->fast_equals(*window_node->partition_spec()[i]))
                        throw UnsupportedQueryExecutionPath("native Window PARTITION differs from WindowGroupLimit Final");
                for(size_t i=0;i<window_node->order_spec().size();++i)
                    if(!candidate->order_spec()[i]->fast_equals(*window_node->order_spec()[i]))
                        throw UnsupportedQueryExecutionPath("native Window ORDER differs from WindowGroupLimit Final");
            }
            c::PlanningBorrow<const c::WindowFrame> common_frame;
            for(const auto &named:window_node->window_expressions()) {
                const auto alias=plan_cast<const c::Alias>(named);
                const auto expression=alias?plan_cast<const c::WindowExpression>(alias->child()):nullptr;
                const auto function=expression?plan_cast<const c::RankingWindowFunction>(expression->window_function()):nullptr;
                const auto spec=expression?expression->window_spec():nullptr;
                const auto frame=spec?plan_cast<const c::SpecifiedWindowFrame>(spec->frame_specification()):nullptr;
                const auto nth=expression?plan_cast<const c::NthValue>(expression->window_function()):nullptr;
                const auto navigation=expression?plan_cast<const c::LeadLag>(expression->window_function()):nullptr;
                const auto runtime=expression?plan_cast<const c::WindowFunction>(expression->window_function()):nullptr;
                const bool owned_runtime_operands=runtime && runtime->keeps_arguments_in_frame() &&
                    expression->window_function()->check_input_data_types().is_success();
                const auto aggregate=expression?plan_cast<const c::AggregateExpression>(expression->window_function()):nullptr;
                const auto native=aggregate?plan_cast<const c::NativeAggregateFunction>(aggregate->aggregate_function()):nullptr;
                const bool prefix=frame && plan_cast<const c::CurrentRow>(frame->upper()) && !window_node->order_spec().empty();
                const bool supported=frame && (frame->frame_type()==c::RowFrame || frame->frame_type()==c::RangeFrame ||
                    frame->frame_type()==c::GroupsFrame);
                if(!expression || !expression->resolved() || !frame || !supported ||
                    spec->partition_spec().size()!=window_node->partition_spec().size() ||
                    spec->order_spec().size()!=window_node->order_spec().size() ||
                    !((function && function->binding_matches_input() && !window_node->order_spec().empty() && function->accepts_frame(*frame)) ||
                      (nth && nth->binding_matches_input() && !window_node->order_spec().empty()) ||
                      (owned_runtime_operands && !candidate) ||
                      (navigation && navigation->binding_matches_input() && !window_node->order_spec().empty() && navigation->accepts_frame(*frame)) ||
                      (native && native->binding_matches_input() && aggregate->mode()==c::AggregateMode::Complete &&
                        !aggregate->is_distinct() && (!aggregate->filter() ||
                            (*aggregate->filter())->data_type() == duckdb::LogicalType::BOOLEAN))))
                    throw UnsupportedQueryExecutionPath("native Window requires a complete bound ranking/value/basic aggregate and its actual frame");
                if(common_frame && !common_frame->fast_equals(*frame))
                    throw UnsupportedQueryExecutionPath("native Window requires one common actual frame");
                common_frame=frame;
                if(candidate && (frame->exclusion()!=c::WindowFrameExclusion::NoOthers || !(frame->frame_type()==c::RowFrame) || !prefix ||
                    !plan_cast<const c::UnboundedPreceding>(frame->lower())))
                    throw UnsupportedQueryExecutionPath("WindowGroupLimit can feed only expanding ROWS-prefix functions");
                if(candidate && plan_cast<const c::SizeBasedWindowFunction>(expression->window_function()))
                    throw UnsupportedQueryExecutionPath("WindowGroupLimit cannot truncate a partition-size Window function");
                for(size_t i=0;i<spec->partition_spec().size();++i)
                    if(!spec->partition_spec()[i]->fast_equals(*window_node->partition_spec()[i]))
                        throw UnsupportedQueryExecutionPath("native Window expression partition tuple differs from its actual node");
                for(size_t i=0;i<spec->order_spec().size();++i)
                    if(!spec->order_spec()[i]->fast_equals(*window_node->order_spec()[i]))
                        throw UnsupportedQueryExecutionPath("native Window expression ORDER differs from its actual node");
            }
            std::unordered_set<c::ExprId,c::ExprIdHash> identities;
            for(const auto &attribute:window_node->output())
                if(!attribute || !identities.insert(attribute->expr_id()).second)
                    throw UnsupportedQueryExecutionPath("native Window requires unique actual input/result ExprIds");
            visit(window_node->child());return; // Native backend revalidates the private definition and complete RDD domain.
        }
        if (const auto coalesce = plan_cast<const CoalesceExec>(node)) {
            if (coalesce->num_partitions() <= 0 || node->children().size() != 1)
                throw UnsupportedQueryExecutionPath("native Coalesce requires its positive-count unary domain");
            const auto output = coalesce->output(), input = coalesce->child()->output();
            if (output.size() != input.size())
                throw UnsupportedQueryExecutionPath("native Coalesce changed its actual input width");
            for (size_t i = 0; i < output.size(); ++i)
                if (!output[i] || !input[i] || !output[i]->fast_equals(*input[i]))
                    throw UnsupportedQueryExecutionPath("native Coalesce changed actual input attributes");
            // Consume the actual child's complete RDD. Its source family and
            // this node's ancestors do not determine Coalesce's qualification.
            // The backend verifies groups/layout; Stage lowering keeps Sort
            // and LocalLimit above the exact completed group cutoff.
            visit(coalesce->child());
            return;
        }
        if (const auto union_node = plan_cast<const UnionExec>(node)) {
            const auto children = union_node->children();
            const auto output = union_node->output();
            if (children.size() > 128 || output.size() > 10000)
                throw UnsupportedQueryExecutionPath("native Union exceeds its positional batch domain");
            if (children.empty()) return;
            if (!children.front()) throw UnsupportedQueryExecutionPath("null native RDD physical node");
            const auto first = children.front()->output();
            if (output.size() != first.size())
                throw UnsupportedQueryExecutionPath("native Union output width differs from actual branches");
            pending.emplace_back(UnionFrame{union_node, output, first, std::vector<bool>(first.size(), false)});
            return; // Backend checks actual occurrence domains and complete layouts.
        }
        if (plan_cast<const datasources::v2::BatchScanExec>(node)) return;
        if(const auto range=plan_cast<const RangeExec>(node)) {
            const auto logical=range->range();
            if(logical && !logical->is_streaming() && (range->is_empty_range() ||
                    (range->num_slices()>0 && range->num_slices()<=10000)) &&
                node->children().empty() && node->output().size()==1)return;
            throw UnsupportedQueryExecutionPath("native Range requires its batch leaf and legal partition domain");
        }
        if(const auto local=plan_cast<const LocalTableScanExec>(node)) {
            // PP keeps its source UnknownPartitioning. This admission only
            // recognizes the original natural min(N,P) RDD domain; native
            // data identity is revalidated by the semantic owner and backend.
            if(local->get_stream())throw UnsupportedQueryExecutionPath("native LocalTableScan streaming source is unsupported");
            const auto count=local->row_count();

            const auto parallelism=local->leaf_node_default_parallelism();
            if(count && !parallelism)throw UnsupportedQueryExecutionPath("native LocalTableScan requires leafNodeDefaultParallelism");
            if(parallelism && *parallelism<=0)throw UnsupportedQueryExecutionPath("native LocalTableScan leafNodeDefaultParallelism must be positive");
            if(!node->children().empty())throw UnsupportedQueryExecutionPath("native LocalTableScan must retain its actual leaf shape");
            return;
        }
        if (const auto join=plan_cast<const joins::BroadcastNestedLoopJoinExec>(node)) {
            const joins::NativeBroadcastJoinSides sides(join->build_side());
            const auto build_node = join->children()[sides.build_index];
            const auto build=plan_cast<const exchange::BroadcastExchangeExec>(build_node);
            if((sides.supports(join->join_type()) || plan_cast<const c::FullOuter>(join->join_type())) && build) {
                visit_pair(join->children()[sides.stream_index], build->child());return;
            }
            throw UnsupportedQueryExecutionPath("native RDD physical operator is not qualified: BroadcastNestedLoopJoin (" +
                join->join_type()->to_string() + ", build " + (sides.build_index == 0 ? "left" : "right") +
                ", child " + build_node->node_name() + ")");
        }
        if (const auto join = plan_cast<const joins::BroadcastHashJoinExec>(node)) {
            const joins::NativeBroadcastJoinSides sides(join->build_side());
            const auto input = join->children()[sides.build_index];
            const auto view = plan_cast<const exchange::ReusedExchangeExec>(input);
            const auto build = plan_cast<const exchange::BroadcastExchangeExec>(
                view ? SparkPlan::Ptr(view->child()) : input);
            // NAAJ retains the same complete build handoff. The actual RDD
            // validates the null-aware broadcast mode; Task lowers it to native
            // three-valued MARK + NOT/Filter, including the empty RHS domain.
            if (sides.supports(join->join_type()) && build) {
                visit_pair(join->children()[sides.stream_index], build->child());return;
            }
        }

        if (const auto product=plan_cast<const joins::CartesianProductExec>(node)) {
            // The native backend authenticates both actual inputs and their
            // complete M x N domain. Admission must still qualify each child.
            visit_pair(product->left(), product->right());return;
        }

        if (plan_cast<const EmptyRelationExec>(node) || plan_cast<const RDDScanExec>(node)) return;
        if (const auto join = plan_cast<const joins::SortMergeJoinExec>(node)) {
            if (!join->is_skew_join() && (plan_cast<const c::InnerLike>(join->join_type()) || plan_cast<const c::LeftOuter>(join->join_type()) ||
                    plan_cast<const c::RightOuter>(join->join_type()) || plan_cast<const c::FullOuter>(join->join_type()) ||
                    c::LeftSemiOrAnti::unapply(join->join_type()) || plan_cast<const c::ExistenceJoin>(join->join_type()))) {
                visit_pair(join->left(), join->right()); return;
            }
        }
        if (const auto join = plan_cast<const joins::ShuffledHashJoinExec>(node)) {
            if (!join->is_skew_join() && (plan_cast<const c::InnerLike>(join->join_type()) ||
                    plan_cast<const c::LeftOuter>(join->join_type()) || plan_cast<const c::RightOuter>(join->join_type()) || plan_cast<const c::FullOuter>(join->join_type()) || ((plan_cast<const c::LeftSemi>(join->join_type()) || plan_cast<const c::LeftAnti>(join->join_type())) && join->build_side()==c::BuildRight)) && node->children().size() == 2) {
                visit_pair(node->children()[0], node->children()[1]); return;
            }
        }
        if (const auto aggregation = plan_cast<const aggregate::HashAggregateExec>(node)) {
            // NativeAggregatePhaseBinding checks the concrete RDD producer and
            // state layout, including mixed PartialMerge/DISTINCT Partial.
            if (!aggregation->is_streaming() && node->children().size() == 1 &&
                    exchange::ValidateRequirements::validate_node(*aggregation)) {
                visit(node->children()[0]);
                return;
            }
            throw UnsupportedQueryExecutionPath("native HashAggregate batch shape or input distribution is not qualified");
        }
        if (const auto aggregation=plan_cast<const aggregate::SortAggregateExec>(node)) {
            if (!aggregation->is_streaming()) {
                const auto calls = aggregation->aggregate_expressions();
                if (calls.empty() && !aggregation->grouping_expressions().empty() &&
                        aggregation->aggregate_attributes().empty() && node->children().size()==1 &&
                        exchange::ValidateRequirements::validate_node(*aggregation)) {
                    visit(node->children()[0]);return;
                }
                if (!calls.empty() && calls.front() && node->children().size()==1) {
                    const auto mode=calls.front()->mode();
                    if ((mode==c::AggregateMode::Partial || mode==c::AggregateMode::Final || mode==c::AggregateMode::Complete) &&
                            std::all_of(calls.begin(),calls.end(),[&](const auto &call) {
                                return call && call->mode()==mode && !call->is_distinct();
                            }) && exchange::ValidateRequirements::validate_node(*aggregation)) {
                        visit(node->children()[0]);return;
                    }
                }
            }
            throw UnsupportedQueryExecutionPath("native SortAggregate phase or ordered input is not qualified");
        }
        const auto sort=plan_cast<const SortExec>(node);
        const bool native_sort=sort && (!sort->global() ||
            sort->child()->output_partitioning()->satisfies(*sort->required_child_distribution()[0]));
        if(const auto topk=plan_cast<const TakeOrderedAndProjectExec>(node)) {
            // Empty bounds use the existing authenticated NativeEmpty branch;
            // only nonempty work proceeds to Candidate/Final phase binding.
            const bool empty_result=topk->limit()>=0 && topk->offset()>=topk->limit();
            // COUNT(*) can prune the payload after ordering. Native TopK
            // still consumes its sort keys and exports the private row carrier.
            if((empty_result || !topk->child()->output().empty()) && topk->children().size()==1 &&
                !topk->sort_order().empty() && topk->limit()>=0 && topk->offset()>=0) {
                visit(topk->child());return;
            }
            throw UnsupportedQueryExecutionPath("native TakeOrdered bounds or business domain are not qualified");
        }
        if(const auto collect=plan_cast<const CollectLimitExec>(node)) {
            if(!collect->output().empty() && collect->children().size()==1 && collect->offset()>=0 &&
                (collect->limit()>=0 ||
                 (collect->limit()==-1 && collect->offset()>0))) {
                visit(collect->child());return;
            }
            throw UnsupportedQueryExecutionPath("native CollectLimit bounds or business domain are not qualified");
        }
        const auto limit=plan_cast<const BaseLimitExec>(node);
        const auto global_limit=plan_cast<const GlobalLimitExec>(node);
        const bool native_limit=limit &&
            ((plan_cast<const LocalLimitExec>(node) && limit->limit()>=0) ||
             (global_limit && plan_cast<const c::SinglePartition>(global_limit->child()->output_partitioning())));
        const auto shuffle = plan_cast<const exchange::ShuffleExchangeExec>(node);
        const bool native_shuffle = shuffle &&
            exchange::native_shuffle_layout(*shuffle) != exchange::NativeShuffleLayout::Unsupported;
        if ((plan_cast<const ProjectExec>(node) || plan_cast<const FilterExec>(node) || native_shuffle || native_sort || native_limit) &&
                node->children().size() == 1) {
            visit(node->children()[0]); return;
        }
        throw UnsupportedQueryExecutionPath("native RDD physical operator is not qualified: " + node->node_name());
    };
    while (!pending.empty()) {
        auto work = std::move(pending.back());
        pending.pop_back();
        if (const auto *leave = std::get_if<LeaveNode>(&work)) {
            active.erase(leave->node.operator->());
            continue;
        }
        if (auto *frame = std::get_if<UnionFrame>(&work)) {
            const auto children = frame->node->children();
            if (frame->next_child == children.size()) {
                for (size_t i = 0; i < frame->output.size(); ++i)
                    if (!frame->output[i] || !frame->output[i]->fast_equals(*frame->first[i]->with_nullability(frame->nullable[i])))
                        throw UnsupportedQueryExecutionPath("native Union output identity/nullability differs from actual branches");
                continue;
            }
            const auto child = children[frame->next_child++];
            if (!child) throw UnsupportedQueryExecutionPath("null native RDD physical node");
            const auto branch = child->output();
            if (branch.size() != frame->first.size())
                throw UnsupportedQueryExecutionPath("native Union branch output widths differ");
            for (size_t i = 0; i < branch.size(); ++i) {
                if (!branch[i] || !frame->first[i] ||
                        !branch[i]->data_type().EqualsIncludingCollation(frame->first[i]->data_type()) ||
                        !c::same_type_annotations(branch[i]->type_annotations(), frame->first[i]->type_annotations()))
                    throw UnsupportedQueryExecutionPath("native Union requires aligned actual branch types/annotations");
                frame->nullable[i] = frame->nullable[i] || branch[i]->nullable();
            }
            // Resume the Union only after this branch has passed admission.
            pending.emplace_back(std::move(*frame));
            visit(child);
            continue;
        }
        const auto &node = std::get<SparkPlan::Ptr>(work);
        if (!node) throw UnsupportedQueryExecutionPath("null native RDD physical node");
        if (!active.insert(node.operator->()).second)
            throw UnsupportedQueryExecutionPath("cycle in native RDD physical plan");
        pending.emplace_back(LeaveNode{node});
        check_node(node);
    }
}
} // namespace detail
QueryExecution::BaseGCArgs QueryExecution::prepare_base(PlanningOwnerAccess &access, QueryExecutionSession::Ptr session_value,
        LogicalPtr logical_value, c::QueryPlanningTracker::Ptr tracker_value, CommandExecutionMode mode,
        ShuffleCleanupMode cleanup, c::PlanningPlanChangeLogSettings logging, CacheSubstitution caching) {
    if (!session_value || !logical_value) throw std::invalid_argument("QueryExecution requires actual session and logical plan");
    if (!tracker_value) tracker_value = c::NodeFactory<c::QueryPlanningTracker>::make(access);
    auto session = access.member(session_value);
    auto logical = access.member(logical_value);
    auto tracker = access.member(tracker_value);
    auto stored_logging = logging.store(access);
    return {session, logical, tracker, mode, cleanup, std::move(stored_logging), next_execution_id.fetch_add(1), caching};
}
QueryExecution::GCArgs QueryExecution::prepare(PlanningOwnerAccess &access, QueryExecutionSession::Ptr session,
        LogicalPtr logical, c::QueryPlanningTracker::Ptr tracker, CommandExecutionMode mode,
        ShuffleCleanupMode cleanup, c::PlanningPlanChangeLogSettings logging, CacheSubstitution caching) {
    return prepare_base(access, session, logical, tracker, mode, cleanup, std::move(logging), caching);
}
QueryExecution::Ptr QueryExecution::without_cache_substitution() const {
    auto access = CurrentAccess::get();
    const auto original = command_executed()->clone();
    return c::NodeFactory<QueryExecution>::make(access,session(),original,c::QueryPlanningTracker::Ptr{},
        CommandExecutionMode::Skip,fields_.get<4>(),c::PlanningPlanChangeLogSettings{},CacheSubstitution::Bypassed);
}
QueryExecutionSession::Ptr QueryExecution::session() const {
    auto access = CurrentAccess::get(); return access.local(fields_.get<0>());
}
QueryExecution::LogicalPtr QueryExecution::logical() const {
    auto access = CurrentAccess::get(); return access.local(fields_.get<1>());
}
c::QueryPlanningTracker::Ptr QueryExecution::tracker() const {
    auto access = CurrentAccess::get(); return access.local(fields_.get<2>());
}
c::PlanChangeLogSettings QueryExecution::log_settings() const {
    auto access = CurrentAccess::get();
    return c::PlanningPlanChangeLogSettings::read(access, fields_.get<5>());
}
QueryExecution::NativeBatchProfile::GCArgs QueryExecution::NativeBatchProfile::prepare(PlanningOwnerAccess &access,
        std::optional<NativeBatchPreparationOptions> options, PlanningBorrow<const SparkPlanRDDBackend> backend) {
    std::optional<NativeBatchPreparationOptions::Stored> stored;
    if (options) stored.emplace(NativeBatchPreparationOptions::store(access, *options));
    return {std::move(stored), access.member(backend)};
}
void QueryExecution::NativeBatchProfile::Trace(cppgc::Visitor *visitor) const {
    fields_.Trace(visitor); PlanningHeapObject::Trace(visitor);
}
std::optional<NativeBatchPreparationOptions> QueryExecution::NativeBatchProfile::options() const {
    auto access = CurrentAccess::get();
    const auto &stored = fields_.get<0>();
    if (!stored) return {};
    return NativeBatchPreparationOptions::read(access, *stored);
}
PlanningBorrow<const SparkPlanRDDBackend> QueryExecution::NativeBatchProfile::backend() const {
    auto access = CurrentAccess::get(); return access.local(fields_.get<1>());
}
PlanningBorrow<const QueryExecution::NativeBatchProfile> QueryExecution::native_batch_profile() const {
    return native_batch_profile_.get([&] {
        auto active_session = session();
        auto options = active_session->native_batch_preparation_options();
        auto backend = options ? active_session->native_rdd_backend() : PlanningBorrow<const SparkPlanRDDBackend>();
        auto access = CurrentAccess::get();
        return c::NodeFactory<NativeBatchProfile>::make(access, std::move(options), backend);
    });
}
QueryExecution::LogicalPtr QueryExecution::analyzed() const {
    return lemo::diagnose_compilation("lp.analysis",__FILE__,__LINE__,[&] { return "QueryExecution"; },[&]() -> LogicalPtr {
    return analyzed_.get([&] {
        try {
            auto plan = execute_phase(c::QueryPlanningTracker::analysis, [&] {
                c::BinaryBindingCheckScope binding_checks;
                return require_logical(require(session()->analyzer(), "Analyzer unavailable")
                    ->execute_and_check(logical(), *tracker()));
            });
            tracker()->set_analyzed(plan);
            return plan;
        } catch (const std::bad_alloc &) { throw; }
        catch (const lemo::Cancelled &) { throw; }
        catch (...) { tracker()->set_analysis_failed(logical()); throw; }
    });

    });
}
QueryExecution::LogicalPtr QueryExecution::command_executed() const {
    return lemo::diagnose_compilation("lp.command",__FILE__,__LINE__,[&] { return "QueryExecution"; },[&]() -> LogicalPtr {
    return command_executed_.get([&]() -> LogicalPtr {
        switch (command_execution_mode()) {
        case CommandExecutionMode::NonRoot:
            return analyzed()->map_children([this](const LogicalPtr &child) { return eagerly_execute_commands(child); });
        case CommandExecutionMode::All: return eagerly_execute_commands(analyzed());
        case CommandExecutionMode::Skip: return analyzed();
        }
        throw std::logic_error("invalid CommandExecutionMode");
    });

    });
}
QueryExecution::LogicalPtr QueryExecution::normalized() const {
    return lemo::diagnose_compilation("lp.normalize",__FILE__,__LINE__,[&] { return "QueryExecution"; },[&]() -> LogicalPtr {
    return normalized_.get([&] {
        auto current_tracker = tracker();
        return normalize(*session(), command_executed(), &*current_tracker, log_settings());
    });

    });
}
QueryExecution::LogicalPtr QueryExecution::with_cached_data() const {
    return lemo::diagnose_compilation("lp.cache",__FILE__,__LINE__,[&] { return "QueryExecution"; },[&]() -> LogicalPtr {
    return cached_.get([&] {
        auto current_session = session();
        auto active = current_session->activate_query();
        if (!active) throw UnsupportedQueryExecutionPath("session activation scope unavailable");
        assert_analyzed(); assert_supported();
        if (fields_.get<7>() == CacheSubstitution::Bypassed) return require_logical(normalized()->clone());
        const auto input = normalized();
        // With no normalization and no cache entries, the checked analyzed
        // plan has no cache consumer. Keep the stage clone and let the
        // optimizer independently check its own input as usual.
        auto access = CurrentAccess::get();
        if (current_session->unsupported_operation_check_enabled() &&
            access.same_identity(input, analyzed()) && current_session->cache_lookup_is_noop() &&
            current_session->plan_normalization_rules().empty())
            return require_logical(input->clone());
        return require_logical(current_session->use_cached_data(input->clone()));
    });

    });
}
QueryExecution::LogicalPtr QueryExecution::optimized_plan() const {
    return lemo::diagnose_compilation("lp.optimize",__FILE__,__LINE__,[&] { return "QueryExecution"; },[&]() -> LogicalPtr {
    return optimized_.get([&] {
        assert_command_executed();
        return execute_phase(c::QueryPlanningTracker::optimization, [&] {
            c::BinaryBindingCheckScope binding_checks;
            auto plan = require_logical(require(session()->optimizer(), "Optimizer unavailable")
                ->execute_and_track(with_cached_data()->clone(), *tracker()));
            plan->set_analyzed();
            return plan;
        });
    });

    });
}
QueryExecution::PhysicalPtr QueryExecution::spark_plan() const {
    return lemo::diagnose_compilation("pp.plan",__FILE__,__LINE__,[&] { return "QueryExecution"; },[&]() -> PhysicalPtr {
    return spark_.get([&] {
        assert_optimized();
        return execute_phase(c::QueryPlanningTracker::planning, [&] {
            return create_spark_plan(*require(planner(), "SparkPlanner unavailable"), optimized_plan()->clone());
        });
    });

    });
}
QueryExecution::PhysicalPtr QueryExecution::executed_plan(
        PlanningBorrow<const adaptive::AdaptiveExecutionContext> pruning_context) const {
    auto access = CurrentAccess::get();
    if (pruning_context && (pruning_context->query_execution() != local_self<QueryExecution>() ||
            (execution_preparation_started_ && pruning_context != access.local(executed_pruning_context_))))
        throw std::invalid_argument("native DPP preparation received a different query Context");
    if (!execution_preparation_started_) {
        executed_pruning_context_ = access.member(pruning_context);
        execution_preparation_started_ = true;
    }
    pruning_context = access.local(executed_pruning_context_);
    return lemo::diagnose_compilation("pp.prepare",__FILE__,__LINE__,[&] { return "QueryExecution"; },[&]() -> PhysicalPtr {
    return executed_.get([&] {
        assert_optimized();
        auto plan = execute_phase(c::QueryPlanningTracker::planning, [&] {
            const auto profile = native_batch_profile();
            const auto options = profile->options();
            if (options) {
                auto prepared = prepare_native_session_plan(session(),spark_plan()->clone(),*options,log_settings(),pruning_context);
                if (session()->sql_conf()->adaptive_execution_enabled())
                    prepared = adaptive::AdaptiveSparkPlanExec::prepare_initial_physical_plan(session(),prepared);
                return prepared;
            }
            auto rules = preparations();
            auto candidate = spark_plan()->clone();
            return prepare_for_execution(rules, candidate, log_settings());
        });
        tracker()->set_ready_for_execution();
        return plan;
    });

    });
}
PlanningRDD::Ptr QueryExecution::to_rdd() const {
    return lemo::diagnose_compilation("rdd.build",__FILE__,__LINE__,[&] { return "QueryExecution"; },[&]() -> PlanningRDD::Ptr {
    return rdd_.get([&]() -> PlanningRDD::Ptr {
        auto plan = executed_plan();
        const auto profile = native_batch_profile();
        if (profile->options()) {
            auto active = session()->activate_query();
            if (!active) throw UnsupportedQueryExecutionPath("session activation scope unavailable");
            detail::require_native_rdd_plan(plan);
            plan->bind_rdd_backend(require(profile->backend(), "native RDD backend unavailable"));
            auto parent = plan->execute();
            auto conf = require(session()->sql_conf(), "SQLConf unavailable");
            auto access = CurrentAccess::get();
            return access.cast<const PlanningRDD>(c::NodeFactory<SQLPlanningRDD>::make(access, parent, *conf));
        }
        auto parent = plan->execute();
        auto conf = require(session()->sql_conf(), "SQLConf unavailable");
        auto access = CurrentAccess::get();
        return access.cast<const PlanningRDD>(c::NodeFactory<SQLPlanningRDD>::make(access, parent, *conf));
    });

    });
}
void QueryExecution::Trace(cppgc::Visitor *visitor) const {
    fields_.Trace(visitor);
    native_batch_profile_.Trace(visitor);
    analyzed_.Trace(visitor); command_executed_.Trace(visitor); normalized_.Trace(visitor);
    cached_.Trace(visitor); optimized_.Trace(visitor); spark_.Trace(visitor); executed_.Trace(visitor); rdd_.Trace(visitor);
    visitor->Trace(executed_pruning_context_);
    PlanningHeapObject::Trace(visitor);
}
bool QueryExecution::is_lazy_analysis() const {
    // This is a source ordinary lazy val, unlike the phase LazyTry caches:
    // initialization failures leave it eligible for another attempt.
    if (!is_lazy_analysis_ready_) {
        is_lazy_analysis_ = logical()->exists([](const LogicalPtr &plan) {
            for (const auto &expression : plan->expressions())
                if (expression->exists([](const c::Expression::Ptr &node) {
                    return dynamic_cast<const c::LazyExpression *>(&*node) != nullptr;
                })) return true;
            return false;
        });
        is_lazy_analysis_ready_ = true;
    }
    return is_lazy_analysis_;
}
void QueryExecution::assert_analyzed() const {
    try { (void)analyzed(); }
    catch (const c::AnalysisException &) {
        auto access = CurrentAccess::get();
        session()->analysis_error(local_self<QueryExecution>(), c::PlanningFailure::capture_current(access));
        throw;
    }
}
void QueryExecution::assert_supported() const {
    if (session()->unsupported_operation_check_enabled()) session()->check_for_batch(analyzed());
}
QueryExecution::LogicalPtr QueryExecution::eagerly_execute_commands(const LogicalPtr &plan) const {
    auto access = CurrentAccess::get();
    const auto eagerly_execute = [&](const LogicalPtr &command, const std::string &name,
            CommandExecutionMode mode) -> LogicalPtr {
        tracker()->set_ready_for_execution();
        const auto execution = session()->execute_plan(command, mode);
        if (!execution) throw std::logic_error("Session executePlan returned no command QueryExecution");
        const auto result = SQLExecution::with_new_execution_id(execution, std::optional<std::string>{name}, [&] {
            return execution->executed_plan()->execute_collect();
        });
        if (!result) throw std::logic_error("eager command returned no completed result");
        return c::NodeFactory<c::CommandResult>::make(access, execution->analyzed()->output(),
            execution->command_executed(), execution->executed_plan(), result);
    };
    return plan->transform_down([&](const LogicalPtr &node) -> std::optional<LogicalPtr> {
        if (const auto multiple = access.cast<const c::Union>(node)) {
            const auto children = multiple->children();
            if (std::all_of(children.begin(), children.end(), [&](const LogicalPtr &child) {
                    return bool(access.cast<const c::Command>(child));
                }))
                return eagerly_execute(node, "multi-commands", CommandExecutionMode::Skip);
        }
        if (access.cast<const c::Command>(node))
            return eagerly_execute(node, "command", CommandExecutionMode::NonRoot);
        return {};
    });
}
PlanningBorrow<const SparkPlanner> QueryExecution::planner() const { return session()->planner(); }
QueryExecution::PhysicalRules QueryExecution::preparations() const {
    throw UnsupportedQueryExecutionPath("complete QueryExecution.scala:531-563 preparations/native Task adaptation unavailable");
}
QueryExecution::LogicalPtr QueryExecution::normalize(const QueryExecutionSession &session, const LogicalPtr &plan,
    const c::QueryPlanningTracker *tracker, c::PlanChangeLogSettings settings) {
    auto current = require_logical(plan);
    const auto rules = session.plan_normalization_rules();
    if (rules.empty()) return current;
    c::PlanChangeLogger<c::LogicalPlan> logger(std::move(settings));
    for (const auto &rule : rules) {
        if (!rule) throw std::invalid_argument("null plan normalization rule");
        const auto start = std::chrono::steady_clock::now();
        auto result = require_logical(rule->apply(current));
        const auto elapsed = std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - start).count();
        if (tracker) tracker->record_rule_invocation(rule->rule_name(), elapsed, !result->fast_equals(*current));
        logger.log_rule(rule->rule_name(), current, result);
        current = std::move(result);
    }
    logger.log_batch("Plan Normalization", plan, current);
    return current;
}
QueryExecution::PhysicalPtr QueryExecution::create_spark_plan(const SparkPlanner &planner, const LogicalPtr &plan) {
    auto access = CurrentAccess::get();
    auto result = planner.plan(c::NodeFactory<c::ReturnAnswer>::make(access, require_logical(plan))).next();
    if (!result) throw std::logic_error("SparkPlanner returned null first candidate");
    return result;
}
QueryExecution::PhysicalPtr QueryExecution::prepare_for_execution(const PhysicalRules &rules,
    const PhysicalPtr &plan, c::PlanChangeLogSettings settings) {
    if (!plan) throw std::invalid_argument("null physical preparation input");
    c::PlanChangeLogger<SparkPlan> logger(std::move(settings));
    auto current = prepare_native_expression_keys(plan);
    for (const auto &rule : rules) {
        if (!rule) throw std::invalid_argument("null physical preparation rule");
        auto result = rule->apply(current);
        if (!result) throw std::logic_error("physical preparation returned null plan");
        logger.log_rule(rule->rule_name(), current, result);
        current = std::move(result);
    }
    logger.log_batch("Preparations", plan, current);
    return current;
}
} // namespace lemo::execution
