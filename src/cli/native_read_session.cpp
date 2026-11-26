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
#include "lemo/cli/native_read_session.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/cli/native_scalar_subquery_runtime.hpp"
#include "lemo/cli/native_in_subquery_runtime.hpp"
#include "lemo/cli/native_metadata_only_query_host.hpp"
#include "lemo/execution/datasources/v2/distribution_and_ordering_utils.hpp"
#include <algorithm>
#include "lemo/native_planning/catalyst_analyzer_settings.hpp"
#include "lemo/native_planning/catalyst_optimizer_settings.hpp"
#include "lemo/native_planning/catalyst_optimizer_read.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_set_operations.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/native_planning/distribution.hpp"
#include "lemo/duckdb/semantic.hpp"
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include "lemo/execution/spark_optimizer.hpp"
#include "lemo/execution/adaptive/adaptive_rules_holder.hpp"
#include "lemo/execution/adaptive/aqe_optimizer.hpp"
#include "lemo/catalyst/catalog/catalog_manager.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/spark_task/aggregate.hpp"
#include "lemo/execution/aggregate/hash_aggregate_exec.hpp"
#include "lemo/rdd/thread_context.hpp"
#include "lemo/execution/spark_planner_backend.hpp"
#include <thread>
namespace lemo {
namespace {
namespace c = catalyst;
namespace e = execution;
using SessionPtr = NativeReadSession::Ptr;
// Only synchronous owner scopes borrow this pointer. No managed view is stored
// in an inheritable ThreadContext/DynamicVariable or carried to a Task thread.
const NativeReadSession *&active_binding() {
    static thread_local const NativeReadSession *active = nullptr;
    return active;
}
template<class T> execution::PlanningBorrow<const T> required(execution::PlanningBorrow<const T> owner, const char *name) {
    if (!owner) throw std::invalid_argument(std::string("NativeReadSession requires ") + name);
    return owner;
}
NativeReadCachePolicy require_policy(NativeReadCachePolicy policy) {
    if (policy != NativeReadCachePolicy::DisabledRegistration && policy != NativeReadCachePolicy::SharedRegistry)
        throw e::UnsupportedQueryExecutionPath("native read cache registration/reuse policy is unsupported");
    return policy;
}
NativeReadSessionOptions require_options(NativeReadSessionOptions options) {
    for (const auto &rule : options.normalization_rules)
        if (!rule) throw std::invalid_argument("NativeReadSession normalization rule is null");
    for (const auto *rules : {&options.resolution_rules, &options.hint_resolution_rules, &options.post_hoc_resolution_rules})
        for (const auto &rule : *rules)
            if (!rule) throw std::invalid_argument("NativeReadSession Analyzer extension rule is null");
    for (const auto &check : options.extended_check_rules)
        if (!bool(check.state())) throw std::invalid_argument("NativeReadSession Analyzer extension check is empty");
    if (options.warning && !bool(options.warning->state()))
        throw std::invalid_argument("NativeReadSession graph-warning callback is empty");
    return options;
}
class ReadAnalyzer final : public c::Analyzer {
private:
    friend struct c::NodeFactory<ReadAnalyzer>;
    using StoredRules = NativeReadSessionOptions::StoredRules;
    using StoredChecks = NativeReadSessionOptions::StoredChecks;
    struct GCArgs {
        c::Analyzer::BaseGCArgs base;
        std::tuple<StoredRules, StoredRules, StoredRules, StoredChecks> extensions;
    };
    static GCArgs prepare(e::PlanningOwnerAccess &access, e::PlanningBorrow<const c::CatalogManager> catalog,
            c::AnalyzerSettings settings, const NativeReadSessionOptions &options) {
        return {c::Analyzer::prepare_base(access, catalog, std::move(settings)), {
            c::FieldCodec<NativeReadSessionOptions::LogicalRules>::store(access, options.resolution_rules),
            c::FieldCodec<NativeReadSessionOptions::LogicalRules>::store(access, options.hint_resolution_rules),
            c::FieldCodec<NativeReadSessionOptions::LogicalRules>::store(access, options.post_hoc_resolution_rules),
            c::FieldCodec<NativeReadSessionOptions::ExtendedChecks>::store(access, options.extended_check_rules)}};
    }
public:
    ReadAnalyzer(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : c::Analyzer(access, std::move(args.base)), extensions_(std::move(args.extensions)) {}
    void Trace(cppgc::Visitor *visitor) const override {
        c::Analyzer::Trace(visitor); extensions_.Trace(visitor);
    }
    NativeReadSessionOptions::LogicalRules extended_resolution_rules() const override {
        auto access = e::CurrentAccess::get(); return c::FieldRead<StoredRules>::read(access, extensions_.get<0>());
    }
    NativeReadSessionOptions::LogicalRules hint_resolution_rules() const override {
        auto access = e::CurrentAccess::get(); return c::FieldRead<StoredRules>::read(access, extensions_.get<1>());
    }
    NativeReadSessionOptions::LogicalRules post_hoc_resolution_rules() const override {
        auto access = e::CurrentAccess::get(); return c::FieldRead<StoredRules>::read(access, extensions_.get<2>());
    }
    NativeReadSessionOptions::ExtendedChecks extended_check_rules() const override {
        auto access = e::CurrentAccess::get(); return c::FieldRead<StoredChecks>::read(access, extensions_.get<3>());
    }
private:
    c::PlanningFields<StoredRules, StoredRules, StoredRules, StoredChecks> extensions_;
protected:
    bool is_view(const std::vector<std::string> &) const override {
        throw c::UnsupportedAnalysisPath("native bound read does not provide View catalog lookup");
    }
};
c::AnalyzerSettings analyzer_settings(NativeReadConnectionAttachment connection,
        e::PlanningBorrow<const c::CatalogManager> catalog, e::PlanningBorrow<const c::HintErrorHandler> hints,
        NativeReadSQLConfAttachment conf) {
    const auto sensitive = conf.get()->case_sensitive_analysis();
    auto access = e::CurrentAccess::get();
    auto names = c::PlanningClosure<bool(const std::string &, const std::string &)>::make(access, std::tuple<bool>{sensitive},
        [](e::PlanningOwnerAccess &, const std::tuple<bool> &state, const std::string &left, const std::string &right) {
            return std::get<0>(state) ? left == right : duckdb::Identifier(left) == duckdb::Identifier(right);
        });
    return make_native_read_analyzer_settings(access, std::move(connection), catalog, hints, std::move(conf), std::move(names));
}
class NativeReadPlannerBackend final : public e::SparkPlannerBackend {
public:
    bool hash_key_supported(const c::Expression::Ptr &expression) const override {
        auto access = e::CurrentAccess::get();
        auto connection = fields_.get<0>().get().get();
        if (!expression || !expression->resolved() || !expression->deterministic()) return false;
        const auto attribute = access.cast<const c::AttributeReference>(expression);
        if (!attribute) {
            // ExtractEquiJoinKeys' two NULL-safe components are materialized
            // by the mandatory native key-slot adapter before requirements.
            const auto coalesce = access.cast<const c::Coalesce>(expression);
            const auto is_null = access.cast<const c::IsNull>(expression);
            const auto args = expression->children();
            const bool value_key = coalesce && args.size() == 2 &&
                access.cast<const c::AttributeReference>(args[0]) && access.cast<const c::Literal>(args[1]) &&
                !args[1]->nullable();
            const bool null_key = is_null && access.cast<const c::AttributeReference>(is_null->child());
            if (!value_key && !null_key) return false;
            (void)CatalystExpressionCompiler(*connection, c::AttributeSeq(expression->references().to_seq())).compile(expression);
        }
        return hash_value_supported(expression);
    }
    bool hash_value_supported(const c::Expression::Ptr &expression, bool prepared_key = false) const {
        auto access = e::CurrentAccess::get();
        const auto connection = fields_.get<0>().get().get();
        if (!expression || !expression->resolved() || !expression->deterministic()) return false;
        const auto type = expression->data_type();
        const auto annotations = expression->type_annotations();
        // The existing native type eligibility intersected with the currently
        // installed scalar Shuffle domain; no new type policy is introduced.
        if (!native_join_hash_type(type, true) || type.HasAlias() ||
            type.id() == duckdb::LogicalTypeId::UUID || type.id() == duckdb::LogicalTypeId::TIMESTAMP_TZ ||
            (annotations && (!annotations->fields().empty() || !annotations->children().empty() || annotations->contains_null())))
            return false;
        CatalystExpressionCompiler compiler(*connection, c::AttributeSeq({}));
        const auto equality = compiler.bind_equality(c::NodeFactory<c::EqualTo>::make(access, expression, expression));
        const auto &facts = equality->native_binding();
        if (!facts || !facts->consistent || facts->volatile_expression || facts->can_throw)
            throw std::invalid_argument("native Join hash equality binding is inconsistent or observable");
        // A session default collation may transform even a plain VARCHAR.
        // Binary scalar routing cannot advertise that transformed key as raw.
        if (prepared_key) return facts->non_null_inputs_produce_non_null;
        auto grouped = prepare_native_grouping_key(*connection,
            duckdb::make_uniq<duckdb::BoundReferenceExpression>(type, 0));
        const auto *reference = dynamic_cast<const duckdb::BoundReferenceExpression *>(grouped.key.get());
        if (grouped.requires_representative) return false;
        if (!facts->non_null_inputs_produce_non_null || !reference || reference->Index() != 0 ||
            !reference->GetReturnType().EqualsIncludingCollation(type))
            throw std::invalid_argument("native Join hash preparation changed its scalar slot/type");
        return true;
    }
    c::LogicalPlan::Ptr prepare_aggregate(const c::LogicalPlan::Ptr &plan) const override {
        const auto aggregate=e::CurrentAccess::get().cast<const c::Aggregate>(plan);
        if (!aggregate) return plan;
        return prepare_native_aggregate_grouping(*fields_.get<0>().get().get(),aggregate);
    }
    c::Expression::Ptr normalize_key(const c::Expression::Ptr &key) const override {
        const auto connection=fields_.get<0>().get().get();
        if (!hash_value_supported(key,native_prepared_group_key(*connection,key,{})))
            throw e::UnsupportedQueryExecutionPath("native aggregate grouping requires a qualified direct scalar key");
        return key;
    }
    e::SparkPlan::Ptr make_aggregate(e::aggregate::AggregateExecRequest request) const override {
        auto access = e::CurrentAccess::get();
        auto connection = fields_.get<0>().get().get();
        if (request.is_streaming) throw e::UnsupportedQueryExecutionPath("native read aggregation requires batch phases");
        // Preserve AggUtils's named key identities while evaluating derived
        // keys in the existing native Project pipeline before the Partial.
        const auto input = request.child->output();
        e::ProjectExec::NamedList projections(input.begin(),input.end());
        bool derived = false;
        for (auto &group : request.grouping_expressions) {
            if (access.cast<const c::AttributeReference>(group)) continue;
            if (!hash_value_supported(group,native_prepared_group_key(*connection,group,request.child)))
                throw e::UnsupportedQueryExecutionPath("native aggregate derived key has no qualified Hash semantics");
            for (const auto &column : input)
                if (column->expr_id() == group->expr_id())
                    throw std::invalid_argument("derived grouping key reuses an unrelated input identity");
            projections.push_back(group); group = group->to_attribute(); derived = true;
        }
        if (derived) request.child = c::NodeFactory<e::ProjectExec>::make(access,std::move(projections),request.child);
        const bool keys_only = request.aggregate_expressions.empty();
        const auto requested_results=request.result_expressions;
        bool project_key_results=false;
        if (keys_only) {
            if (!request.aggregate_attributes.empty())
                throw e::UnsupportedQueryExecutionPath("native key-only phase requires a nonempty complete grouping tuple");
            c::AttributeSet keys;
            c::LogicalPlan::Attributes key_attributes;
            for (const auto &group : request.grouping_expressions) {
                const auto key=access.cast<const c::AttributeReference>(group);
                if (!key) throw e::UnsupportedQueryExecutionPath("native key-only phase requires actual grouping attributes");
                key_attributes.push_back(key);keys=keys.added(key);
            }
            for (const auto &key : key_attributes)
                if (!hash_value_supported(key,native_prepared_group_key(*connection,key,request.child)))
                    throw e::UnsupportedQueryExecutionPath("native key-only phase requires qualified native grouping attributes");
            bool exact=request.result_expressions.size()==request.grouping_expressions.size();
            if (exact) for (size_t i=0;i<request.grouping_expressions.size();++i) {
                const auto result=access.cast<const c::AttributeReference>(request.result_expressions[i]);
                exact=exact && result && result->fast_equals(*request.grouping_expressions[i]);
            }
            if (!exact) {
                if (!request.required_child_distribution_expressions)
                    throw e::UnsupportedQueryExecutionPath("native local key phase must publish the complete grouping tuple");
                for (const auto &result : requested_results)
                    if (!result || !result->deterministic() || c::AggregateExpression::contains_aggregate(*result) ||
                            !result->references().subset_of(keys))
                        throw e::UnsupportedQueryExecutionPath("native key-only result escapes its grouping domain");
                // Retain every key through global de-duplication. ColumnPruning
                // changes only the public result, which is a normal narrow Project.
                // An empty public list must still preserve the grouped row bag.
                request.result_expressions=request.grouping_expressions;
                project_key_results=true;
            }
        }
        if (!keys_only && !request.aggregate_expressions.front())
            throw e::UnsupportedQueryExecutionPath("null native read aggregate phase");
        const bool mixed = std::any_of(request.aggregate_expressions.begin(),request.aggregate_expressions.end(),[](const auto &call) {
            return call && call->mode() == c::AggregateMode::PartialMerge;
        }) && std::any_of(request.aggregate_expressions.begin(),request.aggregate_expressions.end(),[](const auto &call) {
            return call && call->is_distinct() && call->mode() == c::AggregateMode::Partial;
        });
        const auto mode = keys_only ? c::AggregateMode::Partial : request.aggregate_expressions.front()->mode();
        const bool mixed_two_distinct = native_mixed_multi_count_distinct_phase(*connection,request);
        for (const auto &call:request.aggregate_expressions) {
            const auto function=call?access.cast<const c::NativeAggregateFunction>(call->aggregate_function()):e::PlanningBorrow<const c::NativeAggregateFunction>();
            if (!call || (!mixed && call->mode()!=mode) || !function || (function->order_dependent() && !mixed_two_distinct &&
                     !native_first_ignore_nulls(*connection,*function).has_value()) ||
                    (mode!=c::AggregateMode::Partial && mode!=c::AggregateMode::PartialMerge && mode!=c::AggregateMode::Final))
                throw e::UnsupportedQueryExecutionPath("native read aggregation requires certified order-independent batch phases");
        }
        for (const auto &call : request.aggregate_expressions)
            if (call->is_distinct() && call->filter())
                throw e::UnsupportedQueryExecutionPath("physical DISTINCT requires RewriteDistinctAggregates to lower FILTER first");
        const auto support=qualify_native_hash_aggregate(*connection,request);
        e::SparkPlan::Ptr result=c::NodeFactory<e::aggregate::HashAggregateExec>::make(access,request.required_child_distribution_expressions,
            request.is_streaming,request.num_shuffle_partitions,std::move(request.grouping_expressions),
            std::move(request.aggregate_expressions),std::move(request.aggregate_attributes),request.initial_input_buffer_offset,
            std::move(request.result_expressions),std::move(request.child),support);
        if (project_key_results)
            return c::NodeFactory<e::ProjectExec>::make(access,requested_results,result);
        return result;
    }
    e::PlanningBorrow<const c::Literal> default_literal(const c::Expression::Ptr &key) const override {
        return native_null_safe_join_default_literal(key);
    }
    bool orderable_keys(const c::Expression::Children &keys) const override {
        auto access = e::CurrentAccess::get();
        const auto connection = fields_.get<0>().get().get();
        for (const auto &key : keys) {
            // Native SMJ still routes the same complete scalar Hash tuple.
            // Orderability cannot qualify a key that its transport cannot use.
            if (!hash_key_supported(key)) return false;
            CatalystExpressionCompiler compiler(*connection, c::AttributeSeq(key->references().to_seq()));
            const auto order = compiler.bind_order(c::NodeFactory<c::SortOrder>::make(access,
                key, c::SortDirection::ascending()));
            (void)compiler.compile_order(*order);
        }
        return true;
    }
    e::PlanningBorrow<const c::HintErrorHandler> hint_error_handler() const override {
        auto access = e::CurrentAccess::get(); return access.local(fields_.get<1>());
    }
    void Trace(cppgc::Visitor *visitor) const override { fields_.Trace(visitor); SparkPlannerBackend::Trace(visitor); }
private:
    friend struct c::NodeFactory<NativeReadPlannerBackend>;
    using GCArgs = std::tuple<c::QualifiedNative<NativeReadConnectionAttachment>, cppgc::Member<const c::HintErrorHandler>>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, NativeReadConnectionAttachment connection,
            e::PlanningBorrow<const c::HintErrorHandler> hints) {
        return {c::qualify_native(std::move(connection)), access.member(required(hints, "HintErrorHandler"))};
    }
public:
    NativeReadPlannerBackend(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : SparkPlannerBackend(access), fields_(std::move(args)) {}
private:
    c::PlanningFields<c::QualifiedNative<NativeReadConnectionAttachment>, cppgc::Member<const c::HintErrorHandler>> fields_;
};
class SessionActivation final : public e::QueryExecutionSession::ActiveScope {
public:
    SessionActivation(SessionPtr owner, NativeReadSQLConfAttachment conf, std::optional<NativeReadSessionOptions::Warning> warning)
        : owner_(std::move(owner)), previous_(NativeReadSession::active_session()), thread_(std::this_thread::get_id()) {
        active_binding() = &*owner_;
        try {
            conf_scope_ = std::make_unique<sql::internal::SQLConf::ExistingScope>(conf.get());
            if (warning) warning_scope_.emplace(std::move(conf), *warning);
        } catch (...) {
            const auto failure = std::current_exception();
            warning_scope_.reset(); conf_scope_.reset();
            try { active_binding() = previous_ ? &*previous_ : nullptr; } catch (...) { std::terminate(); }
            std::rethrow_exception(failure);
        }
    }
    ~SessionActivation() override {
        if (thread_ != std::this_thread::get_id()) std::terminate();
        // Graph-warning is owner-stack state and must leave before the actual
        // existingConf binding and previous active Session are restored.
        warning_scope_.reset();
        conf_scope_.reset();
        try { active_binding() = previous_ ? &*previous_ : nullptr; } catch (...) { std::terminate(); }
    }
private:
    const SessionPtr owner_;
    SessionPtr previous_;
    const std::thread::id thread_;
    std::unique_ptr<sql::internal::SQLConf::ExistingScope> conf_scope_;
    std::optional<c::PlanningSQLConfWarningScope> warning_scope_;
};
} // namespace
void NativeReadSession::Trace(cppgc::Visitor *visitor) const {
    fields_.Trace(visitor); QueryExecutionSession::Trace(visitor);
}
NativeReadSessionOptions::Stored NativeReadSessionOptions::store(e::PlanningOwnerAccess &access) const {
    return {e::SparkPlannerSettings::store(access, planner), e::NativeBatchPreparationOptions::store(access, preparations), c::FieldCodec<e::QueryExecutionSession::LogicalRules>::store(access, normalization_rules),
        c::FieldCodec<std::optional<Warning>>::store(access, warning), access.member(adaptive_rules),
        c::FieldCodec<LogicalRules>::store(access, resolution_rules),
        c::FieldCodec<LogicalRules>::store(access, hint_resolution_rules),
        c::FieldCodec<LogicalRules>::store(access, post_hoc_resolution_rules),
        c::FieldCodec<ExtendedChecks>::store(access, extended_check_rules),
        access.member(scalar_subquery_runtime), access.member(in_subquery_runtime),
        access.member(cache_runtime), access.member(cache_serializer), access.member(cache_host), access.member(cache_command_host),
        access.member(write_resolution)};
}
NativeReadSessionOptions NativeReadSessionOptions::read(e::PlanningOwnerAccess &access, const Stored &stored) {
    return {e::SparkPlannerSettings::read(access, std::get<0>(stored)),
        e::NativeBatchPreparationOptions::read(access, std::get<1>(stored)),
        c::FieldRead<std::decay_t<decltype(std::get<2>(stored))>>::read(access, std::get<2>(stored)),
        c::FieldRead<std::decay_t<decltype(std::get<3>(stored))>>::read(access, std::get<3>(stored)),
        access.local(std::get<4>(stored)),
        c::FieldRead<StoredRules>::read(access, std::get<5>(stored)),
        c::FieldRead<StoredRules>::read(access, std::get<6>(stored)),
        c::FieldRead<StoredRules>::read(access, std::get<7>(stored)),
        c::FieldRead<StoredChecks>::read(access, std::get<8>(stored)),
        access.local(std::get<9>(stored)), access.local(std::get<10>(stored)),
        access.local(std::get<11>(stored)), access.local(std::get<12>(stored)),
        access.local(std::get<13>(stored)), access.local(std::get<14>(stored)),
        access.local(std::get<15>(stored))};
}
e::PlanningBorrow<const e::adaptive::AdaptiveRulesHolder> NativeReadSession::adaptive_rules_holder() const {
    auto holder = c::CurrentAccess::get().local(std::get<4>(fields_.get<7>()));
    return holder ? holder : QueryExecutionSession::adaptive_rules_holder();
}
e::adaptive::AQEOptimizerInputs NativeReadSession::adaptive_optimizer_inputs() const {
    auto access = c::CurrentAccess::get();
    auto settings = make_native_read_optimizer_settings(access, fields_.get<0>().get(),
        access.local(fields_.get<1>()), access.local(fields_.get<2>()), fields_.get<3>().get());
    auto native = settings.services->values();
    e::adaptive::AQEOptimizerInputs result;
    result.local_relations = native.local_relations;
    result.cast = native.cast;
    result.alias_projection = native.alias_projection;
    result.limits = {native.constant_evaluator, native.bind_least};
    result.grouping_type_check = settings.grouping_type_check;
    result.log_sink = settings.log_sink;
    // Replanning and its statistics use the same typed sentinel as the Planner.
    result.default_literals = c::DefaultLiteralFactory::make(access, std::tuple<>{},
        +[](e::PlanningOwnerAccess &, const std::tuple<> &, const c::Expression::Ptr &key) -> e::PlanningBorrow<const c::Literal> {
            return native_null_safe_join_default_literal(key);
        });
    return result;
}
NativeReadSession::Ptr NativeReadSession::create(e::PlanningOwnerAccess &access, NativeReadConnectionAttachment connection,
        e::PlanningBorrow<const c::CatalogManager> catalog, e::PlanningBorrow<const c::HintErrorHandler> hints,
        NativeReadSQLConfAttachment conf, e::PlanningBorrow<const sql::ExperimentalMethods> experimental,
        e::PlanningBorrow<const e::SparkPlanRDDBackend> backend, NativeReadAnalysisDiagnostics::Ptr diagnostics,
        NativeReadCachePolicy policy, NativeReadSessionOptions options) {
    return c::NodeFactory<NativeReadSession>::make(access, std::move(connection), catalog, hints, std::move(conf),
        experimental, backend, diagnostics, policy, std::move(options));
}
NativeReadSession::GCArgs NativeReadSession::prepare(e::PlanningOwnerAccess &access, NativeReadConnectionAttachment connection,
        e::PlanningBorrow<const c::CatalogManager> catalog, e::PlanningBorrow<const c::HintErrorHandler> hints,
        NativeReadSQLConfAttachment conf, e::PlanningBorrow<const sql::ExperimentalMethods> experimental,
        e::PlanningBorrow<const e::SparkPlanRDDBackend> backend, NativeReadAnalysisDiagnostics::Ptr diagnostics,
        NativeReadCachePolicy policy, NativeReadSessionOptions options) {
    required(catalog, "CatalogManager"); required(hints, "HintErrorHandler");
    required(experimental, "ExperimentalMethods"); required(backend, "NativeRDD backend"); required(diagnostics, "analysis diagnostics");
    require_policy(policy); require_options(options);
    if (!options.scalar_subquery_runtime)
        options.scalar_subquery_runtime = c::NodeFactory<NativeScalarSubqueryRuntime>::make(access);
    if (!options.in_subquery_runtime)
        options.in_subquery_runtime = c::NodeFactory<NativeInSubqueryRuntime>::make(access, connection);
    auto analyzer = c::NodeFactory<ReadAnalyzer>::make(access, catalog,
        analyzer_settings(connection, catalog, hints, conf), options);
    auto optimizer = c::NodeFactory<e::SparkOptimizer>::make(access, catalog, catalog->v1_session_catalog(), experimental,
        make_native_read_optimizer_settings(access, connection, catalog, hints, conf));
    auto planner_backend = c::NodeFactory<NativeReadPlannerBackend>::make(access, connection, hints);
    auto planner = c::NodeFactory<e::SparkPlanner>::make(access, options.planner, planner_backend, experimental);
    auto stored_options = options.store(access);
    return {c::qualify_native(std::move(connection)), access.member(catalog), access.member(hints), c::qualify_native(std::move(conf)),
        access.member(experimental), access.member(diagnostics), policy, std::move(stored_options), access.member(analyzer),
        access.member(optimizer), access.member(planner), access.member(backend)};
}
NativeReadSession::Ptr NativeReadSession::active_session() {
    if (!util::ThreadContext::is_bound() || !active_binding()) return {};
    return active_binding()->local_self<NativeReadSession>();
}
std::unique_ptr<e::QueryExecutionSession::ActiveScope> NativeReadSession::activate() const {
    if (!util::ThreadContext::is_bound())
        throw e::UnsupportedQueryExecutionPath("native read entry must bootstrap its actual ThreadContext");
    auto access = e::CurrentAccess::get();
    return std::make_unique<SessionActivation>(local_self<NativeReadSession>(), fields_.get<3>().get(),
        c::FieldRead<std::decay_t<decltype(std::get<3>(fields_.get<7>()))>>::read(access, std::get<3>(fields_.get<7>())));
}
e::QueryExecution::Ptr NativeReadSession::execute_plan(LogicalPtr logical, c::QueryPlanningTracker::Ptr tracker) const {
    auto access = e::CurrentAccess::get();
    return c::NodeFactory<e::QueryExecution>::make(access, access.cast<const e::QueryExecutionSession>(local_self<NativeReadSession>()),
        lower_native_count_grouping_sets(logical), tracker);
}
e::QueryExecution::Ptr NativeReadSession::execute_plan(LogicalPtr logical, e::CommandExecutionMode mode) const {
    auto access = e::CurrentAccess::get();
    return c::NodeFactory<e::QueryExecution>::make(access,
        access.cast<const e::QueryExecutionSession>(local_self<NativeReadSession>()),
        lower_native_count_grouping_sets(logical), c::QueryPlanningTracker::Ptr{}, mode);
}
e::PlanningBorrow<const c::Analyzer> NativeReadSession::analyzer() const {
    auto access = e::CurrentAccess::get(); return access.local(fields_.get<8>());
}
e::PlanningBorrow<const c::Optimizer> NativeReadSession::optimizer() const {
    auto access = e::CurrentAccess::get(); return access.local(fields_.get<9>());
}
e::PlanningBorrow<const e::SparkPlanner> NativeReadSession::planner() const {
    auto access = e::CurrentAccess::get(); return access.local(fields_.get<10>());
}
std::shared_ptr<const sql::internal::SQLConf> NativeReadSession::sql_conf() const { return fields_.get<3>().get().get(); }
e::PlanningBorrow<const e::datasources::v2::DistributionAndOrderingResolution> NativeReadSession::write_distribution_resolution() const {
    return options().write_resolution;
}
e::PlanningBorrow<const e::MetadataOnlyQueryHost> NativeReadSession::metadata_only_query_host() const {
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<NativeMetadataOnlyQueryHost>::make(access, fields_.get<0>().get());
}
e::PlanningBorrow<const e::ScalarSubqueryRuntime> NativeReadSession::scalar_subquery_runtime() const {
    auto access = e::CurrentAccess::get(); return access.local(std::get<9>(fields_.get<7>()));
}
e::PlanningBorrow<const e::InSubqueryRuntime> NativeReadSession::in_subquery_runtime() const {
    auto access = e::CurrentAccess::get(); return access.local(std::get<10>(fields_.get<7>()));
}
NativeReadSessionOptions NativeReadSession::options() const {
    auto access = e::CurrentAccess::get(); return NativeReadSessionOptions::read(access, fields_.get<7>());
}
std::optional<e::NativeBatchPreparationOptions> NativeReadSession::native_batch_preparation_options() const {
    auto access = e::CurrentAccess::get(); return e::NativeBatchPreparationOptions::read(access, std::get<1>(fields_.get<7>()));
}
e::PlanningBorrow<const e::SparkPlanRDDBackend> NativeReadSession::native_rdd_backend() const {
    auto access = e::CurrentAccess::get(); return access.local(fields_.get<11>());
}
NativeReadSession::LogicalRules NativeReadSession::plan_normalization_rules() const {
    auto access = e::CurrentAccess::get();
    return c::FieldRead<std::decay_t<decltype(std::get<2>(fields_.get<7>()))>>::read(access, std::get<2>(fields_.get<7>()));
}
void NativeReadSession::check_for_batch(LogicalPtr plan) const {
    if (!plan) throw std::invalid_argument("null native read batch input");
    plan->foreach_up([](const LogicalPtr &node) {
        if (node->is_streaming()) throw e::UnsupportedQueryExecutionPath("streaming sources require streaming execution");
    });
    validate_native_optimizer_read_plan(*connection(), plan, c::OptimizerReadPhase::Before);
}
c::StatisticsOptions NativeReadSession::cache_statistics_options() const {
    auto access = e::CurrentAccess::get();
    const auto settings = make_native_read_optimizer_settings(access, fields_.get<0>().get(),
        access.local(fields_.get<1>()), access.local(fields_.get<2>()), fields_.get<3>().get());
    return settings.services->values().statistics;
}
e::PlanningBorrow<const e::columnar::CacheRuntime> NativeReadSession::cache_runtime() const {
    return e::CurrentAccess::get().local(std::get<11>(fields_.get<7>()));
}
e::PlanningBorrow<const e::columnar::CachedBatchSerializer> NativeReadSession::cached_batch_serializer() const {
    const auto supplied = e::CurrentAccess::get().local(std::get<12>(fields_.get<7>()));
    return supplied ? supplied : QueryExecutionSession::cached_batch_serializer();
}
e::PlanningBorrow<const e::CacheManagerHost> NativeReadSession::cache_manager_host() const {
    if (fields_.get<6>() == NativeReadCachePolicy::DisabledRegistration) return {};
    return e::CurrentAccess::get().local(std::get<13>(fields_.get<7>()));
}
e::PlanningBorrow<const e::datasources::v2::CacheTableCommandHost> NativeReadSession::cache_table_command_host() const {
    if (fields_.get<6>() == NativeReadCachePolicy::DisabledRegistration) return {};
    return e::CurrentAccess::get().local(std::get<14>(fields_.get<7>()));
}
NativeReadSession::LogicalPtr NativeReadSession::use_cached_data(LogicalPtr normalized) const {
    (void)require_policy(fields_.get<6>());
    check_for_batch(normalized);
    return QueryExecutionSession::use_cached_data(normalized);
}
void NativeReadSession::analysis_error(e::QueryExecution::Ptr query, c::PlanningFailure::Ptr error) const {
    if (!query || !error) throw std::invalid_argument("native read diagnostics requires actual query and failure");
    auto active = activate();
    auto access = e::CurrentAccess::get();
    access.local(fields_.get<5>())->analysis_error(query, error);
}
} // namespace lemo
