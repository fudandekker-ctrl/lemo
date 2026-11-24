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
#include "cspark/cli/native_read_session.hpp"
#include "cspark/native_planning/catalyst_analyzer_settings.hpp"
#include "cspark/native_planning/catalyst_optimizer_settings.hpp"
#include "cspark/native_planning/catalyst_optimizer_read.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/distribution.hpp"
#include "cspark/duckdb/semantic.hpp"
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include "cspark/execution/spark_optimizer.hpp"
#include "cspark/catalyst/catalog/catalog_manager.hpp"
#include "cspark/spark_task/native_rdd.hpp"
#include "cspark/spark_task/aggregate.hpp"
#include "cspark/execution/aggregate/hash_aggregate_exec.hpp"
#include "cspark/rdd/dynamic_variable.hpp"
#include <thread>
namespace cspark {
namespace {
namespace c = catalyst;
namespace e = execution;
using SessionPtr = std::shared_ptr<const NativeReadSession>;
util::DynamicVariable<SessionPtr> &active_binding() {
    static util::DynamicVariable<SessionPtr> binding{nullptr};
    return binding;
}
template<class T> std::shared_ptr<T> required(std::shared_ptr<T> owner, const char *name) {
    if (!owner) throw std::invalid_argument(std::string("NativeReadSession requires ") + name);
    return owner;
}
NativeReadCachePolicy require_policy(NativeReadCachePolicy policy) {
    if (policy != NativeReadCachePolicy::DisabledRegistration)
        throw e::UnsupportedQueryExecutionPath("native read cache registration/reuse policy is unsupported");
    return policy;
}
NativeReadSessionOptions require_options(NativeReadSessionOptions options) {
    for (const auto &rule : options.normalization_rules)
        if (!rule) throw std::invalid_argument("NativeReadSession normalization rule is null");
    return options;
}
class ReadAnalyzer final : public c::Analyzer {
public:
    using c::Analyzer::Analyzer;
protected:
    bool is_view(const std::vector<std::string> &) const override {
        throw c::UnsupportedAnalysisPath("native bound read does not provide View catalog lookup");
    }
};
c::AnalyzerSettings analyzer_settings(const std::shared_ptr<duckdb::Connection> &connection,
        const std::shared_ptr<c::CatalogManager> &catalog, const std::shared_ptr<c::HintErrorHandler> &hints,
        const std::shared_ptr<sql::internal::SQLConf> &conf) {
    const auto sensitive = conf->case_sensitive_analysis();
    c::AttributeSeq::Resolver names = [sensitive](const std::string &left, const std::string &right) {
        return sensitive ? left == right : duckdb::Identifier(left) == duckdb::Identifier(right);
    };
    return make_native_read_analyzer_settings(connection, catalog, hints, conf, std::move(names));
}
e::SparkPlannerBackend planner_backend(const std::shared_ptr<duckdb::Connection> &connection,
        const std::shared_ptr<c::HintErrorHandler> &hints) {
    e::SparkPlannerBackend backend;
    backend.hint_error_handler = hints;
    backend.hash_key_support = [connection](const c::Expression::Ptr &expression) {
        const auto attribute = std::dynamic_pointer_cast<const c::AttributeReference>(expression);
        if (!attribute || !attribute->resolved() || !attribute->deterministic()) return false;
        const auto type = attribute->data_type();
        const auto annotations = attribute->type_annotations();
        // The existing native type eligibility intersected with the currently
        // installed scalar Shuffle domain; no new type policy is introduced.
        if (!native_join_hash_type(type, true) || type.HasAlias() ||
            type.id() == duckdb::LogicalTypeId::UUID || type.id() == duckdb::LogicalTypeId::TIMESTAMP_TZ ||
            (annotations && (!annotations->fields().empty() || !annotations->children().empty() || annotations->contains_null())))
            return false;
        CatalystExpressionCompiler compiler(*connection, c::AttributeSeq({}));
        const auto equality = compiler.bind_equality(std::make_shared<c::EqualTo>(attribute, attribute));
        const auto &facts = equality->native_binding();
        if (!facts || !facts->consistent || facts->volatile_expression || facts->can_throw)
            throw std::invalid_argument("native Join hash equality binding is inconsistent or observable");
        // A session default collation may transform even a plain VARCHAR.
        // Binary scalar routing cannot advertise that transformed key as raw.
        auto grouped = prepare_native_grouping_key(*connection,
            duckdb::make_uniq<duckdb::BoundReferenceExpression>(type, 0));
        const auto *reference = dynamic_cast<const duckdb::BoundReferenceExpression *>(grouped.key.get());
        if (grouped.requires_representative) return false;
        if (!facts->non_null_inputs_produce_non_null || !reference || reference->Index() != 0 ||
            !reference->GetReturnType().EqualsIncludingCollation(type))
            throw std::invalid_argument("native Join hash preparation changed its scalar slot/type");
        return true;
    };
    backend.normalize_key = [support=backend.hash_key_support](const c::Expression::Ptr &key) {
        // Source normalization is identity only for this actually qualified
        // native scalar slot. Prepared/representative families are not faked.
        if (!support(key)) throw e::UnsupportedQueryExecutionPath("native aggregate grouping requires a qualified direct scalar key");
        return key;
    };
    backend.aggregate_factory = [connection](e::aggregate::AggregateExecRequest request)->e::SparkPlan::Ptr {
        if (request.is_streaming || request.aggregate_expressions.empty() || !request.aggregate_expressions.front())
            throw e::UnsupportedQueryExecutionPath("native read aggregation requires nonempty ordinary batch phases");
        const auto mode=request.aggregate_expressions.front()->mode();
        for (const auto &call:request.aggregate_expressions) {
            const auto function=call?std::dynamic_pointer_cast<const c::NativeAggregateFunction>(call->aggregate_function()):nullptr;
            if (!call || call->mode()!=mode || call->is_distinct() || !function || function->order_dependent() ||
                    (mode!=c::AggregateMode::Partial && mode!=c::AggregateMode::Final))
                throw e::UnsupportedQueryExecutionPath("native read aggregation requires uniform order-independent Partial/Final phases");
        }
        const auto support=qualify_native_hash_aggregate(*connection,request);
        return std::make_shared<e::aggregate::HashAggregateExec>(request.required_child_distribution_expressions,
            request.is_streaming,request.num_shuffle_partitions,std::move(request.grouping_expressions),
            std::move(request.aggregate_expressions),std::move(request.aggregate_attributes),request.initial_input_buffer_offset,
            std::move(request.result_expressions),std::move(request.child),support);
    };
    // NULL-safe key defaults and SortMerge orderability are not installed.
    // Their actual source consumers reject if such a branch is attempted.
    return backend;
}
class SessionActivation final : public e::QueryExecutionSession::ActiveScope {
public:
    SessionActivation(SessionPtr owner, std::shared_ptr<sql::internal::SQLConf> conf)
        : owner_(std::move(owner)), previous_(active_binding().value()), thread_(std::this_thread::get_id()) {
        active_binding().set_value(owner_);
        try {
            conf_scope_ = std::make_unique<sql::internal::SQLConf::ExistingScope>(std::move(conf));
        } catch (...) {
            const auto failure = std::current_exception();
            try { active_binding().set_value(previous_); } catch (...) { std::terminate(); }
            std::rethrow_exception(failure);
        }
    }
    ~SessionActivation() override {
        if (thread_ != std::this_thread::get_id()) std::terminate();
        // Restore the real existingConf frame before restoring active Session.
        conf_scope_.reset();
        try { active_binding().set_value(std::move(previous_)); } catch (...) { std::terminate(); }
    }
private:
    const SessionPtr owner_;
    SessionPtr previous_;
    const std::thread::id thread_;
    std::unique_ptr<sql::internal::SQLConf::ExistingScope> conf_scope_;
};
} // namespace
NativeReadSession::Ptr NativeReadSession::create(std::shared_ptr<duckdb::Connection> connection,
        std::shared_ptr<c::CatalogManager> catalog, std::shared_ptr<c::HintErrorHandler> hints,
        std::shared_ptr<sql::internal::SQLConf> conf, std::shared_ptr<sql::ExperimentalMethods> experimental,
        std::shared_ptr<const NativeRDDPlanningServices> tasks, std::shared_ptr<const NativeReadAnalysisDiagnostics> diagnostics,
        NativeReadCachePolicy cache_policy, NativeReadSessionOptions options) {
    return Ptr(new NativeReadSession(std::move(connection), std::move(catalog), std::move(hints), std::move(conf),
        std::move(experimental), std::move(tasks), std::move(diagnostics), cache_policy, std::move(options)));
}
NativeReadSession::NativeReadSession(std::shared_ptr<duckdb::Connection> connection,
        std::shared_ptr<c::CatalogManager> catalog, std::shared_ptr<c::HintErrorHandler> hints,
        std::shared_ptr<sql::internal::SQLConf> conf, std::shared_ptr<sql::ExperimentalMethods> experimental,
        std::shared_ptr<const NativeRDDPlanningServices> tasks, std::shared_ptr<const NativeReadAnalysisDiagnostics> diagnostics,
        NativeReadCachePolicy cache_policy, NativeReadSessionOptions options)
    : connection_(required(std::move(connection), "native connection")), catalog_(required(std::move(catalog), "CatalogManager")),
      hints_(required(std::move(hints), "HintErrorHandler")), query_conf_(required(std::move(conf), "SQLConf")),
      experimental_(required(std::move(experimental), "ExperimentalMethods")), planning_services_(required(std::move(tasks), "NativeRDDPlanningServices")),
      diagnostics_(required(std::move(diagnostics), "analysis diagnostics owner")), cache_policy_(require_policy(cache_policy)),
      options_(require_options(std::move(options))),
      analyzer_(std::make_shared<ReadAnalyzer>(catalog_, analyzer_settings(connection_, catalog_, hints_, query_conf_))),
      optimizer_(std::make_shared<e::SparkOptimizer>(catalog_, catalog_->v1_session_catalog, experimental_,
          make_native_read_optimizer_settings(connection_, catalog_, hints_, query_conf_))),
      planner_(std::make_shared<e::SparkPlanner>(options_.planner, planner_backend(connection_, hints_), experimental_)),
      rdd_backend_(std::make_shared<NativeSparkPlanRDDBackend>(planning_services_)) {}
std::shared_ptr<const NativeReadSession> NativeReadSession::active_session() {
    if (!util::ThreadContext::is_bound()) return {};
    return active_binding().value();
}
std::unique_ptr<e::QueryExecutionSession::ActiveScope> NativeReadSession::activate() const {
    if (!util::ThreadContext::is_bound())
        throw e::UnsupportedQueryExecutionPath("native read entry must bootstrap its actual ThreadContext");
    return std::make_unique<SessionActivation>(shared_from_this(), query_conf_);
}
std::shared_ptr<e::QueryExecution> NativeReadSession::execute_plan(LogicalPtr logical,
        std::shared_ptr<c::QueryPlanningTracker> tracker) const {
    return std::make_shared<e::QueryExecution>(shared_from_this(), std::move(logical), std::move(tracker));
}
void NativeReadSession::check_for_batch(const LogicalPtr &plan) const {
    if (!plan) throw std::invalid_argument("null native read batch input");
    plan->foreach_up([](const LogicalPtr &node) {
        if (node->is_streaming())
            throw e::UnsupportedQueryExecutionPath("streaming sources require streaming execution");
    });
    // Fixed UnsupportedOperationChecker also rejects DeduplicateWithinWatermark.
    // That class is not represented here; the exact permanent-node read proof
    // below rejects every node outside this domain, including future watermark
    // deduplication. No name-based simulation of an unported node is installed.
    validate_native_optimizer_read_plan(*connection_, plan, c::OptimizerReadPhase::Before);
}
NativeReadSession::LogicalPtr NativeReadSession::use_cached_data(const LogicalPtr &normalized) const {
    (void)require_policy(cache_policy_);
    check_for_batch(normalized);
    // CacheManager.scala: cachedData.find is None for every fragment when no
    // entries can be registered. With subqueries/cache commands also excluded
    // by the exact read proof, its transformDown + PLAN_EXPRESSION recursion
    // returns this same object. This bounded adapter has no cache-hit API.
    return normalized;
}
void NativeReadSession::analysis_error(const e::QueryExecution &query, std::exception_ptr error) const {
    if (!error) throw std::invalid_argument("native read analysis diagnostics requires the actual exception");
    // SQLExecution.withNewExecutionIdOnError enters the query's withActive scope
    // after the failed analysis phase has already restored its caller context.
    auto active = activate();
    diagnostics_->analysis_error(query, std::move(error));
}
} // namespace cspark
