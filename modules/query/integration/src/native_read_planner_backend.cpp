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
#include "native_read_planner_backend.hpp"
#include "lemo/execution/spark_planner_backend.hpp"
#include "lemo/execution/native_preparations.hpp"
#include "lemo/execution/query_execution_errors.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/native_planning/distribution.hpp"
#include "lemo/duckdb/semantic.hpp"
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include "lemo/spark_task/aggregate.hpp"
#include "lemo/execution/aggregate/hash_aggregate_exec.hpp"
#include <algorithm>
#include "lemo/native_planning/catalyst_set_operations.hpp"

namespace lemo {
namespace {
namespace c = catalyst;
namespace e = execution;
template<class T> execution::PlanningBorrow<const T> required(execution::PlanningBorrow<const T> owner, const char *name) {
    if (!owner) throw std::invalid_argument(std::string("NativeReadSession requires ") + name);
    return owner;
}
class NativeReadPlannerBackend final : public e::SparkPlannerBackend {
public:
    bool broadcast_hash_key_supported(const c::Expression::Ptr &expression) const override {
        auto access = e::CurrentAccess::get();
        if (!expression || !expression->resolved() || !expression->deterministic()) return false;
        if (has_extended_hash_type(expression->data_type()) &&
                access.cast<const c::Coalesce>(expression)) return hash_key_supported(expression);
        // Qualify the computation without moving it out of DuckDB's Join.
        // Hash/equality eligibility concerns its scalar VALUE, not whether
        // evaluating the original checked expression can raise an error.
        const auto connection = fields_.get<0>().get().get();
        (void)CatalystExpressionCompiler(*connection, c::AttributeSeq(expression->references().to_seq())).compile(expression);
        auto slot = c::NodeFactory<c::AttributeReference>::make(access, "__native_join_key_type",
            expression->data_type(), expression->nullable());
        slot = access.cast<const c::AttributeReference>(slot->with_type_annotations(expression->type_annotations()));
        return hash_value_supported(slot);
    }
    bool supports_outer_build_tracking() const override { return false; }
    bool supports_hash_existence_join() const override { return false; }
    bool hash_key_supported(const c::Expression::Ptr &expression) const override {
        auto access = e::CurrentAccess::get();
        auto connection = fields_.get<0>().get().get();
        if (!expression || !expression->resolved() || !expression->deterministic()) return false;
        const auto attribute = access.cast<const c::AttributeReference>(expression);
        bool null_safe_value_key = false;
        if (!attribute) {
            // The mandatory key-slot adapter materializes the original NULL-safe
            // components and qualified non-throwing computed keys before
            // requirements. Retain the same eligibility at strategy selection.
            const auto coalesce = access.cast<const c::Coalesce>(expression);
            const auto is_null = access.cast<const c::IsNull>(expression);
            const auto args = expression->children();
            null_safe_value_key = coalesce && args.size() == 2 &&
                access.cast<const c::AttributeReference>(args[0]) && access.cast<const c::Literal>(args[1]) &&
                !args[1]->nullable();
            const bool null_key = is_null && access.cast<const c::AttributeReference>(is_null->child());
            if (!null_safe_value_key && !null_key && !e::native_join_key_can_be_materialized(expression)) return false;
            (void)CatalystExpressionCompiler(*connection, c::AttributeSeq(expression->references().to_seq())).compile(expression);
        }
        return hash_value_supported(expression, false,
            (attribute || null_safe_value_key) && has_extended_hash_type(expression->data_type()));
    }
    bool hash_value_supported(const c::Expression::Ptr &expression, bool prepared_key = false, bool allow_extended_type = false) const {
        auto access = e::CurrentAccess::get();
        const auto connection = fields_.get<0>().get().get();
        if (!expression || !expression->resolved() || !expression->deterministic()) return false;
        const auto type = expression->data_type();
        const auto annotations = expression->type_annotations();
        // The existing native type eligibility intersected with the currently
        // installed scalar Shuffle domain; no new type policy is introduced.
        if (!native_join_hash_type(type, true) || type.HasAlias() ||
            (has_extended_hash_type(type) && !allow_extended_type) ||
            (annotations && (!annotations->fields().empty() || !annotations->children().empty() || annotations->contains_null())))
            return false;
        // The authenticated grouping callable supplies the comparison key.
        // A raw SQL equality probe would apply the default collation again
        // and reject these already prepared bytes as a transformed operand.
        if (prepared_key) return true;
        CatalystExpressionCompiler compiler(*connection, c::AttributeSeq({}));
        const auto equality = compiler.bind_equality(c::NodeFactory<c::EqualTo>::make(access, expression, expression));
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
    }
    c::LogicalPlan::Ptr prepare_aggregate(const c::LogicalPlan::Ptr &plan) const override {
        const auto aggregate=e::CurrentAccess::get().cast<const c::Aggregate>(plan);
        if (!aggregate) return plan;
        return prepare_native_aggregate_grouping(*fields_.get<0>().get().get(),aggregate);
    }
    c::Expression::Ptr normalize_key(const c::Expression::Ptr &key) const override {
        const auto connection=fields_.get<0>().get().get();
        const bool extended_key = key && key->resolved() && has_extended_hash_type(key->data_type());
        if (!hash_value_supported(key,native_prepared_group_key(*connection,key,{}),extended_key))
            throw e::UnsupportedQueryExecutionPath("native aggregate grouping requires a qualified direct scalar key");
        return key;
    }
    c::Expression::Ptr normalize_grouping_key(const c::Expression::Ptr &key) const override {
        if (key && key->resolved() &&
            (key->data_type().id() == duckdb::LogicalTypeId::UUID ||
             key->data_type().id() == duckdb::LogicalTypeId::TIMESTAMP_TZ) &&
            e::CurrentAccess::get().cast<const c::AttributeReference>(key) &&
            hash_value_supported(key, false, true))
            return key;
        return normalize_key(key);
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
            if (!hash_value_supported(group,native_prepared_group_key(*connection,group,request.child),
                    has_extended_hash_type(group->data_type())))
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
                if (!hash_value_supported(key,native_prepared_group_key(*connection,key,request.child),
                        has_extended_hash_type(key->data_type())))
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
                     !native_first_ignore_nulls(*connection,*function).has_value() &&
                     !native_source_combinable_aggregate(*connection,*function)) ||
                    (mode!=c::AggregateMode::Partial && mode!=c::AggregateMode::PartialMerge && mode!=c::AggregateMode::Final && mode!=c::AggregateMode::Complete))
                throw e::UnsupportedQueryExecutionPath("native read aggregation requires batch phases with certified native state merges");
        }
        for (const auto &call : request.aggregate_expressions)
            if (call->is_distinct() && call->filter())
                throw e::UnsupportedQueryExecutionPath("physical DISTINCT requires RewriteDistinctAggregates to lower FILTER first");
        if (mode == c::AggregateMode::Complete) {
            request.required_child_distribution_expressions.emplace();
            for (const auto &group : request.grouping_expressions)
                request.required_child_distribution_expressions->push_back(group->to_attribute());
        }
        const auto support=qualify_native_hash_aggregate(*connection,request);
        e::SparkPlan::Ptr result=c::NodeFactory<e::aggregate::HashAggregateExec>::make(access,request.required_child_distribution_expressions,
            request.is_streaming,request.num_shuffle_partitions,std::move(request.grouping_expressions),
            std::move(request.aggregate_expressions),std::move(request.aggregate_attributes),request.initial_input_buffer_offset,
            std::move(request.result_expressions),std::move(request.child),support,c::AliasProjectionOptions{},fields_.get<2>());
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
    static bool has_extended_hash_type(const duckdb::LogicalType &type) {
        return type.id() == duckdb::LogicalTypeId::UUID || type.id() == duckdb::LogicalTypeId::TIMESTAMP_TZ;
    }
    friend struct c::NodeFactory<NativeReadPlannerBackend>;
    using GCArgs = std::tuple<c::QualifiedNative<NativeReadConnectionAttachment>, cppgc::Member<const c::HintErrorHandler>, bool>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, NativeReadConnectionAttachment connection,
            e::PlanningBorrow<const c::HintErrorHandler> hints, bool require_all) {
        return {c::qualify_native(std::move(connection)), access.member(required(hints, "HintErrorHandler")), require_all};
    }
public:
    NativeReadPlannerBackend(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : SparkPlannerBackend(access), fields_(std::move(args)) {}
private:
    c::PlanningFields<c::QualifiedNative<NativeReadConnectionAttachment>, cppgc::Member<const c::HintErrorHandler>, bool> fields_;
};
} // namespace

execution::PlanningBorrow<const execution::SparkPlannerBackend> make_native_read_planner_backend(
        execution::PlanningOwnerAccess &access, NativeReadConnectionAttachment connection,
        execution::PlanningBorrow<const catalyst::HintErrorHandler> hints, bool require_all) {
    return catalyst::NodeFactory<NativeReadPlannerBackend>::make(access, std::move(connection), hints, require_all);
}
} // namespace lemo
