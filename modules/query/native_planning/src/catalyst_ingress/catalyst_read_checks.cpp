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
#include "catalyst_read_checks.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include "../shared/binding_selection.hpp"
#include "../catalyst_binding/native_read_validation_trace.hpp"
#include "catalyst_lateral_read.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/catalyst/plans/logical/command.hpp"
#include "lemo/catalyst/plans/logical/row_level_predicate_commands.hpp"
#include "lemo/catalyst/plans/logical/v2_write_commands.hpp"
#include "lemo/catalyst/plans/logical/object.hpp"
#include "lemo/catalyst/plans/logical/hive_table_relation.hpp"
#include "lemo/catalyst/plans/logical/range.hpp"
#include "lemo/catalyst/plans/logical/data_source_scan_relation.hpp"
#include "lemo/native_planning/catalyst_ranking_window.hpp"
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/common/compilation_diagnostic.hpp"
#include "lemo/native_planning/catalyst_normalize_floating.hpp"
#include "lemo/native_planning/catalyst_map.hpp"
#include "lemo/catalyst/expressions/element_at.hpp"
#include "lemo/catalyst/expressions/constraint_expressions.hpp"
#include "lemo/catalyst/expressions/update_fields.hpp"
#include "catalyst_string_read.hpp"
#include "catalyst_math_read.hpp"
#include "catalyst_lambda_read.hpp"
#include "lemo/catalyst/expressions/datetime_expressions.hpp"
#include "lemo/catalyst/expressions/bitwise_expressions.hpp"
#include "lemo/catalyst/expressions/math_expressions.hpp"
#include <cmath>
#include <duckdb/main/connection.hpp>
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "lemo/native_planning/catalyst_callable.hpp"
#include "lemo/catalyst/plans/logical/subquery.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/native_planning/catalyst_query.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/in_subquery.hpp"
#include "lemo/catalyst/expressions/sub_expr_utils.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/detail/aggregate_restoration.hpp"
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include "lemo/native_planning/catalyst_optimizer_primitives.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/arithmetic.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/complex_type_creator.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/in.hpp"
#include "lemo/catalyst/expressions/in_set.hpp"
#include "lemo/catalyst/expressions/string_expressions.hpp"
#include "lemo/catalyst/expressions/collection_operations.hpp"
#include "lemo/catalyst/expressions/regexp_expressions.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <typeinfo>

namespace lemo::native_read_detail {
namespace {
namespace c = catalyst;
using LP = c::LogicalPlan::Ptr;
using Expr = c::Expression::Ptr;
using Attributes = c::LogicalPlan::Attributes;
template<class T, class Node> bool exact(const Node &node) { return typeid(node) == typeid(T); }
void require(bool value, const char *message, const char *file=__builtin_FILE(), int line=__builtin_LINE()) {
    if (value) return;
    lemo::diagnose_compilation("contract.refused",file,line,[&] { return std::string(message); },[&] { throw std::invalid_argument(message); });
}

// Report only qualified providers reached by the existing read validation.
// No expression SQL, aliases, literal values or callback addresses escape.
const char *kernel_name(NativeScalarKernel kernel) {
    using K = NativeScalarKernel;
    switch (kernel) {
    case K::Template: return "Template";
    case K::RuntimePrecision: return "RuntimePrecision";
    case K::FrozenPrecision: return "FrozenPrecision";
    case K::IntegralError: return "IntegralError";
    case K::IntegralNull: return "IntegralNull";
    case K::DecimalError: return "DecimalError";
    case K::DecimalNull: return "DecimalNull";
    case K::FloatingError: return "FloatingError";
    case K::FloatingNull: return "FloatingNull";
    case K::FloatingIEEE: return "FloatingIEEE";
    case K::GuardedFloatingError: return "GuardedFloatingError";
    case K::GuardedFloatingNull: return "GuardedFloatingNull";
    case K::LambdaIndexSubtractOne: return "LambdaIndexSubtractOne";
    case K::LambdaIndexDirect: return "LambdaIndexDirect";
    case K::Catalog: return "Catalog";
    case K::Expression: return "Expression";
    case K::Aggregate: return "Aggregate";
    }
    return "unknown";
}
constexpr size_t summary_limit = 4096;
constexpr std::string_view truncated = "udf_bindings_truncated\n";
bool collecting(const std::string *summary) {
    return summary && (summary->size() < truncated.size() ||
        summary->compare(summary->size() - truncated.size(), truncated.size(), truncated) != 0);
}
void append_binding_line(const c::Expression &expression, std::string &summary, std::string line) {
    const auto &children = expression.children();
    for (size_t i = 0; i < children.size() && i < 8; ++i) {
        if (i) line += ',';
        line += duckdb::LogicalTypeIdToString(children[i]->data_type().id());
    }
    if (children.size() > 8) line += ",...";
    line += '\n';
    if (summary.find(line) == std::string::npos) {
        if (summary.size() + line.size() + truncated.size() <= summary_limit) summary += line;
        else summary += truncated;
    }
}
void append_selection(const c::Expression &expression, std::string &summary, const NativeScalarSelection &selected) {
    append_binding_line(expression, summary, "udf logical=" + selected.logical_name + " physical=" + selected.native_name +
        " kernel=" + kernel_name(selected.kernel) + " inputs=");
}
template<class Node>
bool append_binding(const c::Expression &expression, std::string &summary) {
    const auto *node = dynamic_cast<const Node *>(&expression);
    if (!node) return false;
    const auto function = node->function();
    if (!function) return true;
    if (const auto selected = native_scalar_selection(*function)) append_selection(expression, summary, *selected);
    return true;
}
template<class... Nodes>
void describe_binding(const c::Expression &expression, std::string &summary) {
    (void)(append_binding<Nodes>(expression, summary) || ...);
}

Expr partition_input(const Expr &key) {
    auto access=c::CurrentAccess::get();
    const auto known=access.cast<const c::KnownFloatingPointNormalized>(key);
    const auto normalized=known?access.cast<const c::NormalizeNaNAndZero>(known->child()):nullptr;
    if(normalized && normalized->binding_matches_input() &&
        access.cast<const c::AttributeReference>(normalized->child())) return normalized->child();
    return key;
}
} // namespace

void ReadChecks::unsupported(const std::string &feature, const char *file, int line) const {
    lemo::diagnose_compilation("capability.refused", file, line, [&] { return feature; }, [&] {
        if (stage_ == Stage::Analysis) throw c::UnsupportedAnalysisPath(feature);
        throw c::UnsupportedOptimizerPath(feature);
    });
}

execution::PlanningBorrow<const NativeQueryTable> ReadChecks::check_source(
        const execution::PlanningBorrow<const c::DataSourceRelation> &relation) const {
    const auto source = stage_ == Stage::Analysis
        ? c::CurrentAccess::get().cast<const NativeQueryTable>(relation->table())
        : native_scan_source(relation->table());
    if (!source) unsupported(stage_ == Stage::Analysis
        ? "native read analysis requires an owned PG fixed-source table"
        : "native read optimizer requires an owned PG fixed-source table");
    const auto schema = source->schema(); const auto output = relation->output();
    require(schema.fields.size() == output.size(), "native source declaration width differs from fixed Schema");
    for (size_t i = 0; i < output.size(); ++i) {
        require(output[i] && exact<c::AttributeReference>(*output[i]), "native source output is not an AttributeReference");
        const auto &field = schema.fields[i];
        require(output[i]->data_type().EqualsIncludingCollation(field.data_type) &&
            c::same_type_annotations(output[i]->type_annotations(), field.type_annotations) &&
            output[i]->metadata() == field.metadata && (!field.nullable || output[i]->nullable()),
            "native source declaration differs from fixed Schema type/metadata");
    }
    return source;
}

bool ReadChecks::check_local_leaf(const LP &node) const {
    if (exact<c::OneRowRelation>(*node)) {
        require(node->children().empty() && node->output().empty(), "OneRowRelation must have its original empty layout");
        return true;
    }
    auto access = c::CurrentAccess::get();
    if (exact<c::Range>(*node)) {
        const auto range = access.cast<const c::Range>(node);
        require(!range->is_streaming(), "native read Range requires a batch leaf");
        const auto output = range->output();
        require(range->children().empty() && output.size() == 1 && output[0] &&
            exact<c::AttributeReference>(*output[0]) && output[0]->resolved() &&
            output[0]->data_type() == duckdb::LogicalType::BIGINT,
            "native read Range requires one resolved BIGINT AttributeReference");
        const auto annotations = output[0]->type_annotations();
        require(!annotations || (annotations->data_type() == duckdb::LogicalType::BIGINT &&
            annotations->fields().empty() && annotations->children().empty() && !annotations->contains_null()),
            "native read Range output annotations are not qualified");
        return true;
    }
    if (!exact<c::LocalRelation>(*node)) return false;
    const auto local = access.cast<const c::LocalRelation>(node);
    require(!local->is_streaming() && !local->get_stream(), "native read LocalRelation has a streaming source");
    const auto output = local->output();
    for (const auto &attribute : output)
        require(attribute && exact<c::AttributeReference>(*attribute), "LocalRelation output is not an AttributeReference");
    if (local->data()) {
        // Only inspect the owned buffer description. Qualification never decodes rows.
        const auto data = native_local_relation_data(*local->data());
        require(data->types().size() == output.size() && data->row_count() == local->data()->row_count(),
            "native LocalRelation data layout/count mismatch");
        for (size_t i = 0; i < output.size(); ++i)
            require(data->types()[i].EqualsIncludingCollation(output[i]->data_type()),
                "native LocalRelation data type differs from output declaration");
    }
    return true;
}

void ReadChecks::check_operator_expression(const LP &node, const Expr &expression, const Attributes &visible,
        const CatalystExpressionCompiler &compiler, duckdb::Connection &connection, SubqueryReadScope &subqueries) const {
    const bool slice = exact<c::LocalLimit>(*node) || exact<c::GlobalLimit>(*node) || exact<c::Offset>(*node);
    if (slice && expression->data_type() == duckdb::LogicalType::BIGINT) {
        require(!expression->type_annotations() && expression->references().empty() &&
            !expression->exists([](const Expr &part) {
                auto access = c::CurrentAccess::get();
                if (access.cast<const c::OuterReference>(part) || access.cast<const c::AggregateExpression>(part) ||
                    access.cast<const c::WindowExpression>(part)) return true;
                const auto subquery = access.cast<const c::SubqueryExpression<c::LogicalPlan>>(part);
                return subquery && !subquery->outer_attrs().empty();
            }), "native slice count cannot capture an input or outer field");
        if (subqueries.after_optimization) {
            if (!exact<c::Literal>(*expression))
                unsupported("native read optimizer left an unprepared slice expression");
            if (c::CurrentAccess::get().cast<const c::Literal>(expression)->value().IsNull())
                unsupported("native read optimizer left an unprepared NULL slice count");
        }
    }
    const auto alias = c::CurrentAccess::get().cast<const c::Alias>(expression);
    const bool projected_offset = exact<c::Project>(*node) && alias && c::is_bound_bigint_column_offset(*alias->child());
    const bool aggregate_scope = exact<c::Aggregate>(*node) || exact<c::CollectMetrics>(*node);
    check_expression(expression, visible, compiler, connection, aggregate_scope, slice,
        projected_offset || exact<c::Filter>(*node), &subqueries);
    if (contains_planning_subquery(expression)) return;
    if (aggregate_scope && c::AggregateExpression::contains_aggregate(*expression)) return;
    // Bind against the actual input slots without evaluating rows.
    if (const auto order = c::CurrentAccess::get().cast<const c::SortOrder>(expression))
        (void)compiler.compile_order(*order);
    else (void)compiler.compile(expression);
}

void ReadChecks::check_sample(const c::Sample &sample) const {
    require(!sample.with_replacement() && sample.lower_bound() == 0 &&
        std::isfinite(sample.upper_bound()) && sample.upper_bound() >= 0 && sample.upper_bound() <= 1 &&
        sample.seed() >= 0, "native read Sample requires its qualified Bernoulli parameters");
    auto input = sample.child();
    while (exact<c::Project>(*input) || exact<c::Filter>(*input) || exact<c::SubqueryAlias>(*input)) {
        for (const auto &expression : input->expressions())
            require(expression && expression->deterministic(), "Sample input requires deterministic P/F");
        input = input->children()[0];
    }
    require(exact<c::DataSourceRelation>(*input) || exact<c::DataSourceScanRelation>(*input),
        "Sample currently requires fixed scan/PF input");
}

void ReadChecks::check_lateral(const c::LateralJoin &lateral, duckdb::Connection &connection,
        SubqueryReadScope &subqueries) const {
    const auto right = lateral.right();
    require(lateral.resolved() && lateral.duplicate_resolved() && right->join_cond().empty(),
        "native LateralJoin requires resolved independent outputs and no pending right join conditions");
    subqueries.visit(lateral.left());
    const auto left = lateral.left()->output();
    const auto saved = subqueries.outer;
    subqueries.outer.insert(subqueries.outer.end(), left.begin(), left.end());
    try {
        const auto expected = lateral_captures(right->plan(), subqueries.outer, left);
        require(c::ExpressionSet(expected) == c::ExpressionSet(right->outer_attrs()),
            "native LateralJoin capture metadata differs from its actual external references");
        subqueries.visit(right->plan());
    } catch (...) {
        subqueries.outer = saved;
        throw;
    }
    subqueries.outer = saved;
    if (const auto condition = lateral.condition()) {
        auto visible = left;
        const auto fields = right->plan()->output();
        visible.insert(visible.end(), fields.begin(), fields.end());
        CatalystExpressionCompiler compiler(connection, c::AttributeSeq(visible));
        require((*condition)->data_type() == duckdb::LogicalType::BOOLEAN, "native LateralJoin requires a BOOLEAN condition");
        check_expression(*condition, visible, compiler, connection, false, false, false, &subqueries);
        if (!contains_planning_subquery(*condition)) (void)compiler.compile(*condition);
    }
}

void ReadChecks::check_expand_projections(const c::Expand &expand, duckdb::Connection &connection) const {
    const auto visible = expand.child()->output();
    const auto output = expand.output();
    CatalystExpressionCompiler compiler(connection, c::AttributeSeq(visible));
    for (const auto &projection : expand.projections()) {
        require(projection.size() == output.size(), "Expand projection/output width differs");
        for (size_t i = 0; i < projection.size(); ++i) {
            const auto &expression = projection[i];
            require(expression && expression->deterministic() &&
                expression->data_type().EqualsIncludingCollation(output[i]->data_type()) &&
                c::same_type_annotations(expression->type_annotations(), output[i]->type_annotations()) &&
                (output[i]->nullable() || !expression->nullable()), "Expand projection type/nullability differs");
            check_expression(expression, visible, compiler, connection);
            const auto native = compiler.compile(expression);
            require(!native->CanThrow() && !native->IsVolatile() && native->IsConsistent(),
                "Expand projection requires a nonthrowing deterministic native definition");
        }
    }
}

void ReadChecks::describe_statistic(const c::NativeAggregateFunction &function) const {
    if (!collecting(summary_)) return;
    if (const auto selected = aggregate_detail::statistic_selection(function))
        append_selection(function, *summary_, *selected);
}

void ReadChecks::check_aggregate(const c::Aggregate &aggregate, const Attributes &visible,
        const CatalystExpressionCompiler &compiler, duckdb::Connection &connection) const {
    require(!aggregate.hint(), "native AggregateHint requires a qualified physical consumer");
    for (const auto &key : aggregate.grouping_expressions()) {
        require(key && key->deterministic(), "native Aggregate requires deterministic grouping expressions");
        check_expression(key,visible,compiler,connection);
        (void)compiler.compile(key);
    }
    // A grouping-only inner Aggregate is the deduplication stage of
    // RewriteDistinctAggregates. Native key and distribution proofs
    // are issued against its real physical producer, not a COUNT shape.
    bool functions = false, independent = true;
    for (const auto &result : aggregate.aggregate_expressions()) {
        functions |= c::AggregateExpression::contains_aggregate(*result);
        independent &= result->references().empty();
    }
    require(!aggregate.grouping_expressions().empty() || functions || independent,
        "native global Aggregate result escapes its aggregate scope");
}

void ReadChecks::check_window_group_limit(const c::WindowGroupLimit &node, duckdb::Connection &connection) const {
    auto access=c::CurrentAccess::get();
    const auto function=access.cast<const c::RankingWindowFunction>(node.rank_like_function());
    require(!node.is_streaming() && node.limit()>0 && !node.order_spec().empty() && function &&
        function->binding_matches_input() && function->data_type()==duckdb::LogicalType::BIGINT && !function->nullable(),
        "native WindowGroupLimit requires positive ordered bound ranking");
    const auto rebound=bind_native_ranking_window(connection,function);
    require(rebound->definition()->equals(*function->definition()),"native WindowGroupLimit native function identity differs");
    const auto input=node.child()->output();
    CatalystExpressionCompiler compiler(connection,c::AttributeSeq(input));
    for(const auto &key:node.partition_spec()) {
        require(bool(access.cast<const c::AttributeReference>(key)),"native WindowGroupLimit requires direct partition keys");
        check_expression(key,input,compiler,connection);
    }
    for(const auto &order:node.order_spec()) {
        require(order && access.cast<const c::AttributeReference>(order->child()),"native WindowGroupLimit requires direct order keys");
        check_expression(order,input,compiler,connection);
    }
    if (stage_ == Stage::Analysis) return;

    // Reject a candidate before installation when a native ordering expands
    // to a computed comparison key (e.g. collation). The complete Window can
    // retain that existing capability; the candidate proof owns direct slots.
    const auto frame=c::NodeFactory<c::SpecifiedWindowFrame>::make(access,c::RowFrame,
        c::NodeFactory<c::UnboundedPreceding>::make(access),c::NodeFactory<c::CurrentRow>::make(access));
    const auto spec=c::NodeFactory<c::WindowSpecDefinition>::make(access,node.partition_spec(),node.order_spec(),frame);
    const auto expression=c::NodeFactory<c::WindowExpression>::make(access,function,spec);
    const auto native=compile_native_ranking_window_expression(connection,*expression,c::AttributeSeq(input));
    for(const auto &key:native->Partitions())
        if(!dynamic_cast<const duckdb::BoundReferenceExpression *>(key.get()))
            unsupported("native WindowGroupLimit requires prepared native partition slots");
    for(const auto &order:native->OrderBy())
        if(!dynamic_cast<const duckdb::BoundReferenceExpression *>(order.expression.get()))
            unsupported("native WindowGroupLimit requires prepared native ordering slots");
}

execution::PlanningBorrow<const c::WindowGroupLimit> ReadChecks::check_window_candidate(
        const c::Window &node, duckdb::Connection &connection) const {
    const auto candidate=c::CurrentAccess::get().cast<const c::WindowGroupLimit>(node.child());
    if(candidate) {
        check_window_group_limit(*candidate,connection);
        require(node.partition_spec().size()==candidate->partition_spec().size() &&
            candidate->order_spec().size()==node.order_spec().size(),"native WindowGroupLimit differs from its Window specification");
        for(size_t i=0;i<node.partition_spec().size();++i)
            require(candidate->partition_spec()[i]->fast_equals(*partition_input(node.partition_spec()[i])),"native WindowGroupLimit PARTITION differs from Window");
        for(size_t i=0;i<node.order_spec().size();++i)
            require(candidate->order_spec()[i]->fast_equals(*node.order_spec()[i]),"native WindowGroupLimit ORDER differs from Window");
    }
    return candidate;
}

void ReadChecks::check_window_keys(const c::Window &node, const Attributes &input,
        const CatalystExpressionCompiler &compiler, duckdb::Connection &connection) const {
    for(const auto &partition:node.partition_spec()) {
        if(!c::CurrentAccess::get().cast<const c::AttributeReference>(partition_input(partition)) ||
                !partition->resolved() || !partition->deterministic() || partition->throwable())
            unsupported("native Window requires direct or qualified normalized partition slots");
        check_expression(partition,input,compiler,connection);
    }
    for(const auto &order:node.order_spec()) check_expression(order,input,compiler,connection);
}

execution::PlanningBorrow<const c::WindowExpression> ReadChecks::check_window_spec(
        const c::Window &node, const c::LogicalPlan::Named &named) const {
    const auto alias=c::CurrentAccess::get().cast<const c::Alias>(named);
    const auto expression=alias?c::CurrentAccess::get().cast<const c::WindowExpression>(alias->child()):execution::PlanningBorrow<const c::WindowExpression>{};
    if(!expression || expression->window_spec()->partition_spec().size()!=node.partition_spec().size())
        unsupported(stage_ == Stage::Analysis
            ? "native read Window requires named native expressions with the actual partition tuple"
            : "native read Window requires named native ranking expressions with the actual partition tuple");
    for(size_t i=0;i<node.partition_spec().size();++i)
        require(expression->window_spec()->partition_spec()[i]->fast_equals(*node.partition_spec()[i]) ||
                expression->window_spec()->partition_spec()[i]->fast_equals(*partition_input(node.partition_spec()[i])),
            "native Window expression partition tuple differs from its actual node");
    const auto &orders=expression->window_spec()->order_spec();
    require(orders.size()==node.order_spec().size(),"native Window expression ORDER differs from its actual node");
    for(size_t i=0;i<orders.size();++i)
        require(orders[i]->fast_equals(*node.order_spec()[i]),"native Window expression ORDER differs from its actual node");
    return expression;
}

void ReadChecks::reject_non_read_nodes(const LP &node) const {
    if (exact<c::MergeIntoTable>(*node))
        unsupported("native read MergeIntoTable requires qualified action resolution, row-level rewrite and a physical consumer");
    if (exact<c::UpdateTable>(*node))
        unsupported("native read UpdateTable requires qualified assignment resolution, row-level rewrite and a physical consumer");
    if (exact<c::DeleteFromTableWithFilters>(*node))
        unsupported("native read DeleteFromTableWithFilters requires a qualified metadata-delete physical consumer");
    if (exact<c::DeleteFromTable>(*node))
        unsupported("native read DeleteFromTable requires qualified delete-command lowering and a physical consumer");
    if (c::CurrentAccess::get().cast<const c::V2WriteCommand>(node))
        unsupported("native read V2WriteCommand requires a qualified write physical consumer");
    if (exact<c::TypedFilter>(*node))
        unsupported("native read TypedFilter requires qualified object-filter lowering and a physical consumer");
    if (exact<c::SerializeFromObject>(*node))
        unsupported("native read SerializeFromObject requires a qualified native object serializer physical consumer");
    if (exact<c::DeserializeToObject>(*node))
        unsupported("native read DeserializeToObject requires a qualified native expression/RDD physical consumer");
    if (exact<c::HiveTableRelation>(*node))
        unsupported("native read HiveTableRelation requires a qualified Hive scan physical consumer");
}

void ReadChecks::check_operator(const LP &node) const {
    // Execution-owned command traits cannot be imported into ingress.
    // Their existing Catalyst Command base supplies the conservative gate.
    if (c::CurrentAccess::get().cast<const c::Command>(node))
        unsupported("native read logical node family Command requires a qualified command physical consumer");
    if (!(exact<c::Project>(*node) || exact<c::Filter>(*node) || exact<c::SubqueryAlias>(*node) ||
            exact<c::Sort>(*node) || exact<c::LocalLimit>(*node) || exact<c::GlobalLimit>(*node) ||
            exact<c::Offset>(*node) || exact<c::Aggregate>(*node) || exact<c::CollectMetrics>(*node) ||
            exact<c::Repartition>(*node) || exact<c::RepartitionByExpression>(*node) ||
            exact<c::RebalancePartitions>(*node) || exact<c::Join>(*node)))
        unsupported(stage_ == Stage::Analysis
            ? "native read analysis logical node family is not yet supported: " + node->node_name()
            : "native read optimizer logical node family is not supported");
    if (const auto repartition = c::CurrentAccess::get().cast<const c::Repartition>(node)) {
        if (!repartition->shuffle()) check_coalesce(*repartition);
        else if (repartition->num_partitions() != 1)
            unsupported("native read Shuffle only supports Repartition(1, shuffle=true)");
    }
    if (const auto rebalance = c::CurrentAccess::get().cast<const c::RebalancePartitions>(node)) {
        if (rebalance->num_partitions() < 2 || rebalance->num_partitions() > 4096)
            unsupported("native Rebalance needs a multi-bucket layout");
        for (const auto &key : rebalance->partition_expressions())
            if (!key || exact<c::SortOrder>(*key) || !key->resolved() || !key->deterministic())
                unsupported("native Rebalance requires resolved deterministic value keys");
    }
    if (const auto hash = c::CurrentAccess::get().cast<const c::RepartitionByExpression>(node)) {
        const bool explicit_count = hash->opt_num_partitions().has_value();
        const bool keyed = !hash->partition_expressions().empty();
        // Native lowering seals the actual routing and its input schema.
        if ((!keyed && explicit_count) || hash->num_partitions() < 2 || hash->num_partitions() > 4096 ||
            hash->opt_advisory_partition_size())
            unsupported("native read requires keyed Hash or default-count unkeyed RoundRobin");
        for (const auto &key : hash->partition_expressions())
            if (!key || exact<c::SortOrder>(*key) || !key->resolved() || !key->deterministic())
                unsupported("native read Hash requires resolved deterministic value keys");
    }
}

namespace {
bool fixed_read_output(const LP &child) {
    auto input = child;
    if (const auto alias = c::CurrentAccess::get().cast<const c::SubqueryAlias>(input))
        input = alias->child();
    return exact<c::DataSourceRelation>(*input) || exact<c::DataSourceScanRelation>(*input) ||
        exact<c::LocalRelation>(*input);
}
} // namespace

Attributes ReadChecks::visible_inputs(const LP &node, JoinOutput &previous) const {
    if (const auto repartition = c::CurrentAccess::get().cast<const c::RepartitionOperation>(node)) {
        const auto output = repartition->output(), input = repartition->child()->output();
        require(output.size() == input.size(), "native read Repartition changed its child output width");
        for (size_t i = 0; i < output.size(); ++i)
            require(output[i] && input[i] && output[i]->fast_equals(*input[i]),
                "native read Repartition changed its child output attributes");
    }
    // Join::compute_output concatenates the ON inputs unchanged only for
    // these join kinds. Keep at most one such result, by exact child identity.
    const auto join = c::CurrentAccess::get().cast<const c::Join>(node);
    bool passthrough = join && (exact<c::Inner>(*join->join_type()) || exact<c::Cross>(*join->join_type()));
    Attributes visible;
    for (const auto &child : node->children()) {
        const bool reuse = previous.node && child == previous.node;
        passthrough = passthrough && (reuse || fixed_read_output(child));
        auto fields = reuse ? std::move(previous.columns) : child->output();
        if (reuse) {
            previous.node.reset();
            ValidationTrace::reuse_join_output();
        }
        if (visible.empty()) visible = std::move(fields);
        else visible.insert(visible.end(), fields.begin(), fields.end());
    }
    if (passthrough) previous = {node, visible};
    return visible;
}

void ReadChecks::check_union(const c::Union &node) const {
    if (node.by_name() || node.allow_missing_col() || node.children().size() < 2 ||
            node.children().size() > 128 || node.is_streaming())
        unsupported("native read Union requires ordinary positional batch branches");
    const auto first = node.children().front()->output();
    require(first.size() <= 10000, "native read Union exceeds the business output capacity");
    std::vector<bool> nullable(first.size(), false);
    for (const auto &child : node.children()) {
        // P/F retain their row-local evaluation qualification, but the node
        // beneath them may be any independently supported complete producer.
        // The ordinary recursive visitor checks that producer's own contract.
        auto input = child;
        while (exact<c::Project>(*input) || exact<c::Filter>(*input) || exact<c::SubqueryAlias>(*input)) {
            for (const auto &expression : input->expressions())
                if (!expression || !expression->deterministic())
                    unsupported("native read Union requires deterministic Project/Filter branches");
            require(input->children().size() == 1, "native read Union branch has invalid unary arity");
            input = input->children()[0];
        }
        const auto fields = child->output();
        require(fields.size() == first.size(), "native read Union branch output widths differ");
        for (size_t i = 0; i < fields.size(); ++i) {
            require(fields[i] && first[i] && exact<c::AttributeReference>(*fields[i]) && fields[i]->resolved() &&
                fields[i]->data_type().EqualsIncludingCollation(first[i]->data_type()) &&
                c::same_type_annotations(fields[i]->type_annotations(), first[i]->type_annotations()),
                "native read Union requires aligned actual attribute types/annotations by position");
            nullable[i] = nullable[i] || fields[i]->nullable();
        }
    }
    const auto output = node.output();
    require(output.size() == first.size(), "native read Union output width differs from first branch");
    for (size_t i = 0; i < output.size(); ++i)
        require(output[i] && output[i]->fast_equals(*first[i]->with_nullability(nullable[i])),
            "native read Union output lost first occurrence identity or merged nullability");
    // Positional outputs are a local contract; no global ExprId uniqueness,
    // branch deduplication or Scan/P/F/COUNT whole-query shape is inferred.
}

void ReadChecks::check_coalesce(const c::Repartition &node) const {
    if (node.num_partitions() <= 0 || node.is_streaming())
        unsupported("native read Coalesce requires its positive-count batch domain");
    auto input = node.child();
    while (exact<c::Project>(*input) || exact<c::Filter>(*input) || exact<c::SubqueryAlias>(*input)) {
        for (const auto &expression : input->expressions())
            if (!expression || !expression->deterministic())
                unsupported("native read Coalesce requires deterministic Project/Filter input");
        require(input->children().size() == 1, "native read Coalesce input has invalid unary arity");
        input = input->children()[0];
    }
    // Recursive node admission owns the child algorithm. Actual RDD groups,
    // preferred locations and complete row layouts are proved by the backend,
    // including zero parents and the Coalesce(1) empty partition guarantee.
}

void ReadChecks::check_composition_consumer(const LP &node) const {
    if (!(exact<c::Project>(*node) || exact<c::Filter>(*node))) return;
    auto input = node->children()[0];
    while (exact<c::Project>(*input) || exact<c::Filter>(*input) || exact<c::SubqueryAlias>(*input)) {
        require(input->children().size() == 1, "native read row-local consumer has invalid unary arity");
        input = input->children()[0];
    }
    const auto coalesce = c::CurrentAccess::get().cast<const c::Repartition>(input);
    const bool union_input = exact<c::Union>(*input);
    if (!union_input && (!coalesce || coalesce->shuffle())) return;
    for (const auto &expression : node->expressions())
        if (!expression || !expression->deterministic())
            unsupported(union_input ? "native read Union requires deterministic Project/Filter consumers" :
                "native read Coalesce requires deterministic Project/Filter consumers");
}

void ReadChecks::check_attribute(const c::AttributeReference &attribute, const Attributes &visible) const {
    bool found = false;
    for (const auto &candidate : visible) if (candidate->expr_id() == attribute.expr_id()) {
        found = true;
        if (candidate->data_type().EqualsIncludingCollation(attribute.data_type()) &&
                c::same_type_annotations(candidate->type_annotations(), attribute.type_annotations()) &&
                (!candidate->nullable() || attribute.nullable())) continue;
        if (stage_ == Stage::Analysis) {
            require(false, "native analysis attribute type/nullability differs from its input identity");
        }
        throw std::invalid_argument("native optimizer attribute type/nullability differs from its input identity #" +
                std::to_string(attribute.expr_id().id) + " (" + attribute.data_type().ToString() +
                (attribute.nullable() ? " NULL" : " NOT NULL") + " vs input " + candidate->data_type().ToString() +
                (candidate->nullable() ? " NULL)" : " NOT NULL)"));
    }
    if (stage_ == Stage::Analysis) require(found, "native analysis attribute escapes its input scope");
    else if (!found) {
        lemo::diagnose_compilation("lp.optimizer.attribute", __FILE__, __LINE__, [&] {
            std::string detail = "missing #" + std::to_string(attribute.expr_id().id) + " visible [";
            for (size_t i = 0; i < std::min<size_t>(visible.size(), 16); ++i) {
                if (i != 0) detail += ",";
                detail += std::to_string(visible[i]->expr_id().id);
            }
            return detail + (visible.size() > 16 ? ",...]" : "]");
        }, [] { require(false, "native optimizer attribute escapes its input scope"); });
    }
}

bool contains_planning_subquery(const Expr &expression) {
    return expression->exists([](const Expr &node) {
        auto access=c::CurrentAccess::get();
        return bool(access.cast<const c::SubqueryExpression<c::LogicalPlan>>(node)) ||
            bool(access.cast<const c::OuterReference>(node));
    });
}

void ReadChecks::check_expression(const Expr &expression, const Attributes &visible,
        const CatalystExpressionCompiler &compiler, duckdb::Connection &connection, bool aggregate_scope,
        bool limit_bound_scope, bool column_offset_scope, SubqueryReadScope *subqueries,
        const LambdaReadScope *lambda_scope, const std::vector<Expr> *nonnull_scope,
        duckdb::unique_ptr<duckdb::Expression> *compiled_root) const {
    const bool optimizing = stage_ == Stage::Optimization;
    require(bool(expression), optimizing ? "null native optimizer expression" : "null native analysis expression");
    if (collecting(summary_)) {
        describe_binding<c::BinaryArithmetic, c::ApplyFunctionExpression, c::UnaryArithmeticExpression,
            c::Substring, c::StringReplace, c::Like, c::MultiLikeBase, c::LeafMathExpression, c::Factorial, c::Bin, c::Hex,
            c::Length, c::OctetLength, c::BitLength, c::Ascii, c::Chr, c::CaseConversionExpression,
            c::StringPredicate, c::UnaryMathExpression, c::BinaryMathExpression, c::RoundBase,
            c::Concat, c::ConcatWs, c::Left, c::Right, c::StringLPad, c::StringRPad, c::StringTrim,
            c::StringTrimLeft, c::StringTrimRight, c::StringInstr, c::StringRepeat, c::Reverse>(*expression, *summary_);
        if (auto local = binding_detail::local_selection(connection, *expression))
            append_selection(*expression, *summary_, *local);
        else if (auto extremum = binding_detail::extremum_selection(connection, *expression))
            append_selection(*expression, *summary_, *extremum);
    }
    auto access=c::CurrentAccess::get();
    const auto compile_in_scope = [&](const Expr &value) {
        // A lambda body uses its own slots; only its enclosing complete HOF
        // may compile it against the real query inputs and lexical captures.
        if (lambda_scope) return;
        auto native = compiler.compile(value);
        // Only this call's root can supply its caller. Child checks never
        // inherit the output slot, even when their expression is shared.
        if (compiled_root && access.same_identity(expression, value))
            *compiled_root = std::move(native);
    };
    if (const auto variable=access.cast<const c::NamedLambdaVariable>(expression)) {
        require(lambda_scope,"native read lambda variable has no lexical scope");
        lambda_scope->validate(variable);
        return;
    }
    if (const auto known = access.cast<const c::KnownNotNull>(expression)) {
        bool proven = !known->child()->nullable();
        if (!proven && known->child()->deterministic() && nonnull_scope)
            for (const auto &guarded : *nonnull_scope) proven |= known->child()->fast_equals(*guarded);
        require(proven, "native read KnownNotNull requires its actual non-NULL branch or input proof");
        check_expression(known->child(), visible, compiler, connection, aggregate_scope,
            limit_bound_scope, column_offset_scope, subqueries, lambda_scope, nonnull_scope);
        return;
    }
    if (const auto conditional = access.cast<const c::If>(expression)) {
        const auto guard = access.cast<const c::IsNull>(conditional->predicate());
        const auto null_value = access.cast<const c::Literal>(conditional->true_value());
        if (guard && guard->child()->deterministic() && null_value && null_value->value().IsNull()) {
            require(conditional->resolved() && !conditional->check_input_data_types().is_failure(),
                "native read NULL-guarded conditional requires aligned branch types");
            check_expression(conditional->predicate(), visible, compiler, connection, aggregate_scope,
                limit_bound_scope, column_offset_scope, subqueries, lambda_scope, nonnull_scope);
            check_expression(conditional->true_value(), visible, compiler, connection, aggregate_scope,
                limit_bound_scope, column_offset_scope, subqueries, lambda_scope, nonnull_scope);
            auto guarded = nonnull_scope ? *nonnull_scope : std::vector<Expr>{};
            guarded.push_back(guard->child());
            check_expression(conditional->false_value(), visible, compiler, connection, aggregate_scope,
                limit_bound_scope, column_offset_scope, subqueries, lambda_scope, &guarded);
            if (!contains_planning_subquery(conditional) &&
                    (!aggregate_scope || !c::AggregateExpression::contains_aggregate(*conditional)))
                compile_in_scope(conditional);
            return;
        }
    }
    if (const auto updated = access.cast<const c::UpdateFields>(expression)) {
        // Operations are source planning descriptions, not scalar values with
        // data types. Authenticate the concrete family before applying them.
        for (const auto &operation : updated->field_ops())
            require(exact<c::WithField>(*operation) || exact<c::DropField>(*operation),
                "native read UpdateFields requires permanent WithField/DropField operations");
        require(updated->resolved() && updated->binding_matches_input(),
            "native read UpdateFields requires its resolved input/output schema binding");
        // A fresh type-only constructor probe rechecks the current native
        // STRUCT/TUPLE representation without evaluating field values or names.
        const auto rebound = compiler.bind_update_fields(c::NodeFactory<c::UpdateFields>::make(
            access, updated->struct_expr(), updated->field_ops()));
        require(rebound->native_binding() == updated->native_binding(),
            "native read UpdateFields output binding differs from the actual backend");
        check_expression(updated->struct_expr(), visible, compiler, connection, aggregate_scope,
            false, false, subqueries, lambda_scope, nonnull_scope);
        for (const auto &operation : updated->field_ops())
            if (const auto field = access.cast<const c::WithField>(operation))
                check_expression(field->val_expr(), visible, compiler, connection, aggregate_scope,
                    false, false, subqueries, lambda_scope, nonnull_scope);
        if (!contains_planning_subquery(updated) &&
                (!aggregate_scope || !c::AggregateExpression::contains_aggregate(*updated)))
            compile_in_scope(updated);
        return; // Never ask WithField/DropField for an executable data type.
    }
    if (const auto higher=native_read_detail::native_read_higher_order(expression)) {
        for (const auto &function : higher->functions())
            require(!contains_planning_subquery(function),
                "native read lambda body does not admit planning subqueries or OuterReference");
        for (const auto &argument : higher->arguments())
            check_expression(argument,visible,compiler,connection,aggregate_scope,
                false,false,subqueries,lambda_scope,nonnull_scope);
        const auto functions=higher->functions_for_eval();
        for (size_t i=0;i<functions.size();++i) {
            const auto local=native_read_detail::make_lambda_read_scope(higher,i,lambda_scope);
            // A new lambda has its own variables; outer expression guards
            // cannot certify a possibly shadowing lexical parameter.
            check_expression(functions[i],visible,compiler,connection,false,
                false,false,subqueries,&local);
        }
        if (!contains_planning_subquery(higher) &&
                (!aggregate_scope || !c::AggregateExpression::contains_aggregate(*higher)))
            compile_in_scope(higher);
        return;
    }
    if(const auto outer=access.cast<const c::OuterReference>(expression)) {
        require(subqueries && !subqueries->after_optimization,
            "native read left an OuterReference after decorrelation");
        const auto attribute=access.cast<const c::AttributeReference>(outer->to_attribute());
        require(bool(attribute),"native read outer reference must name an actual bound attribute");
        check_attribute(*attribute,subqueries->outer);
        return;
    }
    if(const auto query=access.cast<const c::SubqueryExpression<c::LogicalPlan>>(expression)) {
        require(subqueries && (access.cast<const c::ScalarSubquery>(expression) ||
            access.cast<const c::Exists>(expression) || access.cast<const c::ListQuery>(expression)),
            "native read unsupported subquery expression");
        if(subqueries->after_optimization)
            require(query->outer_attrs().empty() && query->join_cond().empty() &&
                !c::SubExprUtils::has_outer_references(*query->plan()) && !access.cast<const c::Exists>(expression),
                "native read optimizer left an unlowered correlated/existence subquery");
        const auto saved=subqueries->outer;
        subqueries->outer.insert(subqueries->outer.end(),visible.begin(),visible.end());
        try { subqueries->visit(query->plan()); }
        catch(...) { subqueries->outer=saved;throw; }
        subqueries->outer=saved;
        return;
    }
    if(const auto in=access.cast<const c::InSubquery>(expression)) {
        require(in->binding_matches_input(),"native read IN subquery requires its actual native binding");
        const auto rebound=compiler.bind_in_subquery(in);
        require(rebound->binding_matches_input(),"native read IN subquery binding no longer qualifies");
        for(const auto &value:in->values())check_expression(value,visible,compiler,connection,aggregate_scope,
            limit_bound_scope,column_offset_scope,subqueries,lambda_scope,nonnull_scope);
        check_expression(in->query(),visible,compiler,connection,false,false,false,subqueries,lambda_scope,nonnull_scope);
        return;
    }
    if (const auto aggregate=c::CurrentAccess::get().cast<const c::AggregateExpression>(expression)) {
        const auto function=c::CurrentAccess::get().cast<const c::NativeAggregateFunction>(aggregate->aggregate_function());
        if (lambda_scope || !aggregate_scope || aggregate->mode()!=c::AggregateMode::Complete ||
                !function || (function->order_dependent() &&
                 native_first_ignore_nulls(connection,*function) != std::optional<bool>(true) &&
                 !native_boolean_first(connection,*function) && !native_source_combinable_aggregate(connection,*function)))
            unsupported("native read Aggregate requires qualified bound native functions");
        // DISTINCT is a logical instruction here. RewriteDistinctAggregates
        // and AggUtils own its relational lowering; the actual RDD producer
        // must separately certify any surviving physical DISTINCT marker.
        // The semantic owner proves the real private definition and environment.
        // This foundation does not depend on Task/Shuffle storage adapters.
        const bool intrinsic_filter = aggregate_detail::inspect_definition(connection, *function).intrinsic_filter;
        describe_statistic(*function);
        for (const auto &argument:function->children()) {
            duckdb::unique_ptr<duckdb::Expression> native;
            check_expression(argument, visible, compiler, connection, false, false, false,
                subqueries, lambda_scope, nonnull_scope, &native);
            if (contains_planning_subquery(argument)) continue;
            if (!native) native = compiler.compile(argument);
            if (intrinsic_filter) require(!native->CanThrow() && !native->IsVolatile() && native->IsConsistent(),
                "intrinsic aggregate FILTER requires nonthrowing deterministic arguments");
        }
        if (aggregate->filter()) {
            check_expression(*aggregate->filter(),visible,compiler,connection,false,false,false,subqueries,lambda_scope,nonnull_scope);
            require((*aggregate->filter())->data_type().id()==duckdb::LogicalTypeId::BOOLEAN,
                "native aggregate FILTER must have its actual Boolean type");
            if (contains_planning_subquery(*aggregate->filter())) {
                require(!intrinsic_filter, "intrinsic aggregate FILTER requires a lowered public predicate");
            } else {
                const auto native = compiler.compile(*aggregate->filter());
                if (intrinsic_filter) require(!native->CanThrow() && !native->IsVolatile() && native->IsConsistent(),
                    "intrinsic aggregate FILTER requires a nonthrowing deterministic public predicate");
            }
        }
        require(expression->resolved() && !expression->check_input_data_types().is_failure(),
            "native aggregate expression has stale binding/input types");
        return;
    }
    if (exact<c::AttributeReference>(*expression)) {
        check_attribute(static_cast<const c::AttributeReference &>(*expression), visible);
    } else if (exact<c::Coalesce>(*expression) || exact<c::Alias>(*expression) || exact<c::Literal>(*expression) || exact<c::And>(*expression) ||
        exact<c::Or>(*expression) || exact<c::Not>(*expression) || exact<c::IsNull>(*expression) || exact<c::IsNotNull>(*expression)) {
        // Permanent boolean expressions from the adapter and optimizer.
    } else if (exact<c::NormalizeNaNAndZero>(*expression)) {
        const auto normalized=access.cast<const c::NormalizeNaNAndZero>(expression);
        require(normalized->binding_matches_input() && normalized->resolved(),
            "native read floating normalization requires its bound native definition");
        (void)restore_native_normalize_nan_and_zero(connection,*normalized);
    } else if (exact<c::KnownFloatingPointNormalized>(*expression)) {
        // This source tag is an identity expression, not a stronger NULL fact.
        // Its child is independently checked below; Hash/grouping eligibility
        // still comes from the actual native comparison and routing contract.
        require((expression->data_type()==duckdb::LogicalType::FLOAT || expression->data_type()==duckdb::LogicalType::DOUBLE) &&
            !expression->type_annotations(), "native read normalized tag requires a plain floating scalar");
    } else if (exact<c::NullIf>(*expression)) {
        require(expression->resolved(),"native read NULLIF requires an analyzed replacement");
        // Its sole tree child is the standard replacement. Original parameters
        // are source display/identity fields; validate the actual child below.
    } else if (exact<c::If>(*expression) || exact<c::CaseWhen>(*expression)) {
        require(expression->resolved() && !expression->check_input_data_types().is_failure(),
            "native read conditional requires BOOLEAN tests and aligned branch types");
        // Check admission without compiling an aggregate result,
        // unevaluated subquery or Lambda body in an ordinary row scope.
        if (!contains_planning_subquery(expression) &&
                (!aggregate_scope || !c::AggregateExpression::contains_aggregate(*expression)))
            compile_in_scope(expression);
    } else if (exact<c::In>(*expression)) {
        const auto in = c::CurrentAccess::get().cast<const c::In>(expression);
        require(in->binding_matches_input(), "native read IN requires its analyzed native binding");
        const auto rebound = compiler.bind_in(in);
        require(rebound->native_binding() == in->native_binding(),
            "native read IN binding differs from the actual backend");
        if (!contains_planning_subquery(in) &&
                (!aggregate_scope || !c::AggregateExpression::contains_aggregate(*in)))
            compile_in_scope(in);
    } else if (exact<c::InSet>(*expression)) {
        const auto in = c::CurrentAccess::get().cast<const c::InSet>(expression);
        require(in->binding_matches_input(), "native read InSet requires its analyzed native binding");
        const auto rebound = compiler.bind_in_set(in);
        require(rebound->native_binding() == in->native_binding(),
            "native read InSet binding differs from the actual backend");
        if (!contains_planning_subquery(in) &&
                (!aggregate_scope || !c::AggregateExpression::contains_aggregate(*in)))
            compile_in_scope(in);
    } else if (exact<c::CreateMap>(*expression) || exact<c::MapKeys>(*expression) ||
            exact<c::MapValues>(*expression) || exact<c::Size>(*expression) ||
            exact<c::MapSort>(*expression) || exact<c::MapFromArrays>(*expression)) {
        require(expression->resolved() && !expression->check_input_data_types().is_failure(),
            "native read map/size expression requires its prepared types and schema");
        if (const auto sorted = access.cast<const c::MapSort>(expression))
            (void)restore_native_map_function(connection, *sorted->definition());
        else if (const auto arrays = access.cast<const c::MapFromArrays>(expression))
            (void)restore_native_map_function(connection, *arrays->definition());
        // Revalidate private MAP providers even when relational or lexical
        // lowering defers compilation of the actual operand expressions.
        if (!contains_planning_subquery(expression) &&
                (!aggregate_scope || !c::AggregateExpression::contains_aggregate(*expression)))
            compile_in_scope(expression);
    } else if (exact<c::MapFromEntries>(*expression) || exact<c::MapEntries>(*expression) || exact<c::MapContainsKey>(*expression) || exact<c::SortArray>(*expression) || exact<c::ArrayCompact>(*expression) || exact<c::ArrayInsert>(*expression) || exact<c::ArrayAppend>(*expression) || exact<c::ArrayPrepend>(*expression) ||
            exact<c::ArrayDistinct>(*expression) || exact<c::ArrayUnion>(*expression) || exact<c::ArrayIntersect>(*expression) || exact<c::ArrayExcept>(*expression) ||
            exact<c::ArrayMin>(*expression) || exact<c::ArrayMax>(*expression) || exact<c::ArrayJoin>(*expression) || exact<c::ArrayRemove>(*expression) || exact<c::ArrayRepeat>(*expression) || exact<c::Slice>(*expression) || exact<c::Reverse>(*expression) || exact<c::Flatten>(*expression) || exact<c::ArraysOverlap>(*expression) || exact<c::ArrayContains>(*expression) || exact<c::ArrayPosition>(*expression) ||
            exact<c::GetArrayItem>(*expression) || exact<c::GetMapValue>(*expression) ||
            exact<c::ElementAt>(*expression)) {
        require(expression->resolved() && !expression->check_input_data_types().is_failure(),
            "native read collection access requires its prepared collection/index/key types");
        if(const auto reverse=access.cast<const c::Reverse>(expression); reverse && reverse->function()) {
            require(reverse->binding_matches_input() && is_native_reverse_function(*reverse->function()),
                "Reverse requires its qualified native definition");
            (void)restore_native_scalar_function(connection,*reverse->function());
        }
        // Local native adapters retain the bound index/error policy, NULL
        // short-circuit and current lexical capture slots. Relational lowering
        // owns any aggregate result or scalar subquery used as an operand.
        if (!contains_planning_subquery(expression) &&
                (!aggregate_scope || !c::AggregateExpression::contains_aggregate(*expression)))
            compile_in_scope(expression);
    } else if (exact<c::CreateArray>(*expression) || exact<c::CreateNamedStruct>(*expression) ||
            exact<c::GetStructField>(*expression) || exact<c::GetArrayStructFields>(*expression)) {
        require(expression->resolved() && !expression->check_input_data_types().is_failure(),
            "native read nested expression requires its actual bound schema and annotations");
        // Field names are bound planning metadata; ordinals and native types
        // select values. Validate actual children below, but compile aggregate
        // results/subqueries only after their existing relational lowering.
        if (!contains_planning_subquery(expression) &&
                (!aggregate_scope || !c::AggregateExpression::contains_aggregate(*expression)))
            compile_in_scope(expression);
    } else if (native_read_detail::validate_native_read_math(expression, connection)) {
        // Aggregate results, subqueries and Lambda variables acquire their
        // actual native slots in the existing consumers after lowering.
        if (!contains_planning_subquery(expression) &&
                (!aggregate_scope || !c::AggregateExpression::contains_aggregate(*expression)))
            compile_in_scope(expression);
    } else if (native_read_detail::validate_native_read_string(expression, connection)) {
        // Providers are checked above without evaluating query rows. Actual
        // aggregate results and subqueries compile after their existing lowering;
        // a lambda compiles only with its enclosing lexical input scope.
        if (!contains_planning_subquery(expression) &&
                (!aggregate_scope || !c::AggregateExpression::contains_aggregate(*expression)))
            compile_in_scope(expression);
    } else if (exact<c::Cast>(*expression)) {
        const auto cast = c::CurrentAccess::get().cast<const c::Cast>(expression);
        // Admission validates the actual native conversion, independently of
        // whether SimplifyCasts can remove it. Narrowing/TRY and unchanged
        // collection casts remain legal when the optional rule is excluded.
        // Project.matchSchema ANSI store-assignment permission is separate from
        // the actual backend binding; a descriptive provider cannot bypass it.
        require(cast->binding_matches_input(), "native read Cast requires its analyzed native binding");
        const auto rebound = compiler.bind_cast(cast);
        require(rebound->native_binding() && cast->native_binding() &&
            *rebound->native_binding() == *cast->native_binding(), "native read Cast binding changed");
        // AggUtils extracts aggregate calls before the result Cast executes.
        // Rebinding above validates the exact conversion with a typed probe;
        // recursive validation below still authenticates the real aggregate.
        if (!contains_planning_subquery(cast) &&
                (!aggregate_scope || !c::AggregateExpression::contains_aggregate(*cast)))
            compile_in_scope(cast);
    } else if (limit_bound_scope && exact<c::Add>(*expression) && expression->data_type()==duckdb::LogicalType::INTEGER) {
        const auto add=c::CurrentAccess::get().cast<const c::Add>(expression);
        require(add->binding_matches_input() && add->data_type()==duckdb::LogicalType::INTEGER,
            "native Limit/Offset Add requires its bound INTEGER native definition");
    } else if (const auto arithmetic=c::CurrentAccess::get().cast<const c::BinaryArithmetic>(expression)) {
        // The private definition verifies kind, full original/prepared domains,
        // literal context and native environment; descendants are checked below.
        (void)restore_native_binary_arithmetic(connection,*arithmetic);
    } else if (const auto arithmetic=c::CurrentAccess::get().cast<const c::UnaryArithmeticExpression>(expression)) {
        (void)restore_native_unary_arithmetic(connection,*arithmetic);
    } else if (exact<c::TryEval>(*expression) || exact<c::TryAdd>(*expression) ||
            exact<c::TrySubtract>(*expression) || exact<c::TryMultiply>(*expression)) {
        require(expression->resolved(),"native read TRY requires a resolved replacement or child");
        if(!contains_planning_subquery(expression) &&
                (!aggregate_scope || !c::AggregateExpression::contains_aggregate(*expression)))
            compile_in_scope(expression);
    } else if (exact<c::FindInSet>(*expression) || exact<c::Base64>(*expression) || exact<c::Base64Encode>(*expression)) {
        require(expression->resolved(),"native read string intrinsic requires prepared inputs");
        if(!contains_planning_subquery(expression) &&
                (!aggregate_scope || !c::AggregateExpression::contains_aggregate(*expression)))
            compile_in_scope(expression);
    } else if (exact<c::BitwiseNot>(*expression) || exact<c::BitwiseCount>(*expression) || exact<c::BitwiseGet>(*expression) ||
            access.cast<const c::BitShiftOperation>(expression)) {
        require(expression->resolved(), "native read bitwise expression requires prepared inputs");
        if (!contains_planning_subquery(expression) &&
                (!aggregate_scope || !c::AggregateExpression::contains_aggregate(*expression)))
            compile_in_scope(expression);
    } else if (access.cast<const c::GetDateField>(expression) || exact<c::LastDay>(*expression) || exact<c::DateDiff>(*expression)) {
        require(expression->resolved(),"native read date intrinsic requires prepared DATE inputs");
        if(!contains_planning_subquery(expression) &&
                (!aggregate_scope || !c::AggregateExpression::contains_aggregate(*expression)))
            compile_in_scope(expression);
    } else if (exact<c::DateAdd>(*expression) || exact<c::DateSub>(*expression)) {
        require(expression->resolved() && !expression->check_input_data_types().is_failure(),
            "native read DATE arithmetic requires prepared DATE/day operands");
    } else if (optimizing && (exact<c::JsonToStructs>(*expression) || exact<c::StructsToJson>(*expression))) {
        const auto parser = c::CurrentAccess::get().cast<const c::FormatExpression>(expression);
        require(parser->binding_matches_input(), "native read JSON parser requires its bound input/schema");
        (void)restore_native_format_expression(connection, *parser);
    } else if (optimizing && exact<c::UnscaledValue>(*expression)) {
        const auto unscaled = c::CurrentAccess::get().cast<const c::UnscaledValue>(expression);
        const auto type = unscaled->child()->data_type();
        require(unscaled->binding_matches_input() && !type.HasAlias() &&
            type.id() == duckdb::LogicalTypeId::DECIMAL && duckdb::DecimalType::GetWidth(type) <= 8 &&
            !unscaled->child()->type_annotations(), "native read UnscaledValue requires its qualified small decimal input");
        (void)restore_native_unscaled_value(connection, *unscaled);
    } else if (optimizing && exact<c::MakeDecimal>(*expression)) {
        const auto decimal = c::CurrentAccess::get().cast<const c::MakeDecimal>(expression);
        require(decimal->binding_matches_input() && decimal->precision() == 38 && !decimal->null_on_overflow() &&
            decimal->child()->data_type() == duckdb::LogicalType::HUGEINT && !decimal->child()->type_annotations(),
            "native read MakeDecimal requires checked native decimal SUM finalization");
        (void)restore_native_make_decimal(connection, *decimal);
    } else if (exact<c::SortOrder>(*expression)) {
        const auto order=c::CurrentAccess::get().cast<const c::SortOrder>(expression);
        const auto key=order->child();
        const bool materializable=key->resolved() && key->deterministic() && !key->throwable();
        if ((!exact<c::AttributeReference>(*key) && !c::is_bound_bigint_column_offset(*key) && !materializable) ||
                !order->same_order_expressions().empty())
            unsupported("native read Sort requires direct attributes or qualified computed key slots");
        const auto rebound=compiler.bind_order(order);
        require(order->binding_matches_input() && rebound->native_binding() &&
            *rebound->native_binding()==*order->native_binding(),
            "native read Sort ordering binding differs from its actual backend");
    } else if (exact<c::EqualTo>(*expression) || exact<c::EqualNullSafe>(*expression) || exact<c::LessThan>(*expression) ||
        exact<c::LessThanOrEqual>(*expression) || exact<c::GreaterThan>(*expression) ||
        exact<c::GreaterThanOrEqual>(*expression)) {
        const auto comparison = c::CurrentAccess::get().cast<const c::BinaryComparison>(expression);
        require(comparison->binding_matches_input() && comparison->left()->data_type().EqualsIncludingCollation(
            comparison->right()->data_type()), optimizing ? "native optimizer comparison is not bound to identical operand types" :
            "native analysis comparison is not bound to identical operand types");
        const auto rebound = compiler.bind_comparison(comparison);
        require(rebound->native_binding() && comparison->native_binding() &&
            *rebound->native_binding() == *comparison->native_binding(),
            optimizing ? "native optimizer comparison binding differs from the actual backend" :
            "native analysis comparison binding differs from the actual backend");
    } else if (optimizing) {
        unsupported("native read optimizer expression family is not yet supported");
    } else {
        unsupported("native read analysis expression family is not yet supported: " + expression->node_name());
    }
    // Validate descendants explicitly: a resolved parent must not hide a UDF,
    // object expression, subquery, Cast, or stale reference inside its children.
    for (const auto &child : expression->children()) check_expression(child, visible, compiler,connection,aggregate_scope,limit_bound_scope,column_offset_scope || exact<c::SortOrder>(*expression),subqueries,lambda_scope,nonnull_scope);
    require(expression->resolved(), optimizing ? "native optimizer expression is unresolved" :
            "native analysis expression is unresolved");
    if (optimizing)
        require(!expression->check_input_data_types().is_failure(), "native optimizer expression input type mismatch");
    else if (lambda_scope)
        require(!expression->check_input_data_types().is_failure(), "native read lambda body has invalid expression input types");
}
} // namespace lemo::native_read_detail
