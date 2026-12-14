#include "../catalyst_binding/native_read_validation_trace.hpp"
#include "lemo/native_planning/catalyst_bound_value_window.hpp"
#include <cmath>
#include <limits>
#include "lemo/catalyst/analysis/plan_with_unresolved_identifier.hpp"
#include "lemo/catalyst/plans/logical/command.hpp"
#include "lemo/catalyst/plans/logical/logical_query_stage.hpp"
#include "lemo/catalyst/plans/logical/row_level_predicate_commands.hpp"
#include "lemo/catalyst/plans/logical/v2_write_commands.hpp"
#include "lemo/catalyst/plans/logical/object.hpp"
#include "catalyst_cte_read.hpp"
#include "catalyst_integer_series.hpp"
#include "catalyst_lateral_read.hpp"
#include "lemo/common/compilation_diagnostic.hpp"
#include "lemo/native_planning/catalyst_normalize_floating.hpp"
#include "lemo/native_planning/catalyst_set_operations.hpp"
#include "lemo/native_planning/catalyst_value_window.hpp"
#include "lemo/native_planning/catalyst_map.hpp"
#include "lemo/catalyst/expressions/element_at.hpp"
#include "lemo/catalyst/expressions/constraint_expressions.hpp"
#include "lemo/catalyst/expressions/update_fields.hpp"
#include "lemo/catalyst/expressions/complex_type_creator.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/collection_operations.hpp"
#include "lemo/catalyst/expressions/generators.hpp"
#include "lemo/catalyst/expressions/in.hpp"
#include "lemo/catalyst/expressions/in_set.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include "catalyst_string_read.hpp"
#include "catalyst_math_read.hpp"
#include "catalyst_lambda_read.hpp"
#include "lemo/catalyst/expressions/datetime_expressions.hpp"
#include "lemo/catalyst/expressions/bitwise_expressions.hpp"
#include "lemo/catalyst/expressions/math_expressions.hpp"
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
#include <duckdb/main/connection.hpp>
#include "lemo/native_planning/catalyst_analyzer_read.hpp"
#include "lemo/native_planning/catalyst_query.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/in_subquery.hpp"
#include "lemo/catalyst/expressions/sub_expr_utils.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include "lemo/native_planning/catalyst_aggregate_window.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/range.hpp"
#include "lemo/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/arithmetic.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/string_expressions.hpp"
#include <typeinfo>
#include "lemo/catalyst/plans/logical/hive_table_relation.hpp"
#include "lemo/catalyst/plans/logical/view.hpp"
#include <unordered_set>
namespace lemo {
namespace {
namespace c = catalyst;
using LP = c::LogicalPlan::Ptr;
using Expr = c::Expression::Ptr;
using Attributes = c::LogicalPlan::Attributes;
template<class T, class Node> bool exact(const Node &node) { return typeid(node) == typeid(T); }
[[noreturn]] void unsupported(const std::string &feature, const char *file=__builtin_FILE(), int line=__builtin_LINE()) {
    lemo::diagnose_compilation("capability.refused",file,line,[&] { return feature; },[&] { throw c::UnsupportedAnalysisPath(feature); });
}
void require(bool value, const char *message, const char *file=__builtin_FILE(), int line=__builtin_LINE()) {
    if (value) return;
    lemo::diagnose_compilation("contract.refused",file,line,[&] { return std::string(message); },[&] { throw std::invalid_argument(message); });
}
void check_union(const c::Union &node) {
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
void check_coalesce(const c::Repartition &node) {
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
void check_composition_consumer(const LP &node) {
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
void check_attribute(const c::AttributeReference &attribute, const Attributes &visible) {
    bool found = false;
    for (const auto &candidate : visible) if (candidate->expr_id() == attribute.expr_id()) {
        found = true;
        require(candidate->data_type().EqualsIncludingCollation(attribute.data_type()) &&
            c::same_type_annotations(candidate->type_annotations(), attribute.type_annotations()) &&
            (!candidate->nullable() || attribute.nullable()),
            "native analysis attribute type/nullability differs from its input identity");
    }
    require(found, "native analysis attribute escapes its input scope");
}
struct SubqueryReadScope {
    Attributes outer;
    std::function<void(const LP &)> visit;
};
bool contains_planning_subquery(const Expr &expression) {
    return expression->exists([](const Expr &node) {
        auto access=c::CurrentAccess::get();
        return bool(access.cast<const c::SubqueryExpression<c::LogicalPlan>>(node)) ||
            bool(access.cast<const c::OuterReference>(node));
    });
}
void check_expression(const Expr &expression, const Attributes &visible, const CatalystExpressionCompiler &compiler, duckdb::Connection &connection, bool aggregate_scope = false, bool limit_bound_scope = false, bool column_offset_scope = false, SubqueryReadScope *subqueries = nullptr, const native_read_detail::LambdaReadScope *lambda_scope = nullptr, const std::vector<Expr> *nonnull_scope = nullptr) {
    require(bool(expression), "null native analysis expression");
    auto access=c::CurrentAccess::get();
    const auto compile_in_scope = [&](const Expr &value) {
        // A lambda body uses its own slots; only its enclosing complete HOF
        // may compile it against the real query inputs and lexical captures.
        if (!lambda_scope) (void)compiler.compile(value);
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
        require(subqueries,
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
        (void)native_aggregate_definition_identity(connection,*function);
        const bool intrinsic_filter = bool(restore_native_aggregate_function(connection,*function)->GetFilter());
        for (const auto &argument:function->children()) {
            check_expression(argument,visible,compiler,connection,false,false,false,subqueries,lambda_scope,nonnull_scope);
            if(contains_planning_subquery(argument))continue;
            const auto native = compiler.compile(argument);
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
        // These are the real permanent classes emitted by the PG/native adapter.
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
        // The native CASE owns lazy branch evaluation. Aggregate results and
        // subqueries compile after their existing lowering; Lambda bodies use
        // the enclosing higher-order expression's real lexical input scope.
        if (!contains_planning_subquery(expression) &&
                (!aggregate_scope || !c::AggregateExpression::contains_aggregate(*expression)))
            compile_in_scope(expression);
    } else if (exact<c::In>(*expression)) {
        const auto in = c::CurrentAccess::get().cast<const c::In>(expression);
        require(in->legacy_null_in_empty_behavior() == sql::internal::SQLConf::get()->legacy_null_in_empty_behavior(),
            "native read IN legacy mode differs from query SQLConf");
        require(in->binding_matches_input(), "native read IN requires its analyzed native binding");
        const auto rebound = compiler.bind_in(in);
        require(rebound->native_binding() == in->native_binding(),
            "native read IN binding differs from the actual backend");
        if (!contains_planning_subquery(in) &&
                (!aggregate_scope || !c::AggregateExpression::contains_aggregate(*in)))
            compile_in_scope(in);
    } else if (exact<c::InSet>(*expression)) {
        const auto in = c::CurrentAccess::get().cast<const c::InSet>(expression);
        require(in->legacy_null_in_empty_behavior() == sql::internal::SQLConf::get()->legacy_null_in_empty_behavior(),
            "native read InSet legacy mode differs from query SQLConf");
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
        // PG has already selected the target (including positional set
        // alignment). Qualify the actual native conversion rather than
        // imposing a second coercion policy here. Copied facts may survive
        // identity-only rewrites, but never a changed source/target/mode.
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
            comparison->right()->data_type()), "native analysis comparison is not bound to identical operand types");
        const auto rebound = compiler.bind_comparison(comparison);
        require(rebound->native_binding() && comparison->native_binding() &&
            *rebound->native_binding() == *comparison->native_binding(),
            "native analysis comparison binding differs from the actual backend");
    } else unsupported("native read analysis expression family is not yet supported: " + expression->node_name());
    // Validate descendants explicitly: a resolved parent must not hide a UDF,
    // object expression, subquery, Cast, or stale reference inside its children.
    for (const auto &child : expression->children()) check_expression(child, visible, compiler,connection,aggregate_scope,limit_bound_scope,column_offset_scope || exact<c::SortOrder>(*expression),subqueries,lambda_scope,nonnull_scope);
    require(expression->resolved(), "native analysis expression is unresolved");
    if (lambda_scope) require(!expression->check_input_data_types().is_failure(),
        "native read lambda body has invalid expression input types");
}
void check_window_group_limit(const c::WindowGroupLimit &node, duckdb::Connection &connection) {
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
}
void check_window(const c::Window &node, const LP &, duckdb::Connection &connection) {
    // WindowExecBase accepts the real child; distribution and ordering are
    // prepared later. Each child/consumer is independently admitted by visit.
    if (node.is_streaming() || node.window_expressions().empty())
        unsupported("native read Window requires bound ranking or basic aggregate expressions");
    const auto partition_input=[](const Expr &key) -> Expr {
        auto access=c::CurrentAccess::get();
        const auto known=access.cast<const c::KnownFloatingPointNormalized>(key);
        const auto normalized=known?access.cast<const c::NormalizeNaNAndZero>(known->child()):nullptr;
        if(normalized && normalized->binding_matches_input() &&
            access.cast<const c::AttributeReference>(normalized->child())) return normalized->child();
        return key;
    };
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
    const auto input=node.child()->output();
    std::unordered_set<c::ExprId,c::ExprIdHash> identities;
    for(const auto &attribute:input)
        if(!attribute || !exact<c::AttributeReference>(*attribute) || !identities.insert(attribute->expr_id()).second)
            unsupported("native read Window requires unique actual input/result ExprIds");
    for(const auto &named:node.window_expressions())
        if(!named || !identities.insert(named->expr_id()).second)
            unsupported("native read Window requires unique actual input/result ExprIds");
    CatalystExpressionCompiler compiler(connection,c::AttributeSeq(input));
    for(const auto &partition:node.partition_spec()) {
        if(!c::CurrentAccess::get().cast<const c::AttributeReference>(partition_input(partition)) ||
                !partition->resolved() || !partition->deterministic() || partition->throwable())
            unsupported("native Window requires direct or qualified normalized partition slots");
        check_expression(partition,input,compiler,connection);
    }
    for(const auto &order:node.order_spec()) check_expression(order,input,compiler,connection);
    bool matching_candidate=!candidate;
    for(const auto &named:node.window_expressions()) {
        const auto alias=c::CurrentAccess::get().cast<const c::Alias>(named);
        const auto expression=alias?c::CurrentAccess::get().cast<const c::WindowExpression>(alias->child()):execution::PlanningBorrow<const c::WindowExpression>{};
        if(!expression || expression->window_spec()->partition_spec().size()!=node.partition_spec().size())
            unsupported("native read Window requires named native expressions with the actual partition tuple");
        for(size_t i=0;i<node.partition_spec().size();++i)
            require(expression->window_spec()->partition_spec()[i]->fast_equals(*node.partition_spec()[i]) ||
                    expression->window_spec()->partition_spec()[i]->fast_equals(*partition_input(node.partition_spec()[i])),
                "native Window expression partition tuple differs from its actual node");
        const auto &orders=expression->window_spec()->order_spec();
        require(orders.size()==node.order_spec().size(),"native Window expression ORDER differs from its actual node");
        for(size_t i=0;i<orders.size();++i)
            require(orders[i]->fast_equals(*node.order_spec()[i]),"native Window expression ORDER differs from its actual node");
        if(const auto navigation=c::CurrentAccess::get().cast<const c::LeadLag>(expression->window_function())) {
            require(navigation->binding_matches_input() && !orders.empty() && !candidate,
                "native Lead/Lag requires its bound controls, complete input and actual ORDER");
            const auto current=bind_native_lead_lag(connection,navigation);
            require(current->definition()->equals(*navigation->definition()),"native Lead/Lag binding environment changed");
            for(const auto &argument:navigation->children())check_expression(argument,input,compiler,connection);
            const auto frame=expression->window_spec()->frame_specification();
            const auto specified=c::CurrentAccess::get().cast<const c::SpecifiedWindowFrame>(frame);
            require(c::CurrentAccess::get().cast<const c::UnspecifiedFrame>(frame) || (specified && navigation->accepts_frame(*specified)),
                "native Lead/Lag requires its default or exact fake offset frame");
            require(named->data_type().EqualsIncludingCollation(navigation->data_type()) && named->nullable()==navigation->nullable(),
                "native Lead/Lag output differs from its input/default contract");
            continue;
        }
        if(const auto runtime=c::CurrentAccess::get().cast<const c::BoundValueWindow>(expression->window_function())) {
            require(!candidate && runtime->function_name()!="ntile" && runtime->check_input_data_types().is_success(),
                "native value Window requires its complete input and typed runtime arguments");
            for(const auto &argument:runtime->children())check_expression(argument,input,compiler,connection);
            const auto frame=c::CurrentAccess::get().cast<const c::SpecifiedWindowFrame>(expression->window_spec()->frame_specification());
            require(frame && native_basic_window_frame_supported(*frame,!orders.empty()) &&
                named->data_type().EqualsIncludingCollation(runtime->data_type()) && named->nullable(),
                "native runtime value Window frame or output differs from its actual input");
            continue;
        }
        if(const auto nth=c::CurrentAccess::get().cast<const c::NthValue>(expression->window_function())) {
            require(nth->binding_matches_input() && !orders.empty(),
                "native Window NthValue requires its bound offset, input and actual ORDER");
            (void)restore_native_nth_value(connection,*nth);
            for(const auto &argument:nth->children())check_expression(argument,input,compiler,connection);
            const auto frame=expression->window_spec()->frame_specification();
            const bool unspecified=bool(c::CurrentAccess::get().cast<const c::UnspecifiedFrame>(frame));
            const auto specified=c::CurrentAccess::get().cast<const c::SpecifiedWindowFrame>(frame);
            require(unspecified || (specified && native_basic_window_frame_supported(*specified,!orders.empty())),
                "native Window NthValue requires its default or supported analyzed frame");
            if(candidate)require(specified && specified->exclusion()==c::WindowFrameExclusion::NoOthers && specified->frame_type()==c::RowFrame &&
                c::CurrentAccess::get().cast<const c::UnboundedPreceding>(specified->lower()) &&
                c::CurrentAccess::get().cast<const c::CurrentRow>(specified->upper()),
                "WindowGroupLimit can feed only expanding ROWS-prefix functions");
            require(named->data_type().EqualsIncludingCollation(nth->data_type()) && named->nullable(),
                "native Window NthValue output differs from its bound input");
            continue;
        }
        if(const auto aggregate=c::CurrentAccess::get().cast<const c::AggregateExpression>(expression->window_function())) {
            const auto native=qualify_native_basic_window_aggregate(*aggregate);
            for(const auto &argument:native->children())check_expression(argument,input,compiler,connection);
            if (const auto filter = aggregate->filter()) check_expression(*filter, input, compiler, connection);
            // Authenticate the real private aggregate owner/environment without
            // evaluating arguments or inventing a frame in this read callback.
            const auto restored=restore_native_aggregate_function(connection,*native);
            const auto last_policy=native_last_ignore_nulls(connection,*native);
            require(native->definition()->name()!="last" || last_policy.has_value(),
                "native Window Last requires its fixed builtin definition and NULL policy");
            require((!restored->GetFilter() || last_policy.has_value() || native_tuple_count(*native)) && !restored->IsDistinct() && !restored->GetOrderBys(),
                "native Window aggregate has an unsupported intrinsic modifier");
            const auto frame=expression->window_spec()->frame_specification();
            const bool unspecified=bool(c::CurrentAccess::get().cast<const c::UnspecifiedFrame>(frame));
            const auto specified=c::CurrentAccess::get().cast<const c::SpecifiedWindowFrame>(frame);
            require(unspecified || (specified && native_basic_window_frame_supported(*specified,!orders.empty())),
                "native Window aggregate requires its default or supported analyzed frame");
            if(candidate)require(specified && specified->exclusion()==c::WindowFrameExclusion::NoOthers && specified->frame_type()==c::RowFrame &&
                c::CurrentAccess::get().cast<const c::UnboundedPreceding>(specified->lower()) &&
                c::CurrentAccess::get().cast<const c::CurrentRow>(specified->upper()) && !orders.empty(),
                "WindowGroupLimit can feed only expanding ROWS-prefix functions");
            require(restored->GetReturnType().EqualsIncludingCollation(named->data_type()) &&
                named->nullable()==native->nullable(),"native Window aggregate output differs from its actual native definition");
            continue;
        }
        const auto function=c::CurrentAccess::get().cast<const c::RankingWindowFunction>(expression->window_function());
        if(!function || !function->binding_matches_input() || orders.empty())
            unsupported("native read Window requires an actual bound native ranking definition");
        if(candidate)require(!c::CurrentAccess::get().cast<const c::SizeBasedWindowFunction>(function),
            "WindowGroupLimit cannot truncate a partition-size ranking function");
        if(candidate)matching_candidate |= function->kind()==c::CurrentAccess::get().cast<const c::RankingWindowFunction>(candidate->rank_like_function())->kind() &&
            function->definition()->equals(*c::CurrentAccess::get().cast<const c::RankingWindowFunction>(candidate->rank_like_function())->definition());
        for(const auto &argument:function->children()) check_expression(argument,input,compiler,connection);
        // The same verifier runs before and after the original Analyzer.
        // Rebinding this zero-SQL-argument function authenticates its private
        // native provider/snapshot without altering the real LP or running rules.
        const auto rebound=bind_native_ranking_window(connection,function);
        require(rebound->definition()->equals(*function->definition()),
            "native Window ranking definition differs from its actual binding environment");
        const auto frame=expression->window_spec()->frame_specification();
        const bool unspecified=bool(c::CurrentAccess::get().cast<const c::UnspecifiedFrame>(frame));
        const auto specified=c::CurrentAccess::get().cast<const c::SpecifiedWindowFrame>(frame);
        if(!unspecified && (!specified || !function->accepts_frame(*specified)))
            throw std::invalid_argument("native Window ranking requires its default or actual required prefix frame, or a bound native RANK ROWS frame");
        if (specified && specified->native_rows_allow_empty()) {
            for (const auto &control : specified->value_boundary())
                check_expression(control,input,compiler,connection);
        }
        if(c::CurrentAccess::get().cast<const c::RankLike>(function) && !function->children().empty()) {
            require(function->children().size()==orders.size(),"native Window internal rank ORDER width differs");
            for(size_t i=0;i<orders.size();++i)
                require(function->children()[i]->fast_equals(*orders[i]->child()),
                    "native Window internal rank ORDER differs from its actual spec");
        }
        // ResolveWindowFrame/Order and CheckAnalysis retain authority over the
        // actual default frame/internal order. Optimizer/PP require the complete
        // actual analyzed expression and use the native full-spec compiler.
        require(rebound->data_type().EqualsIncludingCollation(named->data_type()) && named->nullable()==rebound->nullable(),
            "native Window output differs from its actual native definition");
    }
    require(matching_candidate,"native WindowGroupLimit has no matching ranking result in its Window");
}
void check_source(const execution::PlanningBorrow<const c::DataSourceV2Relation> &relation) {
    const auto source = c::CurrentAccess::get().cast<const NativeQueryTable>(relation->table());
    if (!source) unsupported("native read analysis requires an owned PG fixed-source table");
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
}
} // namespace
void validate_native_analyzer_read_plan(duckdb::Connection &connection, const LP &plan) {
    native_read_detail::ValidationTrace trace("analyzer");
    require(bool(plan), "null native read analysis input");
    SubqueryReadScope subqueries{{},{}};
    native_read_detail::CTEReadScope ctes;
    std::function<void(const LP &)> visit;
    visit = [&](const LP &node) {
    return lemo::diagnose_compilation("lp.analysis.validate",__FILE__,__LINE__,[&] { return lemo::compilation_node_summary(node); },[&]() -> void {
        require(bool(node), "null native read analysis node");
        if (ctes.visit(node, true, visit, [](bool valid, const char *message) { require(valid, message); })) return;
        if (const auto identifier = c::CurrentAccess::get().cast<const c::PlanWithUnresolvedIdentifier>(node)) {
            const auto expression = identifier->identifier_expr();
            require(identifier->children_resolved() && expression->resolved() && expression->foldable() &&
                expression->deterministic() && expression->references().empty() &&
                expression->data_type().id() == duckdb::LogicalTypeId::VARCHAR &&
                !contains_planning_subquery(expression),
                "native IDENTIFIER requires resolved children and a constant string without references or subqueries");
            for (const auto &child : identifier->children()) visit(child);
            const Attributes visible;
            CatalystExpressionCompiler compiler(connection, c::AttributeSeq(visible));
            check_expression(expression, visible, compiler, connection);
            (void)compiler.compile(expression);
            return;
        }
        check_composition_consumer(node);
        if (c::CurrentAccess::get().cast<const c::LogicalQueryStage>(node))
            unsupported("native read LogicalQueryStage requires its qualified AQE replanning and physical-plan lifecycle scope");
        if(const auto lateral=c::CurrentAccess::get().cast<const c::LateralJoin>(node)) {
            require(lateral->resolved() && lateral->duplicate_resolved() && lateral->right()->join_cond().empty(),
                "native LateralJoin requires resolved independent outputs and no pending right join conditions");
            visit(lateral->left());
            const auto saved=subqueries.outer;
            const auto left=lateral->left()->output();
            subqueries.outer.insert(subqueries.outer.end(),left.begin(),left.end());
            const auto expected=native_read_detail::lateral_captures(lateral->right()->plan(),subqueries.outer,left);
            require(c::ExpressionSet(expected)==c::ExpressionSet(lateral->right()->outer_attrs()),
                "native LateralJoin capture metadata differs from its actual external references");
            try { visit(lateral->right()->plan()); }
            catch(...) {subqueries.outer=saved;throw;}
            subqueries.outer=saved;
            if(lateral->condition()) {
                auto visible=left;const auto right=lateral->right()->plan()->output();visible.insert(visible.end(),right.begin(),right.end());
                CatalystExpressionCompiler compiler(connection,c::AttributeSeq(visible));
                require((*lateral->condition())->data_type()==duckdb::LogicalType::BOOLEAN,"native LateralJoin requires a BOOLEAN condition");
                check_expression(*lateral->condition(),visible,compiler,connection,false,false,false,&subqueries);
                if(!contains_planning_subquery(*lateral->condition()))(void)compiler.compile(*lateral->condition());
            }
            return;
        }
        if (const auto generate = c::CurrentAccess::get().cast<const c::Generate>(node)) {
            const auto generator = generate->generator();
            auto access = c::CurrentAccess::get();
            const auto stack = access.cast<const c::Stack>(generator);
            const bool collection = access.cast<const c::Explode>(generator) ||
                access.cast<const c::PosExplode>(generator) || access.cast<const c::Inline>(generator);
            if (stack || collection) {
                visit(generate->child());
                const auto visible = generate->child()->output();
                CatalystExpressionCompiler compiler(connection, c::AttributeSeq(visible));
                require(generator->children_resolved() && generator->deterministic(),
                    "native read built-in Generate requires resolved deterministic arguments");
                if (collection)
                    require(generator->resolved(), "native read collection Generate requires its actual collection input type");
                for (const auto &argument : generator->children()) {
                    check_expression(argument, visible, compiler, connection, false, false, false, &subqueries);
                    require(!contains_planning_subquery(argument), "native read built-in Generate subquery arguments are not qualified");
                    (void)compiler.compile(argument);
                }
                // For Stack, the input proof admits an unbound descriptor.
                // Fixed-point StackCoercion and CheckAnalysis own its binding,
                // NULL types and diagnostics; this verifier never rewrites it.
                // A stored fact, however, must agree with this query backend.
                if (stack && stack->binding_matches_input()) {
                    const auto value = compiler.evaluate_constant(stack->children()[0]);
                    require(value.type() == duckdb::LogicalType::INTEGER &&
                        (value.IsNull() ? 0 : value.GetValue<int32_t>()) == stack->num_rows(),
                        "native read Stack row-count binding differs from its actual backend");
                }
                if (generate->resolved()) {
                    const auto fields = generator->element_schema_annotations()->fields();
                    const auto output = generate->generator_output();
                    std::unordered_set<c::ExprId, c::ExprIdHash> ids;
                    for (const auto &attribute : visible) ids.insert(attribute->expr_id());
                    for (size_t i = 0; i < fields.size(); ++i) {
                        require(output[i]->data_type().EqualsIncludingCollation(fields[i].data_type) &&
                            c::same_type_annotations(output[i]->type_annotations(), fields[i].type_annotations) &&
                            output[i]->nullable() == fields[i].nullable,
                            "native read built-in Generate output differs from its actual schema");
                        require(ids.insert(output[i]->expr_id()).second,
                            "native read built-in Generate requires fresh unique generated ExprIds");
                    }
                }
                return;
            }
        }
        if (const auto generate=c::CurrentAccess::get().cast<const c::Generate>(node);
                generate && catalyst_ingress_detail::is_integer_series_generator(*generate->generator())) {
            catalyst_ingress_detail::qualify_integer_series_generate(connection,*generate);
            visit(generate->child());
            const auto visible=generate->child()->output();
            CatalystExpressionCompiler compiler(connection,c::AttributeSeq(visible));
            for(const auto &argument:generate->generator()->children()) {
                check_expression(argument,visible,compiler,connection,false,false,false,&subqueries);
                if(!contains_planning_subquery(argument))(void)compiler.compile(argument);
            }
            return; // Generator output is produced here, never an input reference.
        }
        if (const auto expand = c::CurrentAccess::get().cast<const c::Expand>(node)) {
            if (expand->projections().empty())
                unsupported("native read Expand requires at least one projection");
            // The real child is independently admitted. Expand consumes its
            // complete per-partition output; source family and whole-query
            // ancestry are not evidence of that input domain.
            visit(expand->child());
            const auto visible = expand->child()->output();
            const auto output = expand->output();
            CatalystExpressionCompiler compiler(connection, c::AttributeSeq(visible));
            for (const auto &projection : expand->projections()) {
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
            return; // Declared output attributes are not references to seed columns.
        }
        if (const auto candidate=c::CurrentAccess::get().cast<const c::WindowGroupLimit>(node)) {
            check_window_group_limit(*candidate,connection);
            visit(candidate->child());return;
        }
        if (const auto window=c::CurrentAccess::get().cast<const c::Window>(node)) {
            check_window(*window,plan,connection);
            visit(window->child());
            return; // Window owns its native window verifier, never scalar/aggregate buffers.
        }
        if (const auto distinct=c::CurrentAccess::get().cast<const c::Distinct>(node)) {
            visit(distinct->child());
            if (!native_direct_grouping_key_attributes(connection, distinct->child()->output()))
                unsupported("native read DISTINCT requires its qualified direct scalar grouping tuple");
            return; // Structural analysis only; the source optimizer owns lowering.
        }
        const auto intersect=c::CurrentAccess::get().cast<const c::Intersect>(node);
        const auto except=c::CurrentAccess::get().cast<const c::Except>(node);
        if (intersect || except) {
            for (const auto &child:node->children()) visit(child);
            require(node->resolved() && !node->is_streaming(),
                "native read set operation requires aligned, separate bound input occurrences");
            for (const auto &child : node->children()) {
                const auto keys = child->output();
                if (!native_direct_grouping_key_attributes(connection, keys))
                    unsupported("native read set operation requires qualified actual result keys");
            }
            return; // Replace Operators owns NULL-safe joins or ALL count/replication lowering.
        }
        if (exact<c::Union>(*node)) {
            const auto union_node=c::CurrentAccess::get().cast<const c::Union>(node);
            check_union(*union_node);
            for(const auto &child:node->children())visit(child);
            return; // Union declares positional outputs, not merged input references.
        }
        if (exact<c::DataSourceV2Relation>(*node)) {
            check_source(c::CurrentAccess::get().cast<const c::DataSourceV2Relation>(node));
            // Leaf expressions declare output slots. They are not references to
            // an empty input scope and must not be compiled as executable input.
            return;
        }
        if (exact<c::LocalRelation>(*node)) {
            const auto local=c::CurrentAccess::get().cast<const c::LocalRelation>(node);
            require(!local->is_streaming() && !local->get_stream(),"native read LocalRelation has a streaming source");
            const auto output=local->output();
            for(const auto &attribute:output)
                require(attribute && exact<c::AttributeReference>(*attribute),"LocalRelation output is not an AttributeReference");
            if(local->data()) {
                // The semantic owner recognizes its actual native buffers.
                // Qualification reads descriptions, never decodes/evaluates rows.
                const auto data=native_local_relation_data(*local->data());
                require(data->types().size()==output.size() && data->row_count()==local->data()->row_count(),
                    "native LocalRelation data layout/count mismatch");
                for(size_t i=0;i<output.size();++i)
                    require(data->types()[i].EqualsIncludingCollation(output[i]->data_type()),
                        "native LocalRelation data type differs from output declaration");
            }
            return; // These expressions declare leaf slots, not input references.
        }
        if (exact<c::Range>(*node)) {
            const auto range=c::CurrentAccess::get().cast<const c::Range>(node);
            require(!range->is_streaming(),"native read Range requires a batch leaf");
            const auto output=range->output();
            require(node->children().empty() && output.size()==1 && output[0] && exact<c::AttributeReference>(*output[0]) &&
                output[0]->resolved() && output[0]->data_type()==duckdb::LogicalType::BIGINT,
                "native read Range requires one resolved BIGINT AttributeReference");
            const auto annotations=output[0]->type_annotations();
            require(!annotations || (annotations->data_type()==duckdb::LogicalType::BIGINT && annotations->fields().empty() &&
                annotations->children().empty() && !annotations->contains_null()),"native read Range output annotations are not qualified");
            return; // Real leaf fields are not input-scope expression references.
        }
        if (exact<c::OneRowRelation>(*node)) {
            require(node->children().empty() && node->output().empty(), "OneRowRelation must have its original empty layout");
            return;
        }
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
        if (exact<c::AppendColumnsWithObject>(*node))
            unsupported("native read AppendColumnsWithObject requires a qualified native object-append physical consumer");
        if (exact<c::AppendColumns>(*node))
            unsupported("native read AppendColumns requires a qualified object-append physical consumer");
        if (exact<c::TypedFilter>(*node))
            unsupported("native read TypedFilter requires qualified object-filter lowering and a physical consumer");
        if (exact<c::SerializeFromObject>(*node))
            unsupported("native read SerializeFromObject requires a qualified native object serializer physical consumer");
        if (exact<c::DeserializeToObject>(*node))
            unsupported("native read DeserializeToObject requires a qualified native expression/RDD physical consumer");
        if (exact<c::HiveTableRelation>(*node))
            unsupported("native read HiveTableRelation requires a qualified Hive scan physical consumer");
        if (const auto view = c::CurrentAccess::get().cast<const c::View>(node)) {
            if (view->is_temp_view() || view->desc().table_type != c::CatalogTableType::VIEW || !view->resolved())
                unsupported("native read requires a resolved persistent View");
            visit(view->child());
            return;
        }
        if (const auto sample = c::CurrentAccess::get().cast<const c::Sample>(node)) {
            require(!sample->with_replacement() && sample->lower_bound() == 0 &&
                std::isfinite(sample->upper_bound()) && sample->upper_bound() >= 0 && sample->upper_bound() <= 1 &&
                sample->seed() >= 0, "native read Sample requires its qualified Bernoulli parameters");
            auto input = sample->child();
            while (exact<c::Project>(*input) || exact<c::Filter>(*input) || exact<c::SubqueryAlias>(*input)) {
                for (const auto &expression : input->expressions())
                    require(expression && expression->deterministic(), "Sample input requires deterministic P/F");
                input = input->children()[0];
            }
            require(exact<c::DataSourceV2Relation>(*input) || exact<c::DataSourceV2ScanRelation>(*input),
                "Sample currently requires fixed scan/PF input");
            visit(sample->child()); return;
        }
        // Execution-owned command traits cannot be imported into ingress.
        // Their existing Catalyst Command base supplies the conservative gate.
        if (c::CurrentAccess::get().cast<const c::Command>(node))
            unsupported("native read logical node family Command requires a qualified command physical consumer");
        if (!(exact<c::Project>(*node) || exact<c::Filter>(*node) || exact<c::SubqueryAlias>(*node) || exact<c::Sort>(*node) || exact<c::LocalLimit>(*node) || exact<c::GlobalLimit>(*node) || exact<c::Offset>(*node) || exact<c::Aggregate>(*node) || exact<c::CollectMetrics>(*node) || exact<c::Repartition>(*node) || exact<c::RepartitionByExpression>(*node) || exact<c::RebalancePartitions>(*node) || exact<c::Join>(*node)))
            unsupported("native read analysis logical node family is not yet supported: " + node->node_name());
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
        for (const auto &child : node->children()) visit(child);
        if (const auto repartition = c::CurrentAccess::get().cast<const c::RepartitionOperation>(node)) {
            const auto output = repartition->output(), input = repartition->child()->output();
            require(output.size() == input.size(), "native read Repartition changed its child output width");
            for (size_t i = 0; i < output.size(); ++i)
                require(output[i] && input[i] && output[i]->fast_equals(*input[i]),
                    "native read Repartition changed its child output attributes");
        }
        Attributes visible;
        for (const auto &child : node->children()) {
            const auto fields = child->output();
            visible.insert(visible.end(), fields.begin(), fields.end());
        }
        if (const auto join = c::CurrentAccess::get().cast<const c::Join>(node)) {
            require(bool(join->join_type()), "null native read Join type");
            const auto &kind = *join->join_type();
            // Semi/anti joins already have their source output, selection and
            // native Hash/SMJ/Broadcast consumers. ON still reads both child
            // scopes; only the Join's public output is restricted to the left.
            if (!(exact<c::Inner>(kind) || exact<c::Cross>(kind) || exact<c::LeftOuter>(kind) || exact<c::RightOuter>(kind) || exact<c::FullOuter>(kind) ||
                    exact<c::LeftSemi>(kind) || exact<c::LeftAnti>(kind)))
                unsupported("native read analysis Join kind is not yet supported; source admission requires ordinary Inner/Cross/LeftOuter/RightOuter/FullOuter/LeftSemi/LeftAnti, with Natural/Using lowered by analysis");
        }
        CatalystExpressionCompiler compiler(connection, c::AttributeSeq(visible));
        const auto aggregate=c::CurrentAccess::get().cast<const c::Aggregate>(node);
        const bool aggregate_scope = bool(aggregate) || exact<c::CollectMetrics>(*node);

        if (aggregate) {
            require(!aggregate->hint(), "native AggregateHint requires a qualified physical consumer");
            for (const auto &key : aggregate->grouping_expressions()) {
                require(key && key->deterministic(), "native Aggregate requires deterministic grouping expressions");
                check_expression(key,visible,compiler,connection);
                (void)compiler.compile(key);
            }
            // A grouping-only inner Aggregate is the deduplication stage of
            // RewriteDistinctAggregates. Native key and distribution proofs
            // are issued against its real physical producer, not a COUNT shape.
            bool functions = false, independent = true;
            for (const auto &result : aggregate->aggregate_expressions()) {
                functions |= c::AggregateExpression::contains_aggregate(*result);
                independent &= result->references().empty();
            }
            require(!aggregate->grouping_expressions().empty() || functions || independent,
                "native global Aggregate result escapes its aggregate scope");
        }
        if (const auto filter = c::CurrentAccess::get().cast<const c::Filter>(node);
                filter && filter->condition()->data_type() != duckdb::LogicalType::BOOLEAN)
            c::CheckAnalysis::fail_non_boolean_filter(*filter);
        for (const auto &expression : node->expressions()) {
            const bool slice=exact<c::LocalLimit>(*node) || exact<c::GlobalLimit>(*node) || exact<c::Offset>(*node);
            if(slice && expression->data_type()==duckdb::LogicalType::BIGINT) {
                require(!expression->type_annotations() && expression->references().empty() && !expression->exists([](const Expr &part) {
                    auto access=c::CurrentAccess::get();
                    if(access.cast<const c::OuterReference>(part) || access.cast<const c::AggregateExpression>(part) || access.cast<const c::WindowExpression>(part))return true;
                    const auto subquery=access.cast<const c::SubqueryExpression<c::LogicalPlan>>(part);
                    return subquery && !subquery->outer_attrs().empty();
                }),"native slice count cannot capture an input or outer field");
            }
            const auto alias=c::CurrentAccess::get().cast<const c::Alias>(expression);
            const bool projected_offset=exact<c::Project>(*node) && alias && c::is_bound_bigint_column_offset(*alias->child());
            check_expression(expression, visible, compiler,connection,aggregate_scope,
                exact<c::LocalLimit>(*node) || exact<c::GlobalLimit>(*node) || exact<c::Offset>(*node),
                projected_offset || exact<c::Filter>(*node),&subqueries);
            if (contains_planning_subquery(expression)) continue;
            if (aggregate_scope && c::AggregateExpression::contains_aggregate(*expression)) continue;
            // Expression binding only. The native compiler checks exact column
            // identities/positions and original native facts; no rows are read.
            if (const auto order=c::CurrentAccess::get().cast<const c::SortOrder>(expression))
                (void)compiler.compile_order(*order);
            else (void)compiler.compile(expression);
        }
        // Join NULL extension is owned by the original Join and CheckAnalysis;
        // visible above deliberately uses pre-Join children for ON conditions.

    });
};
    subqueries.visit=visit;
    visit(plan);
}
} // namespace lemo
