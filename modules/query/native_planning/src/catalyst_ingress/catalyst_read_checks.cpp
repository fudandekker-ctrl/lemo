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
} // namespace

void ReadChecks::unsupported(const std::string &feature, const char *file, int line) const {
    lemo::diagnose_compilation("capability.refused", file, line, [&] { return feature; }, [&] {
        if (stage_ == Stage::Analysis) throw c::UnsupportedAnalysisPath(feature);
        throw c::UnsupportedOptimizerPath(feature);
    });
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
        const LambdaReadScope *lambda_scope, const std::vector<Expr> *nonnull_scope) const {
    const bool optimizing = stage_ == Stage::Optimization;
    require(bool(expression), optimizing ? "null native optimizer expression" : "null native analysis expression");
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
