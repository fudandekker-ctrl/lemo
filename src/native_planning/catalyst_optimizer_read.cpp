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
#include "lemo/native_planning/catalyst_optimizer_read.hpp"
#include "lemo/native_planning/fixed_scan.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/native_planning/catalyst_query.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_optimizer_primitives.hpp"
#include "lemo/native_planning/catalyst_ranking_window.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/range.hpp"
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
#include <unordered_set>
namespace lemo {
namespace {
namespace c = catalyst;
using LP = c::LogicalPlan::Ptr;
using Expr = c::Expression::Ptr;
using Attributes = c::LogicalPlan::Attributes;
template<class T, class Node> bool exact(const Node &node) { return typeid(node) == typeid(T); }
[[noreturn]] void unsupported(const char *feature) { throw c::UnsupportedOptimizerPath(feature); }
void require(bool value, const char *message) { if (!value) throw std::invalid_argument(message); }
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
bool has_expand_input(LP input) {
    while ((exact<c::Project>(*input) || exact<c::Filter>(*input) || exact<c::SubqueryAlias>(*input) ||
            exact<c::Sort>(*input) || exact<c::LocalLimit>(*input) || exact<c::GlobalLimit>(*input) ||
            exact<c::Offset>(*input)) && input->children().size() == 1)
        input = input->children()[0];
    return exact<c::Expand>(*input);
}
void check_expand_aggregate(const c::Aggregate &aggregate) {
    if (!has_expand_input(aggregate.child())) return;
    size_t calls = 0;
    for (const auto &result : aggregate.aggregate_expressions()) result->foreach([&](const Expr &value) {
        if (const auto call = c::CurrentAccess::get().cast<const c::AggregateExpression>(value)) {
            ++calls;
            const auto function = call->aggregate_function();
            if (call->is_distinct() || call->filter() || native_count_role(*function) == NativeCountRole::None ||
                    (!function->children().empty() && (function->children().size() != 1 ||
                        !c::CurrentAccess::get().cast<const c::AttributeReference>(function->children()[0]))))
                unsupported("Expand aggregation retains ordinary native COUNT(*)/COUNT(column) only");
        }
    });
    if (!calls) unsupported("Expand aggregate requires ordinary COUNT functions");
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
            "native optimizer attribute type/nullability differs from its input identity");
    }
    require(found, "native optimizer attribute escapes its input scope");
}
void check_expression(const Expr &expression, const Attributes &visible, const CatalystExpressionCompiler &compiler, duckdb::Connection &connection, bool aggregate_scope = false, bool limit_bound_scope = false, bool column_offset_scope = false, bool mixed_distinct_scope = false) {
    require(bool(expression), "null native optimizer expression");
    if (const auto aggregate=c::CurrentAccess::get().cast<const c::AggregateExpression>(expression)) {
        const auto function=c::CurrentAccess::get().cast<const c::NativeAggregateFunction>(aggregate->aggregate_function());
        if (!aggregate_scope || aggregate->mode()!=c::AggregateMode::Complete ||
                !function || (function->order_dependent() && !mixed_distinct_scope))
            unsupported("native read Aggregate requires ordinary order-independent bound native functions");
        if (aggregate->is_distinct()) {
            const auto args = function->children();
            require(!aggregate->filter() && native_count_role(*function) == NativeCountRole::Arguments && args.size() == 1 &&
                exact<c::AttributeReference>(*args[0]) && !args[0]->data_type().HasAlias() && !args[0]->type_annotations() &&
                (args[0]->data_type() == duckdb::LogicalType::INTEGER || args[0]->data_type() == duckdb::LogicalType::BIGINT),
                "native DISTINCT requires one actual INTEGER/BIGINT COUNT column");
        }
        // The semantic owner proves the real private definition and environment.
        // This foundation does not depend on Task/Shuffle storage adapters.
        (void)native_aggregate_definition_identity(connection,*function);
        for (const auto &argument:function->children()) {
            check_expression(argument,visible,compiler,connection,false);
            (void)compiler.compile(argument);
        }
        if (aggregate->filter()) {
            check_expression(*aggregate->filter(),visible,compiler,connection,false);
            require((*aggregate->filter())->data_type().id()==duckdb::LogicalTypeId::BOOLEAN,
                "native aggregate FILTER must have its actual Boolean type");
            (void)compiler.compile(*aggregate->filter());
        }
        require(expression->resolved() && !expression->check_input_data_types().is_failure(),
            "native aggregate expression has stale binding/input types");
        return;
    }
    if (exact<c::AttributeReference>(*expression)) {
        check_attribute(static_cast<const c::AttributeReference &>(*expression), visible);
    } else if ((mixed_distinct_scope && exact<c::Coalesce>(*expression)) || exact<c::Alias>(*expression) || exact<c::Literal>(*expression) || exact<c::And>(*expression) ||
        exact<c::Or>(*expression) || exact<c::Not>(*expression) || exact<c::If>(*expression) || exact<c::IsNull>(*expression) || exact<c::IsNotNull>(*expression)) {
        // Permanent PG/native inputs plus the real optimizer boolean closure.
    } else if (exact<c::In>(*expression)) {
        const auto in = c::CurrentAccess::get().cast<const c::In>(expression);
        require(in->legacy_null_in_empty_behavior() == sql::internal::SQLConf::get()->legacy_null_in_empty_behavior(),
            "native read IN legacy mode differs from query SQLConf");
        require(in->binding_matches_input(), "native read IN requires its analyzed native binding");
        const auto rebound = compiler.bind_in(in);
        require(rebound->native_binding() == in->native_binding(),
            "native read IN binding differs from the actual backend");
        (void)compiler.compile(in);
    } else if (exact<c::InSet>(*expression)) {
        const auto in = c::CurrentAccess::get().cast<const c::InSet>(expression);
        require(in->legacy_null_in_empty_behavior() == sql::internal::SQLConf::get()->legacy_null_in_empty_behavior(),
            "native read InSet legacy mode differs from query SQLConf");
        require(in->binding_matches_input(), "native read InSet requires its analyzed native binding");
        const auto rebound = compiler.bind_in_set(in);
        require(rebound->native_binding() == in->native_binding(),
            "native read InSet binding differs from the actual backend");
        (void)compiler.compile(in);
    } else if (exact<c::Like>(*expression)) {
        const auto like = c::CurrentAccess::get().cast<const c::Like>(expression);
        require(like->binding_matches_input(), "native read Like requires its analyzed native definition");
        (void)compiler.compile(like);
    } else if (exact<c::LikeAll>(*expression) || exact<c::NotLikeAll>(*expression) ||
            exact<c::LikeAny>(*expression) || exact<c::NotLikeAny>(*expression)) {
        const auto multi = c::CurrentAccess::get().cast<const c::MultiLikeBase>(expression);
        require(multi->binding_matches_input(), "native read MultiLike requires its analyzed native definition");
        (void)compiler.compile(multi);
    } else if (exact<c::StartsWith>(*expression) || exact<c::EndsWith>(*expression) || exact<c::Contains>(*expression)) {
        const auto predicate = c::CurrentAccess::get().cast<const c::StringPredicate>(expression);
        require(predicate->binding_matches_input(), "native read string predicate requires its analyzed native definition");
        (void)compiler.compile(predicate);
    } else if (exact<c::Length>(*expression)) {
        const auto length = c::CurrentAccess::get().cast<const c::Length>(expression);
        require(length->binding_matches_input(), "native read Length requires its analyzed native definition");
        (void)compiler.compile(length);
    } else if (exact<c::Concat>(*expression)) {
        const auto concat = c::CurrentAccess::get().cast<const c::Concat>(expression);
        require(concat->binding_matches_input(), "native read Concat requires its analyzed native definition");
        // Restore verifies private provider/kernel/environment identity; the
        // recursive visitor below independently admits every actual argument.
        (void)compiler.compile(concat);
    } else if (exact<c::Upper>(*expression) || exact<c::Lower>(*expression)) {
        const auto conversion = c::CurrentAccess::get().cast<const c::CaseConversionExpression>(expression);
        require(conversion->binding_matches_input(), "native read case conversion requires its analyzed native definition");
        // Compilation verifies the private provider and its current native
        // snapshot. Names or copied public properties alone cannot qualify it.
        (void)compiler.compile(conversion);
    } else if (exact<c::Cast>(*expression)) {
        const auto cast = c::CurrentAccess::get().cast<const c::Cast>(expression);
        // Admission validates the actual native conversion, independently of
        // whether SimplifyCasts can remove it. Narrowing/TRY and unchanged
        // collection casts remain legal when the optional rule is excluded.
        require(cast->binding_matches_input(), "native read Cast requires its analyzed native binding");
        const auto rebound = compiler.bind_cast(cast);
        require(rebound->native_binding() && cast->native_binding() &&
            *rebound->native_binding() == *cast->native_binding(), "native read Cast binding changed");
        (void)compiler.compile(cast);
    } else if (limit_bound_scope && exact<c::Add>(*expression)) {
        const auto add=c::CurrentAccess::get().cast<const c::Add>(expression);
        require(add->binding_matches_input() && add->data_type()==duckdb::LogicalType::INTEGER,
            "native Limit/Offset Add requires its bound INTEGER native definition");
    } else if (column_offset_scope && c::is_bound_bigint_column_offset(*expression)) {
        (void)restore_native_binary_arithmetic(connection, static_cast<const c::BinaryArithmetic &>(*expression));
    } else if (exact<c::JsonToStructs>(*expression) || exact<c::StructsToJson>(*expression)) {
        const auto parser = c::CurrentAccess::get().cast<const c::FormatExpression>(expression);
        require(parser->binding_matches_input(), "native read JSON parser requires its bound input/schema");
        (void)restore_native_format_expression(connection, *parser);
    } else if (exact<c::GetStructField>(*expression) || exact<c::GetArrayStructFields>(*expression) ||
            exact<c::CreateNamedStruct>(*expression) || exact<c::Coalesce>(*expression)) {
        // Native JSON schema rewrites retain these original expression nodes.
        // The compiler validates real field ordinals/types and struct binding;
        // descendants still undergo the read-domain checks below.
        (void)compiler.compile(expression);
    } else if (exact<c::UnscaledValue>(*expression)) {
        const auto unscaled = c::CurrentAccess::get().cast<const c::UnscaledValue>(expression);
        const auto type = unscaled->child()->data_type();
        require(unscaled->binding_matches_input() && !type.HasAlias() &&
            type.id() == duckdb::LogicalTypeId::DECIMAL && duckdb::DecimalType::GetWidth(type) <= 8 &&
            !unscaled->child()->type_annotations(), "native read UnscaledValue requires its qualified small decimal input");
        (void)restore_native_unscaled_value(connection, *unscaled);
    } else if (exact<c::MakeDecimal>(*expression)) {
        const auto decimal = c::CurrentAccess::get().cast<const c::MakeDecimal>(expression);
        require(decimal->binding_matches_input() && decimal->precision() == 38 && !decimal->null_on_overflow() &&
            decimal->child()->data_type() == duckdb::LogicalType::HUGEINT && !decimal->child()->type_annotations(),
            "native read MakeDecimal requires checked native decimal SUM finalization");
        (void)restore_native_make_decimal(connection, *decimal);
    } else if (exact<c::SortOrder>(*expression)) {
        const auto order=c::CurrentAccess::get().cast<const c::SortOrder>(expression);
        if ((!exact<c::AttributeReference>(*order->child()) && !c::is_bound_bigint_column_offset(*order->child())) || !order->same_order_expressions().empty())
            unsupported("native read Sort requires direct attributes or bound BIGINT column offsets");
        const auto rebound=compiler.bind_order(order);
        require(order->binding_matches_input() && rebound->native_binding() &&
            *rebound->native_binding()==*order->native_binding(),
            "native read Sort ordering binding differs from its actual backend");
    } else if (exact<c::EqualTo>(*expression) || exact<c::EqualNullSafe>(*expression) || exact<c::LessThan>(*expression) ||
        exact<c::LessThanOrEqual>(*expression) || exact<c::GreaterThan>(*expression) ||
        exact<c::GreaterThanOrEqual>(*expression)) {
        const auto comparison = c::CurrentAccess::get().cast<const c::BinaryComparison>(expression);
        require(comparison->binding_matches_input() && comparison->left()->data_type().EqualsIncludingCollation(
            comparison->right()->data_type()), "native optimizer comparison is not bound to identical operand types");
        const auto rebound = compiler.bind_comparison(comparison);
        require(rebound->native_binding() && comparison->native_binding() &&
            *rebound->native_binding() == *comparison->native_binding(),
            "native optimizer comparison binding differs from the actual backend");
    } else unsupported("native read optimizer expression family is not yet supported");
    // Validate descendants explicitly: a resolved parent must not hide a UDF,
    // object expression, subquery, Cast, or stale reference inside its children.
    for (const auto &child : expression->children()) check_expression(child, visible, compiler,connection,aggregate_scope,limit_bound_scope,column_offset_scope || exact<c::SortOrder>(*expression),mixed_distinct_scope);
    require(expression->resolved(), "native optimizer expression is unresolved");
    require(!expression->check_input_data_types().is_failure(), "native optimizer expression input type mismatch");
}
void check_window_group_limit(const c::WindowGroupLimit &node, duckdb::Connection &connection) {
    auto access=c::CurrentAccess::get();
    const auto function=access.cast<const c::RankingWindowFunction>(node.rank_like_function());
    require(!node.is_streaming() && node.limit()>0 && node.limit()<=1000 && node.partition_spec().size()==1 &&
        !node.order_spec().empty() && function && function->kind()==c::RankingWindowKind::RowNumber &&
        function->binding_matches_input() && function->data_type()==duckdb::LogicalType::BIGINT && !function->nullable(),
        "native WindowGroupLimit requires single-key bound ROW_NUMBER and N in [1,1000]");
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
void check_window(const c::Window &node, const LP &root, duckdb::Connection &connection, c::OptimizerReadPhase phase) {
    auto consumer=root;
    // Follow only the actual unary, row-local consumers. The ordinary visitor
    // independently checks every expression against its immediate child scope.
    while ((consumer ? &*consumer : nullptr)!=&node) {
        if (exact<c::SubqueryAlias>(*consumer) && phase==c::OptimizerReadPhase::Before) {
            require(consumer->children().size()==1,"native Window qualifier has invalid unary arity");
            consumer=consumer->children()[0];
            continue;
        }
        if (!(exact<c::Project>(*consumer) || exact<c::Filter>(*consumer)))
            unsupported("native Window requires actual Project/Filter consumers");
        for (const auto &expression:consumer->expressions())
            if (!expression || !expression->deterministic())
                unsupported("native Window requires deterministic Project/Filter consumers");
        require(consumer->children().size()==1,"native Window consumer has invalid unary arity");
        consumer=consumer->children()[0];
    }
    if (node.is_streaming() || node.window_expressions().empty() || node.order_spec().empty())
        unsupported("native read Window requires its bound-ranking domain");
    const bool partitioned=!node.partition_spec().empty();
    auto leaf=node.child();
    const auto candidate=c::CurrentAccess::get().cast<const c::WindowGroupLimit>(leaf);
    if(candidate) {
        check_window_group_limit(*candidate,connection);
        require(node.partition_spec().size()==1 && candidate->partition_spec()[0]->fast_equals(*node.partition_spec()[0]) &&
            candidate->order_spec().size()==node.order_spec().size(),"native WindowGroupLimit differs from its Window specification");
        for(size_t i=0;i<node.order_spec().size();++i)
            require(candidate->order_spec()[i]->fast_equals(*node.order_spec()[i]),"native WindowGroupLimit ORDER differs from Window");
        leaf=candidate->child();
    }
    const auto hash_input=[&](const LP &input) {
        const auto hash=c::CurrentAccess::get().cast<const c::RepartitionByExpression>(input);
        require(hash && hash->shuffle() && hash->num_partitions()>0 &&
            bool(c::CurrentAccess::get().cast<const c::HashPartitioning>(hash->partitioning())) &&
            hash->partition_expressions().size()==node.partition_spec().size(),
            "native Window explicit partitioned input requires its actual Hash tuple");
        for(size_t i=0;i<node.partition_spec().size();++i)
            require(hash->partition_expressions()[i]->fast_equals(*node.partition_spec()[i]),
                "native Window explicit Hash input differs from its actual partition tuple");
        return hash;
    };
    if (const auto sort=c::CurrentAccess::get().cast<const c::Sort>(leaf)) {
        if(sort->global()) unsupported("native read Window input requires a local Sort");
        leaf=sort->child();
        if(partitioned) (void)hash_input(leaf);
        else {
            const auto single=c::CurrentAccess::get().cast<const c::Repartition>(leaf);
            if(!single || !single->shuffle() || single->num_partitions()!=1)
                unsupported("native read Window explicit input Sort requires its actual count-one Shuffle");
        }
    }
    if (const auto shuffle=c::CurrentAccess::get().cast<const c::Repartition>(leaf)) {
        if(partitioned || !shuffle->shuffle() || shuffle->num_partitions()!=1)
            unsupported("native read Window input requires its actual count-one Shuffle");
        leaf=shuffle->child();
    } else if(c::CurrentAccess::get().cast<const c::RepartitionByExpression>(leaf)) {
        if(!partitioned) unsupported("global native Window cannot consume an explicit Hash input");
        leaf=hash_input(leaf)->child();
    }
    while (exact<c::Project>(*leaf) || exact<c::Filter>(*leaf) || exact<c::SubqueryAlias>(*leaf)) {
        for(const auto &expression:leaf->expressions())
            if(!expression || !expression->deterministic())
                unsupported("native read Window requires deterministic Project/Filter input");
        require(leaf->children().size()==1,"native Window input has invalid unary arity");
        leaf=leaf->children()[0];
    }
    if(!(exact<c::DataSourceV2Relation>(*leaf) || exact<c::DataSourceV2ScanRelation>(*leaf)))
        unsupported("native read Window requires actual fixed-source Project/Filter input");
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
        if(!c::CurrentAccess::get().cast<const c::AttributeReference>(partition))
            unsupported("native Window requires actual direct partition attributes");
        check_expression(partition,input,compiler,connection);
    }
    for(const auto &order:node.order_spec()) check_expression(order,input,compiler,connection);
    for(const auto &named:node.window_expressions()) {
        const auto alias=c::CurrentAccess::get().cast<const c::Alias>(named);
        const auto expression=alias?c::CurrentAccess::get().cast<const c::WindowExpression>(alias->child()):execution::PlanningBorrow<const c::WindowExpression>{};
        if(!expression || expression->window_spec()->partition_spec().size()!=node.partition_spec().size())
            unsupported("native read Window requires named native ranking expressions with the actual partition tuple");
        for(size_t i=0;i<node.partition_spec().size();++i)
            require(expression->window_spec()->partition_spec()[i]->fast_equals(*node.partition_spec()[i]),
                "native Window expression partition tuple differs from its actual node");
        const auto &orders=expression->window_spec()->order_spec();
        require(orders.size()==node.order_spec().size(),"native Window expression ORDER differs from its actual node");
        for(size_t i=0;i<orders.size();++i)
            require(orders[i]->fast_equals(*node.order_spec()[i]),"native Window expression ORDER differs from its actual node");
        const auto function=c::CurrentAccess::get().cast<const c::RankingWindowFunction>(expression->window_function());
        if(!function || !function->binding_matches_input())
            unsupported("native read Window requires an actual bound native ranking definition");
        if(candidate)require(function->kind()==c::RankingWindowKind::RowNumber &&
            function->definition()->equals(*c::CurrentAccess::get().cast<const c::RankingWindowFunction>(candidate->rank_like_function())->definition()),
            "native WindowGroupLimit function differs from Window");
        for(const auto &argument:function->children()) check_expression(argument,input,compiler,connection);
        // The original native owner validates the private builtin definition,
        // environment, required frame, internal rank ORDER and every slot.
        const auto bound=compile_native_ranking_window_expression(connection,*expression,c::AttributeSeq(input));
        require(bound->GetReturnType().EqualsIncludingCollation(named->data_type()) && named->resolved() &&
            !named->nullable(),"native Window output differs from its actual native definition");
    }
}
void check_source(const execution::PlanningBorrow<const c::DataSourceV2Relation> &relation) {
    const auto source = c::CurrentAccess::get().cast<const NativeQueryTable>(relation->table());
    if (!source) unsupported("native read optimizer requires an owned PG fixed-source table");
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
void validate_native_optimizer_read_plan(duckdb::Connection &connection, const LP &plan, c::OptimizerReadPhase phase) {
    require(bool(plan), "null native read optimizer input");
    if (const auto invalid = c::LogicalPlanIntegrity::validate_expr_id_uniqueness(plan))
        throw std::invalid_argument(*invalid);
    std::unordered_set<const c::LogicalPlan *> two_distinct_keys, mixed_distinct_outers;
    plan->foreach_up([&](const LP &node) {
        const auto outer = c::CurrentAccess::get().cast<const c::Aggregate>(node);
        if (outer && native_mixed_multi_count_distinct_rewrite(connection,*outer)) {
            mixed_distinct_outers.insert(&*outer);
        }
        if (outer && native_multi_count_distinct_rewrite(*outer)) {
            const auto inner = c::CurrentAccess::get().cast<const c::Aggregate>(outer->child());
            two_distinct_keys.insert(&*inner);
        }
    });
    std::function<void(const LP &)> visit;
    visit = [&](const LP &node) {
        require(bool(node), "null native read optimizer node");
        check_composition_consumer(node);
        require(!node->is_streaming(), "native read optimizer does not accept streaming plans");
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
            check_window(*window,plan,connection,phase);
            visit(window->child());
            return; // Window owns its native window verifier, never scalar/aggregate buffers.
        }
        if (const auto distinct=c::CurrentAccess::get().cast<const c::Distinct>(node)) {
            if (phase!=c::OptimizerReadPhase::Before)
                unsupported("native read DISTINCT must be lowered by the original Replace Operators batch");
            visit(distinct->child());
            if (!native_distinct_key_attributes(distinct->child()->output()))
                unsupported("native read DISTINCT requires its actual INTEGER/BIGINT result tuple");
            return; // Structural analysis only; the source optimizer owns lowering.
        }
        const auto intersect=c::CurrentAccess::get().cast<const c::Intersect>(node);
        const auto except=c::CurrentAccess::get().cast<const c::Except>(node);
        if (intersect || except) {
            if (phase == c::OptimizerReadPhase::After)
                unsupported("native read DISTINCT set operation must be lowered by the original Replace Operators batch");
            if ((intersect && intersect->is_all()) || (except && except->is_all()))
                unsupported("native read ALL set operations require their aggregate/replication execution domain");
            for (const auto &child:node->children()) visit(child);
            require(node->resolved() && !node->is_streaming(),
                "native read DISTINCT set operation requires aligned, separate bound input occurrences");
            if (!native_distinct_key_attributes(node->children()[0]->output()) ||
                    !native_distinct_key_attributes(node->children()[1]->output()))
                unsupported("native read DISTINCT set operation requires its actual INTEGER/BIGINT result tuple");
            return;
        }
        if (exact<c::Union>(*node)) {
            const auto union_node=c::CurrentAccess::get().cast<const c::Union>(node);
            check_union(*union_node);
            for(const auto &child:node->children())visit(child);
            return; // Union declares positional outputs, not merged input references.
        }
        if (exact<c::DataSourceV2Relation>(*node)) {
            if (phase == c::OptimizerReadPhase::After)
                unsupported("native read optimizer left an unprepared DataSourceV2Relation");
            const auto raw = c::CurrentAccess::get().cast<const c::DataSourceV2Relation>(node);
            check_source(raw);
            require(raw->table()->capabilities().count(c::TableCapability::BATCH_READ),
                "native read optimizer requires an actual fixed read builder");
            return;
        }
        if (exact<c::DataSourceV2ScanRelation>(*node)) {
            const auto scan = c::CurrentAccess::get().cast<const c::DataSourceV2ScanRelation>(node);
            check_source(scan->relation());
            const auto table = c::CurrentAccess::get().cast<const NativeQueryTable>(scan->relation()->table());
            validate_native_fixed_scan(*scan->scan(), table->relation());
            c::validate_scan_output(*scan->scan(), scan->output());
            require((!scan->key_grouped_partitioning() || scan->key_grouped_partitioning()->empty()) &&
                (!scan->ordering() || scan->ordering()->empty()), "native read optimizer scan reporting is unsupported");
            const auto original = scan->relation()->output(), output = scan->output();
            require(output.size() == original.size(), "native conservative scan changed source output width");
            for (size_t i = 0; i < output.size(); ++i)
                require(output[i]->expr_id() == original[i]->expr_id(), "native conservative scan changed source output identity");
            return;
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
        if (exact<c::LocalRelation>(*node)) {
            const auto local = c::CurrentAccess::get().cast<const c::LocalRelation>(node);
            require(!local->get_stream(), "native read LocalRelation has a streaming source");
            for (const auto &attribute : local->output())
                require(attribute && exact<c::AttributeReference>(*attribute), "LocalRelation output is not an AttributeReference");
            if (local->data()) {
                // Recognize only existing native owned buffers. No decoding,
                // source scan or evaluator is needed to validate this leaf.
                const auto data = native_local_relation_data(*local->data());
                const auto output = local->output();
                require(data->types().size() == output.size() && data->row_count() == local->data()->row_count(),
                    "native LocalRelation data layout/count mismatch");
                for (size_t i = 0; i < output.size(); ++i)
                    require(data->types()[i].EqualsIncludingCollation(output[i]->data_type()),
                        "native LocalRelation data type differs from output declaration");
            }
            return; // Output declares slots; it is not an empty-input reference.
        }
        if (exact<c::OneRowRelation>(*node)) {
            require(node->children().empty() && node->output().empty(), "OneRowRelation must have its original empty layout");
            return;
        }
        if (exact<c::SubqueryAlias>(*node) && phase == c::OptimizerReadPhase::After)
            unsupported("native read optimizer left a SubqueryAlias after FinishAnalysis");
        if (!(exact<c::Project>(*node) || exact<c::Filter>(*node) || exact<c::SubqueryAlias>(*node) || exact<c::Sort>(*node) || exact<c::LocalLimit>(*node) || exact<c::GlobalLimit>(*node) || exact<c::Offset>(*node) || exact<c::Aggregate>(*node) || exact<c::Repartition>(*node) || exact<c::RepartitionByExpression>(*node) || exact<c::Join>(*node)))
            unsupported("native read optimizer logical node family is not supported");
        if (const auto repartition = c::CurrentAccess::get().cast<const c::Repartition>(node)) {
            if (!repartition->shuffle()) check_coalesce(*repartition);
            else if (repartition->num_partitions() != 1)
                unsupported("native read Shuffle only supports Repartition(1, shuffle=true)");
        }
        if (const auto hash = c::CurrentAccess::get().cast<const c::RepartitionByExpression>(node)) {
            // Native execution currently accepts ordinary explicit Hash reducers.
            // The actual backend separately seals engine/type/comparison facts.
            if (!hash->opt_num_partitions() || hash->num_partitions() < 2 || hash->num_partitions() > 4096 ||
                hash->opt_advisory_partition_size() || hash->partition_expressions().empty())
                unsupported("native read Hash requires explicit ordinary reducer count and nonempty attribute keys");
            for (const auto &key : hash->partition_expressions())
                if (!key || !exact<c::AttributeReference>(*key) || !key->deterministic())
                    unsupported("native read Hash currently requires deterministic AttributeReference keys");
        }
        if (const auto join = c::CurrentAccess::get().cast<const c::Join>(node)) {
            if (!join->join_type() || !(exact<c::Inner>(*join->join_type()) || exact<c::LeftOuter>(*join->join_type()) || exact<c::RightOuter>(*join->join_type()) || exact<c::FullOuter>(*join->join_type()) || exact<c::LeftSemi>(*join->join_type()) || exact<c::LeftAnti>(*join->join_type())))
                unsupported("native read optimizer currently qualifies ordinary Inner/LeftOuter/RightOuter/FullOuter/LeftSemi/LeftAnti Join only");
            require(join->duplicate_resolved(), "native read Join children have overlapping output identities");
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
        const auto aggregate=c::CurrentAccess::get().cast<const c::Aggregate>(node);
        if (aggregate && !two_distinct_keys.count(&*node)) check_expand_aggregate(*aggregate);
        if (aggregate) {
            const bool key_only=native_key_only_aggregate_input(*aggregate);
            size_t distinct_calls = 0, calls = 0;
            for (const auto &result : aggregate->aggregate_expressions()) result->foreach([&](const Expr &value) {
                if (const auto call = c::CurrentAccess::get().cast<const c::AggregateExpression>(value)) {
                    ++calls; if (call->is_distinct()) ++distinct_calls;
                }
            });
            if (distinct_calls) require(native_multi_count_distinct_input(*aggregate) || native_mixed_multi_count_distinct_input(*aggregate) ||
                (aggregate->grouping_expressions().size() <= 1 && distinct_calls == 1 && calls >= 1 &&
                 aggregate->aggregate_expressions().size() == aggregate->grouping_expressions().size() + calls),
                "native DISTINCT requires one DISTINCT COUNT with ordinary COUNTs and at most one grouping key");
            if (distinct_calls && calls > 1) for (const auto &result : aggregate->aggregate_expressions())
                result->foreach([&](const Expr &value) {
                    if (const auto call = c::CurrentAccess::get().cast<const c::AggregateExpression>(value)) {
                        const auto function = c::CurrentAccess::get().cast<const c::NativeAggregateFunction>(call->aggregate_function());
                        require(function && !call->filter() && native_count_role(*function) != NativeCountRole::None,
                            "mixed DISTINCT supports ordinary native COUNTs without FILTER only");
                        for (const auto &arg : function->children())
                            require(exact<c::AttributeReference>(*arg) && !arg->type_annotations() && !arg->data_type().HasAlias() &&
                                (arg->data_type() == duckdb::LogicalType::INTEGER || arg->data_type() == duckdb::LogicalType::BIGINT),
                                "mixed COUNT arguments require INTEGER/BIGINT columns");
                    }
                });
            if (distinct_calls) for (const auto &group : aggregate->grouping_expressions())
                require(exact<c::AttributeReference>(*group) && !group->type_annotations() && !group->data_type().HasAlias() &&
                    (group->data_type() == duckdb::LogicalType::INTEGER || group->data_type() == duckdb::LogicalType::BIGINT),
                    "DISTINCT grouping requires one actual INTEGER/BIGINT column");
            if (aggregate->grouping_expressions().size() > 1) {
                if (!key_only && !native_ordinary_count_aggregate_input(*aggregate) &&
                        !has_expand_input(aggregate->child()) && !native_multi_count_distinct_input(*aggregate) &&
                        !native_mixed_multi_count_distinct_input(*aggregate) && !native_multi_count_distinct_rewrite(*aggregate) &&
                        !mixed_distinct_outers.count(&*node))
                    unsupported("native read composite aggregate requires qualified key-only/ordinary COUNT or Expand/multi-DISTINCT rewrite");
                // The key-only domain or actual native COUNT family is authenticated;
                // tuple routing and state layouts remain backend contracts.
            }
            if (aggregate->aggregate_expressions().empty() && !key_only)
                unsupported("native read Aggregate requires functions or its complete key-only domain");
            for (const auto &key:aggregate->grouping_expressions())
                if (!key || !exact<c::AttributeReference>(*key) || !key->deterministic())
                    unsupported("native read Aggregate requires actual AttributeReference grouping keys");
            bool functions=false;
            for (const auto &result:aggregate->aggregate_expressions())
                functions|=c::AggregateExpression::contains_aggregate(*result);
            if (!functions && !two_distinct_keys.count(&*node) && !key_only)
                unsupported("native read Aggregate requires functions or its qualified key-only domain");
        }
        if (const auto filter=c::CurrentAccess::get().cast<const c::Filter>(node))
            require(filter->condition()->data_type()==duckdb::LogicalType::BOOLEAN,
                "native read Filter requires a BOOLEAN condition");
        CatalystExpressionCompiler compiler(connection, c::AttributeSeq(visible));
        for (const auto &expression : node->expressions()) {
            const auto alias=c::CurrentAccess::get().cast<const c::Alias>(expression);
            const bool projected_offset=exact<c::Project>(*node) && alias && c::is_bound_bigint_column_offset(*alias->child());
            check_expression(expression, visible, compiler,connection,bool(aggregate),
                exact<c::LocalLimit>(*node) || exact<c::GlobalLimit>(*node) || exact<c::Offset>(*node),
                projected_offset || exact<c::Filter>(*node),mixed_distinct_outers.count(&*node) != 0);
            if (aggregate && c::AggregateExpression::contains_aggregate(*expression)) continue;
            if (const auto order=c::CurrentAccess::get().cast<const c::SortOrder>(expression))
                (void)compiler.compile_order(*order);
            else (void)compiler.compile(expression);
        }
    };
    visit(plan);
}
} // namespace lemo
