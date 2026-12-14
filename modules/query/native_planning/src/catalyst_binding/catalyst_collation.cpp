#include "lemo/catalyst/expressions/generators.hpp"
#include "lemo/native_planning/catalyst_value_window.hpp"
#include "lemo/native_planning/catalyst_bound_value_window.hpp"
#include <duckdb/main/connection.hpp>
#include "lemo/native_planning/planning_native_snapshot.hpp"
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
#include "lemo/native_planning/catalyst_collation.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_ranking_window.hpp"
#include "lemo/duckdb/expression_definition.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/analysis/unresolved_alias.hpp"
#include "lemo/catalyst/analysis/unresolved_ordinal.hpp"
#include "lemo/catalyst/analysis/star.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/sort_order.hpp"
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression_binder.hpp>
#include <duckdb/common/type_visitor.hpp>
namespace lemo {
namespace d=duckdb;
namespace c=catalyst;
namespace {
d::unique_ptr<d::Expression> raw_key(d::Connection &connection,const d::LogicalType &type) {
    if(type.id()!=d::LogicalTypeId::VARCHAR)throw std::invalid_argument("native CollationKey requires VARCHAR");
    d::unique_ptr<d::Expression> result=d::make_uniq<d::BoundReferenceExpression>(type,0);
    connection.context->RunFunctionInTransaction([&]{d::ExpressionBinder::PushCollation(*connection.context,result,type);});
    return result;
}
d::unique_ptr<d::Expression> key_template(d::Connection &connection,const c::AnnotatedType &input) {
    auto result=raw_key(connection,input.native_type);
    if(result->GetReturnType().id()==d::LogicalTypeId::VARCHAR) {
        connection.context->RunFunctionInTransaction([&]{
            auto &entry=d::Catalog::GetEntry<d::ScalarFunctionCatalogEntry>(*connection.context,
                d::QualifiedName(d::Identifier("system"),d::Identifier("main"),d::Identifier("encode")));
            d::vector<d::unique_ptr<d::Expression>> arguments;arguments.push_back(std::move(result));
            d::FunctionBinder binder(*connection.context);d::ErrorData error;
            result=binder.BindScalarFunction(entry,std::move(arguments),error);
            if(!result)error.Throw();
        });
    }
    if(result->GetReturnType()!=d::LogicalType::BLOB)throw std::invalid_argument("native collation key must yield VARCHAR or BLOB");
    const auto facts=native_expression_properties(*result);
    if(!result->PropagatesNullValues() || !facts.consistent || facts.volatile_expression)
        throw std::invalid_argument("native collation key requires deterministic NULL propagation");
    return result;
}
bool same_snapshot(const NativeExpressionSnapshot &a,const NativeExpressionSnapshot &b) {
    return a.version==b.version && a.build==b.build && a.dialect_compatibility_mode==b.dialect_compatibility_mode && a.payload==b.payload &&
        a.properties.type.EqualsIncludingCollation(b.properties.type) && a.properties.foldable==b.properties.foldable &&
        a.properties.consistent==b.properties.consistent && a.properties.volatile_expression==b.properties.volatile_expression && a.properties.can_throw==b.properties.can_throw;
}
class Definition final : public c::NativeScalarFunction {
    using Fields = c::PlanningFields<c::QualifiedNative<c::AnnotatedType>, c::QualifiedNative<NativeExpressionSnapshot>, c::QualifiedNative<c::AnnotatedType>, std::string>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<Definition>;
    static GCArgs prepare(c::PlanningOwnerAccess &, c::AnnotatedType input, NativeExpressionSnapshot snapshot) {
        auto value_0 = c::qualify_native(std::move(input));
        auto value_1 = c::qualify_native(std::move(snapshot));
        auto value_2 = c::qualify_native(c::AnnotatedType(d::LogicalType::BLOB));
        auto value_3 = std::string("native_collation_key");
        return {Fields(std::make_tuple(std::move(value_0), std::move(value_1), std::move(value_2), std::move(value_3)))};
    }
public:
    Definition(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : c::NativeScalarFunction(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { c::NativeScalarFunction::Trace(v); fields_.Trace(v); }
    std::vector<c::AnnotatedType> input_types() const override { return {stored_input()}; }
    const c::AnnotatedType &result_type() const override { return stored_result(); }
    const std::string &debug_name() const override { return stored_name(); }
    bool deterministic() const override { return stored_snapshot().properties.consistent && !stored_snapshot().properties.volatile_expression; }
    bool throwable() const override { return stored_snapshot().properties.can_throw; }
    // NULL propagation is proven, but generic native collations need not
    // promise that every non-NULL string yields a non-NULL key.
    bool result_nullable() const override { return true; }
    bool equals(const c::NativeScalarFunction &other) const override {
        const auto *o=dynamic_cast<const Definition *>(&other);return o && stored_input()==o->stored_input() && same_snapshot(stored_snapshot(),o->stored_snapshot());
    }
    size_t hash_code() const override { return std::hash<std::string>{}(stored_snapshot().payload)^stored_input().native_type.Hash()^c::type_annotations_hash(stored_input().annotations); }
    d::unique_ptr<d::Expression> restore(d::Connection &connection) const {
        auto current=key_template(connection,stored_input());
        if(!same_snapshot(snapshot_native_expression(connection,*current),stored_snapshot()))
            throw std::invalid_argument("Native collation binding environment changed; rebind the planned key");
        return restore_native_expression(connection,stored_snapshot());
    }
private:
    const Fields fields_;
    const c::AnnotatedType &stored_input() const { return fields_.get<0>().get(); }
    const NativeExpressionSnapshot &stored_snapshot() const { return fields_.get<1>().get(); }
    const c::AnnotatedType &stored_result() const { return fields_.get<2>().get(); }
    const std::string &stored_name() const { return fields_.get<3>(); }

};
}
execution::PlanningBorrow<const c::CollationKey> bind_native_collation_key(d::Connection &connection,const execution::PlanningBorrow<const c::CollationKey> &e) {
    auto access = execution::CurrentAccess::get();
    if(!e || !e->child()->resolved())throw std::invalid_argument("CollationKey binding requires a resolved string input");
    const c::AnnotatedType input(e->child()->data_type(),e->child()->type_annotations());
    auto key=key_template(connection,input);
    auto definition=c::NodeFactory<Definition>::make(access, input,snapshot_native_expression(connection,*key));
    return c::NodeFactory<c::CollationKey>::make(access, e->child(),std::move(definition));
}
d::unique_ptr<d::Expression> restore_native_collation_key(d::Connection &connection,const c::CollationKey &e) {
    if(!e.binding_matches_input())throw std::invalid_argument("CollationKey input requires rebinding");
    const auto *definition=dynamic_cast<const Definition *>(e.definition().operator->());
    if(!definition)throw std::invalid_argument("unported native CollationKey definition provider");
    return definition->restore(connection);
}
bool NativeCollationJoinBackend::is_binary_stable(const c::AnnotatedType &input) const {
    // Native PushCollation leaves aliased containers to registered callbacks.
    // A leaf walk cannot prove their equality semantics or remove their alias.
    const bool opaque_container=d::TypeVisitor::Contains(input.native_type,[](const d::LogicalType &type) {
        return type.HasAlias() && (d::StructType::IsStruct(type) || type.id()==d::LogicalTypeId::LIST ||
            type.id()==d::LogicalTypeId::ARRAY || type.id()==d::LogicalTypeId::MAP);
    });
    if(opaque_container)throw std::invalid_argument("aliased native container join key requires explicit collation callback adaptation");
    return !d::TypeVisitor::Contains(input.native_type,[&](const d::LogicalType &type) {
        if(type.id()!=d::LogicalTypeId::VARCHAR)return false;
        auto key=raw_key(*owner(),type);
        const auto *ref=dynamic_cast<const d::BoundReferenceExpression *>(key.get());
        return !ref || ref->Index()!=0 || !ref->GetReturnType().EqualsIncludingCollation(type);
    });
}
c::Expression::Ptr NativeCollationJoinBackend::collation_key(c::Expression::Ptr e) const {
    auto access = execution::CurrentAccess::get();
    return bind_native_collation_key(*owner(),c::NodeFactory<c::CollationKey>::make(access, std::move(e)));
}
c::Expression::Ptr NativeCollationJoinBackend::create_struct(c::Expression::Children fields) const {
    auto access = execution::CurrentAccess::get();
    return CatalystExpressionCompiler(*owner(),c::AttributeSeq({})).bind_named_struct(c::NodeFactory<c::CreateNamedStruct>::make(access, std::move(fields)));
}
execution::PlanningBorrow<const c::BinaryComparison> NativeCollationJoinBackend::bind_equality(const execution::PlanningBorrow<const c::BinaryComparison> &e) const {
    return CatalystExpressionCompiler(*owner(),c::AttributeSeq({})).bind_comparison(e);
}
c::CollationTypeCasts::NativeCoercion make_native_collation_type_coercion(
    c::PlanningOwnerAccess &access, NativePlanningConnection connection) {
    using Captures = std::tuple<c::QualifiedNative<NativePlanningConnection>>;
    const Captures captures(c::qualify_native(std::move(connection)));
    return c::CollationTypeCasts::NativeCoercion::make(access, captures,
        [](c::PlanningOwnerAccess &access, const Captures &captures, const c::Expression::Ptr &expression) -> c::Expression::Ptr {
        const auto owner = std::get<0>(captures).get().get();
        auto &connection = *owner;
        if (!expression) throw std::invalid_argument("null native collation coercion expression");
        // These are syntax roles that ResolveReferences/ResolveAliases consume
        // after their collation prepass. They carry no executable type yet;
        // keeping them here does not mark them resolved or admit execution.
        if (dynamic_cast<const c::UnresolvedAttribute *>(expression.operator->()) ||
            dynamic_cast<const c::UnresolvedAlias *>(expression.operator->()) ||
            dynamic_cast<const c::UnresolvedOrdinal *>(expression.operator->()) ||
            dynamic_cast<const c::Star *>(expression.operator->())) return expression;
        if (!expression->children_resolved())
            throw c::UnsupportedAnalysisPath("native CollationTypeCasts requires resolved children");
        const auto check_ranking=[](d::Connection &connection, const execution::PlanningBorrow<const c::RankingWindowFunction> &function) {
            if(!function || !function->binding_matches_input())
                throw c::UnsupportedAnalysisPath("native CollationTypeCasts requires a bound native ranking function");
            // Authentication stays with the original provider; use its current
            // private Definition as receiver, never a foreign equals override.
            const auto rebound=bind_native_ranking_window(connection,function);
            if(!rebound->definition()->equals(*function->definition()))
                throw std::invalid_argument("native CollationTypeCasts ranking definition differs from its current environment");
        };
        if (const auto function=access.cast<const c::RankingWindowFunction>(expression)) {
            check_ranking(connection, function);
            return expression;
        }
        if (const auto window=access.cast<const c::WindowExpression>(expression)) {
            const auto function=window->window_function();
            if(const auto aggregate=access.cast<const c::AggregateExpression>(function)) {
                const auto native=access.cast<const c::NativeAggregateFunction>(aggregate->aggregate_function());
                if(!native)throw c::UnsupportedAnalysisPath("native CollationTypeCasts requires a bound native Window aggregate");
                (void)native_aggregate_definition_identity(connection,*native);
            } else if(const auto navigation=access.cast<const c::LeadLag>(function)) {
                const auto current=bind_native_lead_lag(connection,navigation);
                if(!navigation->binding_matches_input() || !current->definition()->equals(*navigation->definition()))
                    throw std::invalid_argument("native Lead/Lag binding environment changed");
            } else if(const auto nth=access.cast<const c::NthValue>(function)) {
                (void)restore_native_nth_value(connection,*nth);
            } else if(const auto runtime=access.cast<const c::BoundValueWindow>(function)) {
                if (runtime->function_name()=="ntile" || !runtime->check_input_data_types().is_success())
                    throw c::UnsupportedAnalysisPath("native CollationTypeCasts requires typed runtime value Window operands");
            } else {
                check_ranking(connection, access.cast<const c::RankingWindowFunction>(function));
            }
            return expression;
        }
        // CollationTypeCoercion.scala's `case other` keeps these precise
        // non-scalar roles. A WindowSpec with UnspecifiedFrame may have resolved
        // children but deliberately has no complete frame type yet; WindowFrame
        // itself has no scalar dataType. Do not run their analysis/type checks
        // here or manufacture resolved status. Frame/order resolution and the
        // mandatory read verifiers remain the owners of executable eligibility.
        if (dynamic_cast<const c::WindowSpecDefinition *>(expression.operator->()) ||
            dynamic_cast<const c::SpecifiedWindowFrame *>(expression.operator->()) ||
            dynamic_cast<const c::UnspecifiedFrame *>(expression.operator->()) ||
            dynamic_cast<const c::UnboundedPreceding *>(expression.operator->()) ||
            dynamic_cast<const c::CurrentRow *>(expression.operator->()) ||
            dynamic_cast<const c::UnboundedFollowing *>(expression.operator->())) return expression;
        // StackCoercion binds the row count and coerces NULL columns later
        // in the same rule sequence. The read verifier checks the binding.
        if (access.cast<const c::Stack>(expression)) return expression;
        if (const auto function=access.cast<const c::NativeAggregateFunction>(expression)) {
            // Source CollationTypeCoercion's case other retains aggregate
            // wrappers; the native definition must still match this context.
            (void)native_aggregate_definition_identity(connection,*function);
            return expression;
        }
        if (const auto cast = access.cast<const c::Cast>(expression)) {
            if (!cast->binding_matches_input())
                throw c::UnsupportedAnalysisPath("native CollationTypeCasts requires a bound native Cast");
            const auto rebound=CatalystExpressionCompiler(connection,c::AttributeSeq({})).bind_cast(cast);
            if (!(rebound->native_binding()==cast->native_binding()))
                throw std::invalid_argument("native CollationTypeCasts Cast binding differs from its current environment");
            return expression;
        }
        if (const auto comparison = access.cast<const c::BinaryComparison>(expression)) {
            if (!comparison->left()->data_type().EqualsIncludingCollation(comparison->right()->data_type()))
                throw c::UnsupportedAnalysisPath("native CollationTypeCasts heterogeneous comparison operands require explicit native coercion");
            // Type-slot probes consult actual PushCollation/session defaults and
            // never execute the user's children. Native binder failures escape.
            auto result = CatalystExpressionCompiler(connection,c::AttributeSeq({})).bind_comparison(comparison);
            const auto check = result->check_input_data_types();
            if (check.is_failure()) throw std::logic_error("native comparison coercion returned invalid binding: " + check.message);
            return result;
        }
        // CollationTypeCoercion.scala's case other retains expressions that
        // need no collation rewrite. At this post-binding boundary, preserve
        // any already-prepared descriptor with a valid input contract rather
        // than restricting unrelated math, collection or Lambda nodes by name.
        // This does not admit new execution capabilities: the mandatory native
        // read validators authenticate providers and lexical scopes before any
        // plan reaches the optimizer/planner, and the compiler checks consumers.
        const auto check = expression->check_input_data_types();
        if (check.is_failure())
            throw c::UnsupportedAnalysisPath("native CollationTypeCasts input types for " + expression->node_name() + ": " + check.message);
        if (!expression->resolved())
            throw c::UnsupportedAnalysisPath("native CollationTypeCasts requires a prepared expression: " + expression->node_name());
        return expression;
    });
}
} // namespace lemo
