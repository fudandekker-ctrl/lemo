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
#include "cspark/native_planning/catalyst_collation.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/catalyst_aggregate.hpp"
#include "cspark/native_planning/catalyst_ranking_window.hpp"
#include "cspark/duckdb/expression_definition.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/analysis/unresolved_alias.hpp"
#include "cspark/catalyst/analysis/star.hpp"
#include "cspark/catalyst/expressions/boolean_expressions.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/sort_order.hpp"
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression_binder.hpp>
#include <duckdb/common/type_visitor.hpp>
namespace cspark {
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
public:
    Definition(c::AnnotatedType input,NativeExpressionSnapshot snapshot):input_(std::move(input)),snapshot_(std::move(snapshot)),result_(d::LogicalType::BLOB) {}
    std::vector<c::AnnotatedType> input_types() const override { return {input_}; }
    const c::AnnotatedType &result_type() const override { return result_; }
    const std::string &debug_name() const override { return name_; }
    bool deterministic() const override { return snapshot_.properties.consistent && !snapshot_.properties.volatile_expression; }
    bool throwable() const override { return snapshot_.properties.can_throw; }
    // NULL propagation is proven, but generic native collations need not
    // promise that every non-NULL string yields a non-NULL key.
    bool result_nullable() const override { return true; }
    bool equals(const c::NativeScalarFunction &other) const override {
        const auto *o=dynamic_cast<const Definition *>(&other);return o && input_==o->input_ && same_snapshot(snapshot_,o->snapshot_);
    }
    size_t hash_code() const override { return std::hash<std::string>{}(snapshot_.payload)^input_.native_type.Hash()^c::type_annotations_hash(input_.annotations); }
    d::unique_ptr<d::Expression> restore(d::Connection &connection) const {
        auto current=key_template(connection,input_);
        if(!same_snapshot(snapshot_native_expression(connection,*current),snapshot_))
            throw std::invalid_argument("Native collation binding environment changed; rebind the planned key");
        return restore_native_expression(connection,snapshot_);
    }
private:
    const c::AnnotatedType input_;
    const NativeExpressionSnapshot snapshot_;
    const c::AnnotatedType result_;
    const std::string name_="native_collation_key";
};
}
std::shared_ptr<const c::CollationKey> bind_native_collation_key(d::Connection &connection,const std::shared_ptr<const c::CollationKey> &e) {
    if(!e || !e->child()->resolved())throw std::invalid_argument("CollationKey binding requires a resolved string input");
    const c::AnnotatedType input(e->child()->data_type(),e->child()->type_annotations());
    auto key=key_template(connection,input);
    auto definition=std::make_shared<Definition>(input,snapshot_native_expression(connection,*key));
    return std::make_shared<c::CollationKey>(e->child(),std::move(definition));
}
d::unique_ptr<d::Expression> restore_native_collation_key(d::Connection &connection,const c::CollationKey &e) {
    if(!e.binding_matches_input())throw std::invalid_argument("CollationKey input requires rebinding");
    const auto *definition=dynamic_cast<const Definition *>(e.definition().get());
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
        auto key=raw_key(*owner_,type);
        const auto *ref=dynamic_cast<const d::BoundReferenceExpression *>(key.get());
        return !ref || ref->Index()!=0 || !ref->GetReturnType().EqualsIncludingCollation(type);
    });
}
c::Expression::Ptr NativeCollationJoinBackend::collation_key(c::Expression::Ptr e) const {
    return bind_native_collation_key(*owner_,std::make_shared<c::CollationKey>(std::move(e)));
}
c::Expression::Ptr NativeCollationJoinBackend::create_struct(c::Expression::Children fields) const {
    return CatalystExpressionCompiler(*owner_,c::AttributeSeq({})).bind_named_struct(std::make_shared<c::CreateNamedStruct>(std::move(fields)));
}
std::shared_ptr<const c::BinaryComparison> NativeCollationJoinBackend::bind_equality(const std::shared_ptr<const c::BinaryComparison> &e) const {
    return CatalystExpressionCompiler(*owner_,c::AttributeSeq({})).bind_comparison(e);
}
c::CollationTypeCasts::NativeCoercion make_native_collation_type_coercion(d::Connection &connection) {
    return [&connection](const c::Expression::Ptr &expression) -> c::Expression::Ptr {
        if (!expression) throw std::invalid_argument("null native collation coercion expression");
        // These are syntax roles that ResolveReferences/ResolveAliases consume
        // after their collation prepass. They carry no executable type yet;
        // keeping them here does not mark them resolved or admit execution.
        if (dynamic_cast<const c::UnresolvedAttribute *>(expression.get()) ||
            dynamic_cast<const c::UnresolvedAlias *>(expression.get()) ||
            dynamic_cast<const c::Star *>(expression.get())) return expression;
        if (!expression->children_resolved())
            throw c::UnsupportedAnalysisPath("native CollationTypeCasts requires resolved children");
        const auto check_ranking=[&](const std::shared_ptr<const c::RankingWindowFunction> &function) {
            if(!function || !function->binding_matches_input())
                throw c::UnsupportedAnalysisPath("native CollationTypeCasts requires a bound native ranking function");
            // Authentication stays with the original provider; use its current
            // private Definition as receiver, never a foreign equals override.
            const auto rebound=bind_native_ranking_window(connection,function);
            if(!rebound->definition()->equals(*function->definition()))
                throw std::invalid_argument("native CollationTypeCasts ranking definition differs from its current environment");
        };
        if (const auto function=std::dynamic_pointer_cast<const c::RankingWindowFunction>(expression)) {
            check_ranking(function);
            return expression;
        }
        if (const auto window=std::dynamic_pointer_cast<const c::WindowExpression>(expression)) {
            check_ranking(std::dynamic_pointer_cast<const c::RankingWindowFunction>(window->window_function()));
            return expression;
        }
        // CollationTypeCoercion.scala's `case other` keeps these precise
        // non-scalar roles. A WindowSpec with UnspecifiedFrame may have resolved
        // children but deliberately has no complete frame type yet; WindowFrame
        // itself has no scalar dataType. Do not run their analysis/type checks
        // here or manufacture resolved status. Frame/order resolution and the
        // mandatory read verifiers remain the owners of executable eligibility.
        if (dynamic_cast<const c::WindowSpecDefinition *>(expression.get()) ||
            dynamic_cast<const c::SpecifiedWindowFrame *>(expression.get()) ||
            dynamic_cast<const c::UnspecifiedFrame *>(expression.get()) ||
            dynamic_cast<const c::UnboundedPreceding *>(expression.get()) ||
            dynamic_cast<const c::CurrentRow *>(expression.get()) ||
            dynamic_cast<const c::UnboundedFollowing *>(expression.get())) return expression;
        if (const auto function=std::dynamic_pointer_cast<const c::NativeAggregateFunction>(expression)) {
            // Source CollationTypeCoercion's case other retains aggregate
            // wrappers; the native definition must still match this context.
            (void)native_aggregate_definition_identity(connection,*function);
            return expression;
        }
        if (const auto comparison = std::dynamic_pointer_cast<const c::BinaryComparison>(expression)) {
            if (!comparison->left()->data_type().EqualsIncludingCollation(comparison->right()->data_type()))
                throw c::UnsupportedAnalysisPath("native CollationTypeCasts heterogeneous comparison operands require explicit native coercion");
            // Type-slot probes consult actual PushCollation/session defaults and
            // never execute the user's children. Native binder failures escape.
            auto result = CatalystExpressionCompiler(connection,c::AttributeSeq({})).bind_comparison(comparison);
            const auto check = result->check_input_data_types();
            if (check.is_failure()) throw std::logic_error("native comparison coercion returned invalid binding: " + check.message);
            return result;
        }
        if (dynamic_cast<const c::AttributeReference *>(expression.get()) ||
            dynamic_cast<const c::Alias *>(expression.get()) ||
            dynamic_cast<const c::SortOrder *>(expression.get()) ||
            dynamic_cast<const c::AggregateExpression *>(expression.get()) ||
            dynamic_cast<const c::Literal *>(expression.get()) ||
            dynamic_cast<const c::And *>(expression.get()) ||
            dynamic_cast<const c::Or *>(expression.get()) ||
            dynamic_cast<const c::Not *>(expression.get()) ||
            dynamic_cast<const c::IsNull *>(expression.get()) ||
            dynamic_cast<const c::IsNotNull *>(expression.get())) {
            const auto check = expression->check_input_data_types();
            if (check.is_failure())
                throw c::UnsupportedAnalysisPath("native CollationTypeCasts input types for " + expression->node_name() + ": " + check.message);
            return expression;
        }
        throw c::UnsupportedAnalysisPath("native CollationTypeCasts expression " + expression->node_name());
    };
}
} // namespace cspark
