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
#include "cspark/native_planning/catalyst_map.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/catalyst/expressions/complex_type_creator.hpp"
#include "cspark/duckdb/expression_definition.hpp"
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/common/type_visitor.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
namespace cspark {
namespace d = duckdb;
namespace c = catalyst;
namespace {
using Kind = c::NativeMapFunctionKind;
using Args = d::vector<d::unique_ptr<d::Expression>>;
d::unique_ptr<d::Expression> builtin(d::Connection &connection, const std::string &name, Args args) {
    d::unique_ptr<d::Expression> result;
    connection.context->RunFunctionInTransaction([&] {
        auto &entry = d::Catalog::GetEntry<d::ScalarFunctionCatalogEntry>(*connection.context,
            d::QualifiedName(d::Identifier("system"), d::Identifier("main"), d::Identifier(name)));
        d::FunctionBinder binder(*connection.context); d::ErrorData error;
        result = binder.BindScalarFunction(entry, std::move(args), error);
        if (!result) error.Throw();
    });
    return result;
}
bool same_snapshot(const NativeExpressionSnapshot &a, const NativeExpressionSnapshot &b) {
    return a.version == b.version && a.build == b.build && a.dialect_compatibility_mode == b.dialect_compatibility_mode &&
        a.payload == b.payload && a.properties.type.EqualsIncludingCollation(b.properties.type) &&
        a.properties.foldable == b.properties.foldable && a.properties.consistent == b.properties.consistent &&
        a.properties.volatile_expression == b.properties.volatile_expression && a.properties.can_throw == b.properties.can_throw;
}
d::unique_ptr<d::Expression> program(d::Connection &connection, Kind kind, const std::vector<c::AnnotatedType> &types) {
    Args args;
    for (size_t i = 0; i < types.size(); ++i) args.push_back(d::make_uniq<d::BoundReferenceExpression>(types[i].native_type, i));
    if (kind == Kind::FromArrays) {
        if (types.size() != 2 || types[0].native_type.id() != d::LogicalTypeId::LIST || types[1].native_type.id() != d::LogicalTypeId::LIST)
            throw std::invalid_argument("MapFromArrays native binding requires two LIST inputs");
        return builtin(connection, "map", std::move(args));
    }
    if (types.size() != 1 || types[0].native_type.id() != d::LogicalTypeId::MAP)
        throw std::invalid_argument("MapSort native binding requires MAP input");
    const auto &type = types[0].native_type;
    if (type.HasAlias() || !d::MapType::KeyType(type).IsIntegral() || !d::MapType::ValueType(type).IsIntegral() ||
        d::MapType::KeyType(type).HasAlias() || d::MapType::ValueType(type).HasAlias())
        throw std::invalid_argument("MapSort native key-only ordering adaptation supports nonaliased integral keys and values; other domains pending");
    // The native sorter prepares the entire entry's sort key. Unique integral
    // MAP keys decide entry order; values need no tie comparison. Restrict the
    // domain explicitly until a native key-only operator supports other values.
    auto entries = builtin(connection, "map_entries", std::move(args));
    Args sorting; sorting.push_back(std::move(entries));
    sorting.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value("ASC")));
    sorting.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value("NULLS FIRST")));
    auto sorted = builtin(connection, "list_sort", std::move(sorting));
    Args rebuilding; rebuilding.push_back(std::move(sorted));
    return builtin(connection, "map_from_entries", std::move(rebuilding));
}
class Definition final : public c::NativeMapFunctionDefinition {
public:
    Definition(Kind kind, std::vector<c::AnnotatedType> inputs, c::AnnotatedType result, NativeExpressionSnapshot snapshot)
        : kind_(kind), inputs_(std::move(inputs)), result_(std::move(result)), snapshot_(std::move(snapshot)) {}
    Kind kind() const override { return kind_; }
    std::vector<c::AnnotatedType> input_types() const override { return inputs_; }
    const c::AnnotatedType &result_type() const override { return result_; }
    const std::string &debug_name() const override { return name_; }
    bool deterministic() const override { return snapshot_.properties.consistent && !snapshot_.properties.volatile_expression; }
    bool throwable() const override { return snapshot_.properties.can_throw; }
    bool equals(const c::NativeScalarFunction &other) const override {
        const auto *o = dynamic_cast<const Definition *>(&other);
        return o && kind_ == o->kind_ && inputs_ == o->inputs_ && result_ == o->result_ && same_snapshot(snapshot_, o->snapshot_);
    }
    size_t hash_code() const override { return static_cast<size_t>(kind_) ^ std::hash<std::string>{}(snapshot_.payload); }
    d::unique_ptr<d::Expression> restore(d::Connection &connection) const {
        auto current = program(connection, kind_, inputs_);
        if (!same_snapshot(snapshot_native_expression(connection, *current), snapshot_))
            throw std::invalid_argument("Native MAP binding environment changed; rebind expression");
        return restore_native_expression(connection, snapshot_);
    }
private:
    const Kind kind_;
    const std::vector<c::AnnotatedType> inputs_;
    const c::AnnotatedType result_;
    const NativeExpressionSnapshot snapshot_;
    const std::string name_ = "native_map_function";
};
std::shared_ptr<const Definition> definition(d::Connection &connection, Kind kind, std::vector<c::AnnotatedType> types, c::AnnotatedType result) {
    auto expression = program(connection, kind, types);
    if (!expression->GetReturnType().EqualsIncludingCollation(result.native_type))
        throw std::invalid_argument("Native MAP function changed planned result type");
    return std::make_shared<Definition>(kind, std::move(types), std::move(result), snapshot_native_expression(connection, *expression));
}
}
std::shared_ptr<const c::MapSort> bind_native_map_sort(d::Connection &connection, const std::shared_ptr<const c::MapSort> &e) {
    if (!e || !e->child()->resolved()) throw std::invalid_argument("MapSort requires resolved native input");
    c::AnnotatedType type(e->child()->data_type(), e->child()->type_annotations());
    return std::make_shared<c::MapSort>(e->child(), definition(connection, Kind::Sort, {type}, type));
}
std::shared_ptr<const c::MapFromArrays> bind_native_map_from_arrays(d::Connection &connection, const std::shared_ptr<const c::MapFromArrays> &e) {
    if (!e || !e->left()->resolved() || !e->right()->resolved()) throw std::invalid_argument("MapFromArrays requires resolved native inputs");
    std::vector<c::AnnotatedType> inputs{{e->left()->data_type(), e->left()->type_annotations()}, {e->right()->data_type(), e->right()->type_annotations()}};
    return std::make_shared<c::MapFromArrays>(e->left(), e->right(), definition(connection, Kind::FromArrays, std::move(inputs), {e->data_type(), e->type_annotations()}));
}
d::unique_ptr<d::Expression> restore_native_map_function(d::Connection &connection, const c::NativeMapFunctionDefinition &function) {
    const auto *native = dynamic_cast<const Definition *>(&function);
    if (!native) throw std::invalid_argument("unported native MAP definition provider");
    return native->restore(connection);
}
bool NativeMapSortBackend::requires_map_sort(const c::AnnotatedType &input) const {
    c::validate_type_annotations(input.native_type, input.annotations);
    const bool unsupported = d::TypeVisitor::Contains(input.native_type, [](const d::LogicalType &type) {
        if (type.HasAlias()) return true;
        return !(type.IsIntegral() || d::StructType::IsStruct(type) || type.id() == d::LogicalTypeId::LIST ||
            type.id() == d::LogicalTypeId::ARRAY || type.id() == d::LogicalTypeId::MAP);
    });
    if (unsupported) throw std::invalid_argument("native MAP comparison domain requires qualification before key normalization");
    auto comparison = bind_native_comparison(*owner_, d::make_uniq<d::BoundReferenceExpression>(input.native_type, 0),
        d::make_uniq<d::BoundReferenceExpression>(input.native_type, 1), d::ExpressionType::COMPARE_NOT_DISTINCT_FROM);
    const auto *equal = dynamic_cast<const d::BoundFunctionExpression *>(comparison.get());
    if (!equal || !d::BoundComparisonExpression::IsComparison(*equal))
        throw std::invalid_argument("native MAP equality requires normalization adaptation");
    const auto *left = dynamic_cast<const d::BoundReferenceExpression *>(&d::BoundComparisonExpression::Left(*equal));
    const auto *right = dynamic_cast<const d::BoundReferenceExpression *>(&d::BoundComparisonExpression::Right(*equal));
    if (!left || !right || left->Index() != 0 || right->Index() != 1 ||
        !left->GetReturnType().EqualsIncludingCollation(input.native_type) || !right->GetReturnType().EqualsIncludingCollation(input.native_type))
        throw std::invalid_argument("native MAP equality transformed input slots");
    auto grouping = prepare_native_grouping_key(*owner_, d::make_uniq<d::BoundReferenceExpression>(input.native_type, 0));
    const auto *key = dynamic_cast<const d::BoundReferenceExpression *>(grouping.key.get());
    if (!key || key->Index() != 0 || grouping.requires_representative || !key->GetReturnType().EqualsIncludingCollation(input.native_type))
        throw std::invalid_argument("native MAP grouping key requires normalization adaptation");
    return false; // Fixed DuckDB MAP is an ordered LIST; never apply unordered normalization.
}
c::Expression::Ptr NativeMapSortBackend::map_sort(c::Expression::Ptr e) const {
    return bind_native_map_sort(*owner_, std::make_shared<c::MapSort>(std::move(e)));
}
c::Expression::Ptr NativeMapSortBackend::map_from_arrays(c::Expression::Ptr keys, c::Expression::Ptr values) const {
    return bind_native_map_from_arrays(*owner_, std::make_shared<c::MapFromArrays>(std::move(keys), std::move(values)));
}
c::Expression::Ptr NativeMapSortBackend::create_struct(c::Expression::Children pairs) const {
    return CatalystExpressionCompiler(*owner_, c::AttributeSeq({})).bind_named_struct(std::make_shared<c::CreateNamedStruct>(std::move(pairs)));
}
} // namespace cspark
