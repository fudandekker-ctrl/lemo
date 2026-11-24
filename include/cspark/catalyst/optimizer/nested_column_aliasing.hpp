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
#pragma once
#include "cspark/catalyst/trees/planning_callable.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/complex_type_extractors.hpp"
#include "cspark/catalyst/expressions/expression_set.hpp"
#include "cspark/catalyst/expressions/attribute_map.hpp"
#include <unordered_map>
namespace cspark::catalyst {
struct NestedColumnAliasingOptions {
    bool nested_schema_pruning_enabled = true;
    bool nested_pruning_on_expressions = true;
    bool case_sensitive = false;
    AliasProjectionOptions projection;
};
class NestedColumnAliasingOptionsStored {
    friend struct FieldCodec<NestedColumnAliasingOptions>;
    friend struct FieldRead<NestedColumnAliasingOptionsStored>;
    using S0 = typename FieldCodec<decltype(NestedColumnAliasingOptions::nested_schema_pruning_enabled)>::Stored;
    using S1 = typename FieldCodec<decltype(NestedColumnAliasingOptions::nested_pruning_on_expressions)>::Stored;
    using S2 = typename FieldCodec<decltype(NestedColumnAliasingOptions::case_sensitive)>::Stored;
    using S3 = typename FieldCodec<decltype(NestedColumnAliasingOptions::projection)>::Stored;
    using Fields = PlanningFields<S0, S1, S2, S3>;
    explicit NestedColumnAliasingOptionsStored(std::tuple<S0, S1, S2, S3> &&values) noexcept : fields_(std::move(values)) {}
public:
    NestedColumnAliasingOptionsStored(NestedColumnAliasingOptionsStored &&) noexcept = default;
    NestedColumnAliasingOptionsStored(const NestedColumnAliasingOptionsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<NestedColumnAliasingOptionsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const NestedColumnAliasingOptionsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const NestedColumnAliasingOptionsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<NestedColumnAliasingOptions> {
    using Stored = NestedColumnAliasingOptionsStored;
    static Stored store(PlanningOwnerAccess &access, NestedColumnAliasingOptions value) {
        return Stored({FieldCodec<decltype(NestedColumnAliasingOptions::nested_schema_pruning_enabled)>::store(access, std::move(value.nested_schema_pruning_enabled)),
            FieldCodec<decltype(NestedColumnAliasingOptions::nested_pruning_on_expressions)>::store(access, std::move(value.nested_pruning_on_expressions)),
            FieldCodec<decltype(NestedColumnAliasingOptions::case_sensitive)>::store(access, std::move(value.case_sensitive)),
            FieldCodec<decltype(NestedColumnAliasingOptions::projection)>::store(access, std::move(value.projection))});
    }
};
template<> struct FieldRead<NestedColumnAliasingOptionsStored> {
    using Local = NestedColumnAliasingOptions;
    static Local read(PlanningOwnerAccess &access, const NestedColumnAliasingOptionsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(NestedColumnAliasingOptions::nested_schema_pruning_enabled)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(NestedColumnAliasingOptions::nested_pruning_on_expressions)>::Stored>::read(access, value.fields_.get<1>()),
            FieldRead<typename FieldCodec<decltype(NestedColumnAliasingOptions::case_sensitive)>::Stored>::read(access, value.fields_.get<2>()),
            FieldRead<typename FieldCodec<decltype(NestedColumnAliasingOptions::projection)>::Stored>::read(access, value.fields_.get<3>())};
    }
};

class NestedColumnAliasing : public execution::PlanningHeapObject {
public:
    using Ptr = LogicalPlan::Ptr;
    using Expressions = Expression::Children;
    using AttributeToExtractValues = std::unordered_map<AttributePtr, Expressions, ExpressionHash, StructuralExpressionEquals>;
    using AliasPtr = PlanningBorrow<const Alias>;
    using NestedFieldToAlias = std::unordered_map<Expression::Ptr, AliasPtr, ExpressionHash, StructuralExpressionEquals>;
    using Aliases = std::vector<AliasPtr>;
    using Extractor = std::function<Expressions(const Expression::Ptr &)>;
private:
    struct GCArgs { std::tuple<NestedColumnAliasingOptionsStored> fields; };
    friend struct NodeFactory<NestedColumnAliasing>;
    static GCArgs prepare(PlanningOwnerAccess &access, NestedColumnAliasingOptions options = {}) {
        return {{FieldCodec<NestedColumnAliasingOptions>::store(access, std::move(options))}};
    }
public:
    NestedColumnAliasing(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
    std::optional<Ptr> unapply(const Ptr &) const;
    std::optional<Ptr> rewrite_plan_if_subset_fields_used(const Ptr &, const Expressions &, const LogicalPlan::Attributes &) const;
    Ptr rewrite_plan_with_aliases(const Ptr &, const AttributeToExtractValues &) const;
    static Project::ProjectList get_new_project_list(const Project::ProjectList &, const NestedFieldToAlias &);
    Ptr replace_with_aliases(const Ptr &, const NestedFieldToAlias &, const AttributeMap<Aliases> &) const;
    static AttributeToExtractValues get_attribute_to_extract_values(const Expressions &, const LogicalPlan::Attributes &, Extractor = {});
private:
    static bool can_prune_on(const LogicalPlan &);
    static bool can_project_push_through(const LogicalPlan &);
    static Expressions collect_root_reference_and_extract_value(const Expression::Ptr &);
    static int32_t total_field_num(const duckdb::LogicalType &);
    NestedColumnAliasingOptions options_value() const { auto access = CurrentAccess::get(); return FieldRead<NestedColumnAliasingOptionsStored>::read(access, fields_.get<0>()); }
    PlanningFields<NestedColumnAliasingOptionsStored> fields_;
};
class GeneratorNestedColumnAliasing : public execution::PlanningHeapObject {
public:
    using Ptr = LogicalPlan::Ptr;
private:
    struct GCArgs { std::tuple<NestedColumnAliasingOptionsStored> fields; };
    friend struct NodeFactory<GeneratorNestedColumnAliasing>;
    static GCArgs prepare(PlanningOwnerAccess &access, NestedColumnAliasingOptions options = {}) {
        return {{FieldCodec<NestedColumnAliasingOptions>::store(access, std::move(options))}};
    }
public:
    GeneratorNestedColumnAliasing(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
    std::optional<Ptr> unapply(const Ptr &) const;
    static bool can_prune_generator(const Generator &);
private:
    Expression::Ptr replace_generator(const Expression::Ptr &input, const Expression::Ptr &) const;
    static Expression::Children collect_nested_get_struct_fields(const Expression::Ptr &);
    NestedColumnAliasingOptions options_value() const { auto access = CurrentAccess::get(); return FieldRead<NestedColumnAliasingOptionsStored>::read(access, fields_.get<0>()); }
    PlanningFields<NestedColumnAliasingOptionsStored> fields_;
};
} // namespace cspark::catalyst
