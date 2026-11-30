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
#include "lemo/catalyst/expressions/aggregate/interfaces.hpp"
namespace lemo::catalyst {
// Backend-owned bound calculation definition. Argument slots are the logical
// call inputs; native binding may derive additional children from those slots.
// No connection, function pointer, live state or evaluation API is stored here.
class NativeAggregateDefinition : public execution::PlanningHeapObject {
public:
    virtual ~NativeAggregateDefinition() = default;
    virtual const std::vector<AnnotatedType> &argument_types() const = 0;
    virtual const AnnotatedType &result_type() const = 0;
    virtual const duckdb::LogicalType &state_type() const = 0;
    virtual const std::string &name() const = 0;
    virtual bool nullable() const { return true; }
    virtual PlanningBorrow<const Literal> default_result() const { return {}; }
    virtual bool deterministic() const = 0;
    virtual bool throwable() const = 0;
    virtual bool order_dependent() const = 0;
    virtual bool duplicate_agnostic() const { return false; }
    virtual bool sort_order_irrelevant() const { return false; }
    virtual bool sort_order_irrelevant(std::optional<int64_t>) const { return sort_order_irrelevant(); }
    // Backend pattern hints aid tree pruning; optimizers still require typed identity evidence.
    virtual std::vector<TreePattern> node_patterns() const { return {}; }
    virtual bool equals(const NativeAggregateDefinition &) const = 0;
    virtual size_t hash_code() const = 0;
protected:
    explicit NativeAggregateDefinition(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
class NativeAggregateFunction final : public AggregateFunction {
    using StoredChildren = std::vector<cppgc::Member<const Expression>>;
    using StoredBuffers = std::vector<cppgc::Member<const AttributeReference>>;
    using Fields = PlanningFields<StoredChildren, cppgc::Member<const NativeAggregateDefinition>, StoredBuffers, StoredBuffers>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    friend struct NodeFactory<NativeAggregateFunction>;
    static GCArgs prepare(PlanningOwnerAccess &, Children, PlanningBorrow<const NativeAggregateDefinition>);
public:
    NativeAggregateFunction(PlanningOwnerAccess &, GCArgs &&) noexcept;
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<0>()); }
    PlanningBorrow<const NativeAggregateDefinition> definition() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<1>()); }
    void Trace(cppgc::Visitor *visitor) const override { AggregateFunction::Trace(visitor); fields_.Trace(visitor); }
    bool binding_matches_input() const;
    bool resolved() const override { return binding_matches_input(); }
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override { return definition()->result_type().native_type; }
    TypeAnnotationsPtr type_annotations() const override { return definition()->result_type().annotations; }
    bool nullable() const override { return definition()->nullable(); }
    PlanningBorrow<const Literal> default_result() const override { return definition()->default_result(); }
    bool deterministic() const override { return binding_matches_input() && definition()->deterministic() && Expression::deterministic(); }
    bool throwable() const override { return !binding_matches_input() || definition()->throwable() || Expression::throwable(); }
    bool order_dependent() const { return definition()->order_dependent(); }
    bool duplicate_agnostic() const override { return binding_matches_input() && definition()->duplicate_agnostic(); }
    bool sort_order_irrelevant() const override { return binding_matches_input() && definition()->sort_order_irrelevant(); }
    bool sort_order_irrelevant(std::optional<int64_t> rows) const override {
        return binding_matches_input() && definition()->sort_order_irrelevant(rows);
    }
    duckdb::LogicalType agg_buffer_schema() const override;
    BufferAttributes agg_buffer_attributes() const override;
    BufferAttributes input_agg_buffer_attributes() const override;
    std::string node_name() const override { return "NativeAggregateFunction"; }
    std::string pretty_name() const override { return definition()->name(); }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    std::vector<TreePattern> node_patterns() const override { return definition()->node_patterns(); }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return definition()->hash_code(); }
    Ptr copy_with_children(Children) const override;
private:
    void require_binding() const;
    const Fields fields_;
};
} // namespace lemo::catalyst
