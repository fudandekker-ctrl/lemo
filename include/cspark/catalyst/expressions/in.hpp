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
#include "cspark/catalyst/expressions/planning_native_values.hpp"
#include "cspark/catalyst/expressions/predicates.hpp"

namespace cspark::catalyst {
// Native IN preparation facts. No computation state or user row values.
struct NativeInBinding {
    duckdb::LogicalType input_type;
    size_t list_size = 0;
    bool legacy_null_in_empty_behavior = false;
    bool consistent = false, volatile_expression = true, can_throw = true;
    bool operator==(const NativeInBinding &) const;
    size_t hash_code() const;
};
template<> struct NativeQualification<NativeInBinding> {
    static NativeInBinding prepare(NativeInBinding value) {
        validate(value);
        value.input_type = NativeQualification<duckdb::LogicalType>::prepare(std::move(value.input_type));
        return value;
    }
    static void validate(const NativeInBinding &value) {
        NativeQualification<duckdb::LogicalType>::validate(value.input_type);
    }
};
class In final : public Predicate<Expression> {
    using Fields = PlanningFields<std::vector<cppgc::Member<const Expression>>,
        std::vector<cppgc::Member<const Expression>>, bool, std::optional<QualifiedNative<NativeInBinding>>>;
    struct GCArgs {
        PreparedOrigin origin; Fields fields;
        GCArgs(PreparedOrigin &&o, Fields &&f) noexcept : origin(std::move(o)), fields(std::move(f)) {}
        GCArgs(GCArgs &&) noexcept = default;
        GCArgs(const GCArgs &) = delete;
    };
    struct Prepared { GCArgs args; Children pins; };
    friend struct NodeFactory<In>;
    static Prepared prepare(execution::PlanningOwnerAccess &, Ptr, Children, bool = false,
                            std::optional<NativeInBinding> = {});
    static Prepared prepare(execution::PlanningOwnerAccess &, Children, bool = false,
                            std::optional<NativeInBinding> = {});
public:
    In(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Predicate(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    Ptr value() const { return children()[0]; }
    PlanningChildrenView<const Expression> list() const { return member_view(fields_.get<1>()); }
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<0>()); }
    void Trace(cppgc::Visitor *v) const override { Predicate<Expression>::Trace(v); fields_.Trace(v); }
    bool in_set_convertible() const;
    bool legacy_null_in_empty_behavior() const { return fields_.get<2>(); }
    bool nullable() const override;
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    TypeCheckResult check_input_data_types() const override;
    bool binding_matches_input() const;
    std::optional<NativeInBinding> native_binding() const { const auto &b = fields_.get<3>(); return b ? std::optional<NativeInBinding>(b->get()) : std::nullopt; }
    execution::PlanningBorrow<const In> with_native_binding(NativeInBinding) const;
    std::string node_name() const override { return "In"; }
    std::string arg_string(size_t fields) const override;
    std::string simple_string(size_t fields = 25) const override { return arg_string(fields); }
    std::string sql() const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children children) const override;
    Ptr compute_canonicalized() const override;
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::IN}; }
private:
    const Fields fields_;
};
} // namespace cspark::catalyst
