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
#include "lemo/execution/aggregate/base_aggregate_exec.hpp"
#include "lemo/catalyst/expressions/planning_native_values.hpp"
namespace lemo::execution::aggregate {
// Backend qualification replacing source UnsafeRow mutability/binary-stability
// checks. Immutable type facts only, never an engine context or callable kernel.
struct HashAggregateSupport {
    std::vector<catalyst::AnnotatedType> grouping_types, buffer_types;
    std::string engine_build;
    int32_t dialect = -1;
    bool supported = false;
    // The same native types can have different grouping and error semantics.
    std::string binding_environment;
    bool operator==(const HashAggregateSupport &other) const {
        return supported==other.supported && grouping_types==other.grouping_types && buffer_types==other.buffer_types &&
            engine_build==other.engine_build && dialect==other.dialect && binding_environment==other.binding_environment;
    }
};
class HashAggregateExec final : public BaseAggregateExec<> {
public:
    using Base=BaseAggregateExec<>;
private:
    using StoredExpressions = std::vector<cppgc::Member<const catalyst::Expression>>;
    using StoredNamed = std::vector<cppgc::Member<const catalyst::NamedExpression>>;
    using StoredAggregates = std::vector<cppgc::Member<const catalyst::AggregateExpression>>;
    using StoredAttributes = std::vector<cppgc::Member<const catalyst::Attribute>>;
    using Stored = std::tuple<std::optional<StoredExpressions>, bool, std::optional<int32_t>,
        StoredNamed, StoredAggregates, StoredAttributes, int32_t, StoredNamed, catalyst::QualifiedNative<HashAggregateSupport>, bool>;
    struct GCArgs { GCBase base; Stored fields; };
    struct Prepared { GCArgs args; };
    friend struct catalyst::NodeFactory<HashAggregateExec>;
    static Prepared prepare(PlanningOwnerAccess &, std::optional<Expressions>, bool, std::optional<int32_t>, NamedList, AggregateList, Attributes, int32_t, NamedList, Ptr, HashAggregateSupport, catalyst::AliasProjectionOptions = {}, bool = false);
public:
    HashAggregateExec(PlanningOwnerAccess &, GCArgs &&) noexcept;
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
    std::optional<Expressions> required_child_distribution_expressions() const override {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<std::optional<StoredExpressions>>::read(access, std::get<0>(fields_.get<0>()));
    }
    bool is_streaming() const override { return std::get<1>(fields_.get<0>()); }
    bool require_all_cluster_keys_for_distribution() const override { return std::get<9>(fields_.get<0>()); }
    std::optional<int32_t> num_shuffle_partitions() const override { return std::get<2>(fields_.get<0>()); }
    NamedList grouping_expressions() const override {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<StoredNamed>::read(access, std::get<3>(fields_.get<0>()));
    }
    AggregateList aggregate_expressions() const override {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<StoredAggregates>::read(access, std::get<4>(fields_.get<0>()));
    }
    Attributes aggregate_attributes() const override {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<StoredAttributes>::read(access, std::get<5>(fields_.get<0>()));
    }
    int32_t initial_input_buffer_offset() const override { return std::get<6>(fields_.get<0>()); }
    NamedList result_expressions() const override {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<StoredNamed>::read(access, std::get<7>(fields_.get<0>()));
    }
    const HashAggregateSupport &native_support() const { return std::get<8>(fields_.get<0>()).get(); }
    Attributes all_attributes() const override;
    std::string node_name() const override { return "HashAggregate"; }
    std::string simple_string(int32_t fields=25) const override;
    std::string verbose_string(int32_t fields=25) const override;
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    PlanningRDD::Ptr do_execute() const override;
private:
    catalyst::PlanningFields<Stored> fields_;

};
} // namespace lemo::execution::aggregate

namespace lemo::catalyst {
template<> struct NativeQualification<execution::aggregate::HashAggregateSupport> {
    static execution::aggregate::HashAggregateSupport prepare(execution::aggregate::HashAggregateSupport support) {
        const auto own_types = [](std::vector<AnnotatedType> &types) {
            std::vector<AnnotatedType> owned;
            owned.reserve(types.size());
            for (const auto &type : types) owned.push_back(NativeQualification<AnnotatedType>::prepare(type));
            types.swap(owned);
        };
        own_types(support.grouping_types);
        own_types(support.buffer_types);
        return support;
    }
    static void validate(const execution::aggregate::HashAggregateSupport &support) {
        if (!support.supported || support.engine_build.empty() || support.dialect < 0)
            throw std::invalid_argument("HashAggregate requires qualified native type facts");
    }
};
}
