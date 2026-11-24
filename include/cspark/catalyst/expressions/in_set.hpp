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
#include "cspark/catalyst/expressions/in.hpp"
#include <duckdb/common/types/value.hpp>
#include <unordered_set>

namespace cspark::catalyst {
// Immutable raw constant-description set, not a runtime SQL membership index.
// Identity is the native BoundConstantExpression contract (as for Literal),
// with exact native type/collation. No collation keys replace these values.
class LiteralValueSet final {
private:
    struct Hash { size_t operator()(const duckdb::Value &) const; };
    struct Equal { bool operator()(const duckdb::Value &, const duckdb::Value &) const; };
    using Storage = std::unordered_set<duckdb::Value, Hash, Equal>;
public:
    using const_iterator = Storage::const_iterator;
    explicit LiteralValueSet(std::vector<duckdb::Value> values = {});
    LiteralValueSet(const LiteralValueSet &) = default;
    LiteralValueSet(LiteralValueSet &&) = default;
    LiteralValueSet &operator=(const LiteralValueSet &) = delete;
    LiteralValueSet &operator=(LiteralValueSet &&) = delete;
    size_t size() const;
    bool empty() const { return size() == 0; }
    bool has_null() const;
    bool contains_literal(const duckdb::Value &) const;
    const_iterator begin() const;
    const_iterator end() const;
    bool operator==(const LiteralValueSet &) const;
    size_t hash_code() const;
private:
    struct Data;
    const std::shared_ptr<const Data> data_;
};
class InSet;
// Only InSet preparation can create a payload owner. Copying this value
// preserves the already normalized immutable set identity without accepting a
// caller control block. External LiteralValueSet inputs are rebuilt first.
class NativeLiteralValueSetPayload final {
public:
    NativeLiteralValueSetPayload(const NativeLiteralValueSetPayload &) noexcept = default;
    NativeLiteralValueSetPayload(NativeLiteralValueSetPayload &&) noexcept = default;
    const std::shared_ptr<const LiteralValueSet> &value() const { return value_; }
private:
    friend class InSet;
    explicit NativeLiteralValueSetPayload(LiteralValueSet value)
        : value_(std::make_shared<const LiteralValueSet>(std::move(value))) {}
    std::shared_ptr<const LiteralValueSet> value_;
};
template<> struct NativeQualification<NativeLiteralValueSetPayload> {
    static NativeLiteralValueSetPayload prepare(NativeLiteralValueSetPayload value) {
        // Only InSet can construct this payload after normalizing each Value.
        // Rewrites reuse that owned payload rather than changing set identity.
        validate(value);
        return value;
    }
    static void validate(const NativeLiteralValueSetPayload &value) {
        for (const auto &literal : *value.value()) NativeQualification<duckdb::Value>::validate(literal);
    }
};
class InSet final : public Predicate<UnaryExpression> {
    using Fields = PlanningFields<QualifiedNative<NativeLiteralValueSetPayload>, bool,
        std::optional<QualifiedNative<NativeInBinding>>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; Fields fields; };
    struct Prepared { GCArgs args; Children pins; };
    friend struct NodeFactory<InSet>;
    static Prepared prepare(execution::PlanningOwnerAccess &, Ptr, std::shared_ptr<const LiteralValueSet>,
                            bool = false, std::optional<NativeInBinding> = {});
    static Prepared prepare(execution::PlanningOwnerAccess &, Ptr, NativeLiteralValueSetPayload,
                            bool, std::optional<NativeInBinding>);
    static Prepared prepare(execution::PlanningOwnerAccess &, Ptr, LiteralValueSet,
                            bool = false, std::optional<NativeInBinding> = {});
public:
    InSet(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Predicate(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const LiteralValueSet &hset() const { return *hset_ptr(); }
    const std::shared_ptr<const LiteralValueSet> &hset_ptr() const { return fields_.get<0>().get().value(); }
    bool legacy_null_in_empty_behavior() const { return fields_.get<1>(); }
    bool nullable() const override { return child()->nullable() || hset().has_null(); }
    void Trace(cppgc::Visitor *v) const override { Predicate<UnaryExpression>::Trace(v); fields_.Trace(v); }
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    TypeCheckResult check_input_data_types() const override;
    bool binding_matches_input() const;
    std::optional<NativeInBinding> native_binding() const { const auto &b = fields_.get<2>(); return b ? std::optional<NativeInBinding>(b->get()) : std::nullopt; }
    execution::PlanningBorrow<const InSet> with_native_binding(NativeInBinding) const;
    std::string node_name() const override { return "InSet"; }
    std::string arg_string(size_t fields) const override;
    std::string simple_string(size_t fields = 25) const override { return arg_string(fields); }
    std::string sql() const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::INSET}; }
private:
    const Fields fields_;
};
} // namespace cspark::catalyst
