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
class InSet final : public Predicate<UnaryExpression> {
public:
    InSet(Ptr child, std::shared_ptr<const LiteralValueSet> hset,
        bool legacy_null_in_empty_behavior = false, std::optional<NativeInBinding> binding = {});
    InSet(Ptr child, LiteralValueSet hset, bool legacy_null_in_empty_behavior = false,
        std::optional<NativeInBinding> binding = {});
    const LiteralValueSet &hset() const { return *hset_; }
    const std::shared_ptr<const LiteralValueSet> &hset_ptr() const { return hset_; }
    bool legacy_null_in_empty_behavior() const { return legacy_null_in_empty_behavior_; }
    bool nullable() const override { return child()->nullable() || hset_->has_null(); }
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    TypeCheckResult check_input_data_types() const override;
    bool binding_matches_input() const;
    const std::optional<NativeInBinding> &native_binding() const { return binding_; }
    std::shared_ptr<const InSet> with_native_binding(NativeInBinding) const;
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
    const std::shared_ptr<const LiteralValueSet> hset_;
    const bool legacy_null_in_empty_behavior_;
    const std::optional<NativeInBinding> binding_;
};
} // namespace cspark::catalyst
