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
#include "cspark/catalyst/expressions/unevaluable.hpp"

namespace cspark::catalyst {
class NullOrdering {
public:
    static NullOrdering nulls_first() { return NullOrdering(true); }
    static NullOrdering nulls_last() { return NullOrdering(false); }
    bool is_nulls_first() const { return first_; }
    std::string sql() const { return first_ ? "NULLS FIRST" : "NULLS LAST"; }
    bool operator==(NullOrdering other) const { return first_ == other.first_; }
private:
    explicit NullOrdering(bool first) : first_(first) {}
    bool first_;
};
class SortDirection {
public:
    static SortDirection ascending() { return SortDirection(true); }
    static SortDirection descending() { return SortDirection(false); }
    bool is_ascending() const { return ascending_; }
    std::string sql() const { return ascending_ ? "ASC" : "DESC"; }
    NullOrdering default_null_ordering() const { return ascending_ ? NullOrdering::nulls_first() : NullOrdering::nulls_last(); }
    bool operator==(SortDirection other) const { return ascending_ == other.ascending_; }
private:
    explicit SortDirection(bool ascending) : ascending_(ascending) {}
    bool ascending_;
};
struct NativeOrderingBinding {
    duckdb::LogicalType input_type,prepared_type;
    bool operator==(const NativeOrderingBinding &other) const {
        return input_type.EqualsIncludingCollation(other.input_type) && prepared_type.EqualsIncludingCollation(other.prepared_type);
    }
};
class SortOrder final : public Unevaluable {
public:
    using Ordering = std::vector<std::shared_ptr<const SortOrder>>;
    SortOrder(Ptr child, SortDirection direction, NullOrdering null_ordering, Children same_order_expressions = {},std::optional<NativeOrderingBinding> binding = {});
    SortOrder(Ptr child, SortDirection direction, Children same_order_expressions = {})
        : SortOrder(std::move(child), direction, direction.default_null_ordering(), std::move(same_order_expressions)) {}
    const Ptr &child() const { return children_.front(); }
    SortDirection direction() const { return direction_; }
    NullOrdering null_ordering() const { return null_ordering_; }
    Children same_order_expressions() const { return {children_.begin() + 1, children_.end()}; }
    const Children &children() const override { return children_; }
    // A sort description is Unevaluable, even when its key is a literal.
    duckdb::LogicalType data_type() const override { return child()->data_type(); }
    bool nullable() const override { return child()->nullable(); }
    const std::optional<NativeOrderingBinding> &native_binding() const { return binding_; }
    bool binding_matches_input() const;
    std::shared_ptr<const SortOrder> with_native_binding(NativeOrderingBinding) const;
    TypeCheckResult check_input_data_types() const override;
    bool is_ascending() const { return direction_.is_ascending(); }
    bool satisfies(const SortOrder &required) const;
    static bool ordering_satisfies(const Ordering &ordering, const Ordering &required);
    std::string node_name() const override { return "SortOrder"; }
    std::string sql() const override { return child()->sql() + ' ' + direction_.sql() + ' ' + null_ordering_.sql(); }
    std::string arg_string(size_t fields) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
private:
    const Children children_;
    const SortDirection direction_;
    const NullOrdering null_ordering_;
    const std::optional<NativeOrderingBinding> binding_;
};
} // namespace cspark::catalyst
