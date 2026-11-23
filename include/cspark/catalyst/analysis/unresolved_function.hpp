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
#include "cspark/catalyst/expressions/sort_order.hpp"
namespace cspark::catalyst {
class UnresolvedFunction final : public Unevaluable {
public:
    UnresolvedFunction(std::vector<std::string> name_parts, Children arguments, bool is_distinct,
        std::optional<Ptr> filter = {}, bool ignore_nulls = false, SortOrder::Ordering ordering_within_group = {}, bool is_internal = false);
    const auto &name_parts() const { return name_parts_; }
    const Children &arguments() const { return arguments_; }
    bool is_distinct() const { return is_distinct_; }
    const std::optional<Ptr> &filter() const { return filter_; }
    bool ignore_nulls() const { return ignore_nulls_; }
    const SortOrder::Ordering &ordering_within_group() const { return ordering_; }
    bool is_internal() const { return is_internal_; }
    const Children &children() const override { return children_; }
    bool resolved() const override { return false; }
    duckdb::LogicalType data_type() const override { throw std::logic_error("unresolved function: dataType"); }
    bool nullable() const override { throw std::logic_error("unresolved function: nullable"); }
    std::string pretty_name() const override;
    std::string node_name() const override { return "UnresolvedFunction"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::UNRESOLVED_FUNCTION}; }
private:
    const std::vector<std::string> name_parts_;
    const Children arguments_;
    const bool is_distinct_;
    const std::optional<Ptr> filter_;
    const bool ignore_nulls_;
    const SortOrder::Ordering ordering_;
    const bool is_internal_;
    const Children children_;
};
} // namespace cspark::catalyst
