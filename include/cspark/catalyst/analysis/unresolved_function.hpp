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
private:
    using Fields = PlanningFields<std::vector<std::string>, std::vector<cppgc::Member<const Expression>>, bool,
        std::optional<cppgc::Member<const Expression>>, bool, std::vector<cppgc::Member<const SortOrder>>, bool,
        std::vector<cppgc::Member<const Expression>>>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<UnresolvedFunction>;
    static Prepared prepare(PlanningOwnerAccess &, std::vector<std::string>, Children, bool,
        std::optional<Ptr> = {}, bool = false, SortOrder::Ordering = {}, bool = false);
public:
    UnresolvedFunction(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Unevaluable(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    const auto &name_parts() const { return fields_.get<0>(); }
    PlanningChildrenView<const Expression> arguments() const { return member_view(fields_.get<1>()); }
    bool is_distinct() const { return fields_.get<2>(); }
    std::optional<Ptr> filter() const { auto access = execution::CurrentAccess::get(); const auto &f = fields_.get<3>(); return f ? std::optional<Ptr>(access.local(*f)) : std::nullopt; }
    bool ignore_nulls() const { return fields_.get<4>(); }
    PlanningChildrenView<const SortOrder> ordering_within_group() const { return member_view(fields_.get<5>()); }
    bool is_internal() const { return fields_.get<6>(); }
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<7>()); }
    void Trace(cppgc::Visitor *v) const override { Unevaluable::Trace(v); fields_.Trace(v); }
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
    const Fields fields_;
};
} // namespace cspark::catalyst
