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
#include "cspark/catalyst/optimizer/replace_current_like.hpp"
#include "cspark/catalyst/expressions/current_context.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/current_user_context.hpp"
#include "cspark/catalyst/catalog/identifier.hpp"
namespace cspark::catalyst {
LogicalPlan::Ptr ReplaceCurrentLike::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null current-context plan");
    std::optional<std::string> current_namespace,current_catalog,current_user;
    return plan->transform_all_expressions_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::CURRENT_LIKE);
    },unknown_rule_id,[&](const Expression::Ptr &e)->std::optional<Expression::Ptr> {
        if (CurrentAccess::get().cast<const CurrentDatabase>(e)) {
            if (!current_namespace) {
                auto parts=catalog()->current_namespace();
                if (parts.empty()) current_namespace="";
                else {
                    auto last=std::move(parts.back()); parts.pop_back();
                    current_namespace=Identifier::of(std::move(parts),std::move(last))->to_string();
                }
            }
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value(*current_namespace)); }();
        }
        if (CurrentAccess::get().cast<const CurrentCatalog>(e)) {
            if (!current_catalog) {
                const auto catalog=this->catalog()->current_catalog();
                if (!catalog) throw std::logic_error("CatalogManager returned no current catalog");
                current_catalog=catalog->name();
            }
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value(*current_catalog)); }();
        }
        if (CurrentAccess::get().cast<const CurrentUser>(e)) {
            if (!current_user) current_user=CurrentUserContext::get_current_user();
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value(*current_user)); }();
        }
        return {};
    });
}
} // namespace cspark::catalyst
