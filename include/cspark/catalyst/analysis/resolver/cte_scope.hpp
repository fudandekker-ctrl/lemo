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
#include "cspark/catalyst/analysis/resolver/identifier_map.hpp"
#include "cspark/catalyst/plans/logical/cte_operators.hpp"
#include <functional>
namespace cspark::catalyst {
class CteScope {
public:
    using Definition=std::shared_ptr<const CTERelationDef>;
    CteScope(bool is_root,bool is_opaque) : is_root_(is_root),is_opaque_(is_opaque) {}
    bool is_root() const { return is_root_; }
    bool is_opaque() const { return is_opaque_; }
    void register_cte(const std::string &,Definition);
    std::optional<Definition> get_cte(const std::string &name) const { return visible_ctes_.get(name); }
    void merge_child_scope(const CteScope &);
    std::vector<Definition> get_known_ctes() const { return known_ctes_; }
private:
    const bool is_root_,is_opaque_;
    std::vector<Definition> known_ctes_;
    IdentifierMap<Definition> visible_ctes_;
};
class CteRegistry {
public:
    CteRegistry() : stack_{std::make_shared<CteScope>(true,true)} {}
    std::shared_ptr<CteScope> current_scope() const { return stack_.back(); }
    template<class F> decltype(auto) with_new_scope(bool is_root,bool is_opaque,F &&body) {
        stack_.push_back(std::make_shared<CteScope>(is_root,is_opaque));
        // Merge may allocate: perform finally outside active unwinding, allowing
        // a merge failure to replace the body failure as in Scala's finally.
        bool closed=false;
        const auto finish=[&] {
            if (closed) return;
            const auto child=stack_.back();stack_.pop_back();closed=true;
            current_scope()->merge_child_scope(*child);
        };
        try {
            if constexpr (std::is_void_v<std::invoke_result_t<F>>) {
                std::forward<F>(body)();finish();
            } else {
                decltype(auto) result=std::forward<F>(body)();finish();return result;
            }
        } catch (...) { finish();throw; }
    }
    template<class F> decltype(auto) with_new_scope(F &&body) { return with_new_scope(false,false,std::forward<F>(body)); }
    std::optional<CteScope::Definition> resolve_cte_name(const std::string &) const;
private:
    std::vector<std::shared_ptr<CteScope>> stack_;
};
} // namespace cspark::catalyst
