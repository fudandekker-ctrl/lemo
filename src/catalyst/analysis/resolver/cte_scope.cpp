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
#include "cspark/catalyst/analysis/resolver/cte_scope.hpp"
namespace cspark::catalyst {
void CteScope::register_cte(const std::string &name,Definition definition) const {
    auto access=CurrentAccess::get();fields_.get<2>().push_back(access.member(definition));
    const auto key=IdentifierMap<bool>{}.map_key(name);fields_.get<3>().insert_or_assign(key,access.member(definition));
}
void CteScope::merge_child_scope(const CteScope &child) const {
    if (!child.is_root()) {
        const auto definitions=child.get_known_ctes();
        auto access=CurrentAccess::get();std::vector<cppgc::Member<const CTERelationDef>> stored;stored.reserve(definitions.size());
        for (const auto &definition:definitions)stored.push_back(access.member(definition));
        auto &known=fields_.get<2>();known.insert(known.end(),stored.begin(),stored.end());
    }
}
std::optional<CteScope::Definition> CteRegistry::resolve_cte_name(const std::string &name) const {
    std::optional<CteScope::Definition> result;
    auto access=CurrentAccess::get();const auto &stack=fields_.get<0>();
    for (auto it=stack.rbegin();it!=stack.rend();++it) {
        const auto scope=access.local(*it);result=scope->get_cte(name);
        if (result || scope->is_opaque()) break;
    }
    return result;
}
} // namespace cspark::catalyst
