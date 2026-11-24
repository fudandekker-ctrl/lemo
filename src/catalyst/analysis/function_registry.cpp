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
#include "cspark/catalyst/analysis/function_registry.hpp"
namespace cspark::catalyst {
namespace {
class BuiltinOperatorMetadata final : public execution::PlanningHeapObject {
    using Entries=std::map<std::string,cppgc::Member<const ExpressionInfo>>;
    struct GCArgs { std::tuple<Entries> fields; };
    friend struct NodeFactory<BuiltinOperatorMetadata>;
    static GCArgs prepare(PlanningOwnerAccess &access) {
        Entries operators;
        const auto add=[&](const std::string &name,const std::string &usage) {
            auto info=NodeFactory<ExpressionInfo>::make(access,std::nullopt,std::nullopt,name,usage,"","","","","","","built-in");
            operators.emplace(name,access.member(info));
        };
        add("<>","expr1 <> expr2 - Returns true if `expr1` is not equal to `expr2`.");
        add("!=","expr1 != expr2 - Returns true if `expr1` is not equal to `expr2`.");
        add("case","CASE expr1 WHEN expr2 THEN expr3 [WHEN expr4 THEN expr5]* [ELSE expr6] END "
            "- When `expr1` = `expr2`, returns `expr3`; when `expr1` = `expr4`, return `expr5`; else return `expr6`.");
        add("||","expr1 || expr2 - Returns the concatenation of `expr1` and `expr2`.");
        return {{std::move(operators)}};
    }
public:
    BuiltinOperatorMetadata(PlanningOwnerAccess &access,GCArgs &&args) noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor);fields_.Trace(visitor); }
    std::map<std::string,FunctionRegistry::Info> operators() const {
        auto access=CurrentAccess::get();std::map<std::string,FunctionRegistry::Info> result;
        for (const auto &entry:fields_.get<0>()) result.emplace(entry.first,access.local(entry.second));
        return result;
    }
private:
    PlanningFields<Entries> fields_;
};
}
std::map<std::string,FunctionRegistry::Info> FunctionRegistry::builtin_operators() {
    auto access=CurrentAccess::get();
    const auto metadata=access.host_service<BuiltinOperatorMetadata>("analysis.builtin_operator_metadata",[](PlanningOwnerAccess &a){return NodeFactory<BuiltinOperatorMetadata>::make(a);});
    return metadata->operators();
}
} // namespace cspark::catalyst
