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
#include "cspark/catalyst/expressions/attribute_set.hpp"
namespace cspark::catalyst {
class AttributeScopeStack final : public execution::PlanningHeapObject {
    using Scopes=std::vector<AttributeSetStored>;
    struct GCArgs{std::tuple<Scopes> fields;};friend struct NodeFactory<AttributeScopeStack>;
    static GCArgs prepare(PlanningOwnerAccess &access){Scopes scopes;scopes.push_back(FieldCodec<AttributeSet>::store(access,AttributeSet{}));return {{std::move(scopes)}};}
public:
    AttributeScopeStack(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);fields_.Trace(v);}
    AttributeSet top()const{auto access=CurrentAccess::get();return FieldRead<AttributeSetStored>::read(access,fields_.get<0>().back());}
    void overwrite_top(const std::vector<AttributePtr> &attributes)const{
        auto access=CurrentAccess::get();auto value=AttributeSet::from_expressions(std::vector<Expression::Ptr>(attributes.begin(),attributes.end()));
        fields_.get<0>().back()=FieldCodec<AttributeSet>::store(access,std::move(value));
    }
    template<class F>void with_new_scope(F &&body)const{
        auto access=CurrentAccess::get();auto &scopes=fields_.get<0>();scopes.push_back(FieldCodec<AttributeSet>::store(access,AttributeSet{}));
        struct Pop{Scopes &scopes;~Pop(){scopes.pop_back();}}pop{scopes};std::forward<F>(body)();
    }
private:mutable PlanningFields<Scopes> fields_;
};
} // namespace cspark::catalyst
