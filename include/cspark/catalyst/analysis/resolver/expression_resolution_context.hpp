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
#include "cspark/catalyst/trees/planning_fields.hpp"
namespace cspark::catalyst {
class ExpressionResolutionContext final : public execution::PlanningHeapObject {
    struct GCArgs{std::tuple<bool,bool,bool> fields;};friend struct NodeFactory<ExpressionResolutionContext>;
    static GCArgs prepare(PlanningOwnerAccess &,bool aggregate=false,bool attribute=false,bool lateral=false){return {{aggregate,attribute,lateral}};}
public:
    ExpressionResolutionContext(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);fields_.Trace(v);}
    bool has_aggregate_expressions_in_a_subtree()const{return fields_.get<0>();}
    bool has_attribute_in_a_subtree()const{return fields_.get<1>();}
    bool has_lateral_column_alias()const{return fields_.get<2>();}
    void mark_aggregate_expressions()const{fields_.get<0>()=true;}
    void mark_attribute()const{fields_.get<1>()=true;}
    void mark_lateral_column_alias()const{fields_.get<2>()=true;}
    void merge(const ExpressionResolutionContext &other)const{fields_.get<0>()|=other.has_aggregate_expressions_in_a_subtree();fields_.get<1>()|=other.has_attribute_in_a_subtree();fields_.get<2>()|=other.has_lateral_column_alias();}
private:mutable PlanningFields<bool,bool,bool> fields_;
};
} // namespace cspark::catalyst
