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
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/catalyst/plans/logical/hints.hpp"

namespace cspark::catalyst {
class UnresolvedHint final:public UnaryNode {
public:
    UnresolvedHint(std::string name,Expressions parameters,Ptr child);
    const std::string &name()const{return name_;}
    const Expressions &parameters()const{return parameters_;}
    bool resolved()const override{return child()->resolved();}
    Attributes output()const override{return child()->output();}
    std::string node_name()const override{return "UnresolvedHint";}
    std::string arg_string(size_t)const override;
    std::string code_arguments()const override;
    JsonFields json_fields()const override;
protected:
    Expressions expression_arguments()const override{return parameters_;}
    Ptr copy_with_expressions(Expressions e)const override{return std::make_shared<UnresolvedHint>(name_,std::move(e),child());}
    Ptr copy_with_children(Children c)const override{return std::make_shared<UnresolvedHint>(name_,parameters_,c.at(0));}
    bool same_parameters(const LogicalPlan&)const override;
    size_t parameter_hash()const override;
    std::vector<TreePattern>node_patterns()const final{return {TreePattern::UNRESOLVED_HINT};}
private:const std::string name_;const Expressions parameters_;
};
class ResolvedHint final:public UnaryNode {
public:
    explicit ResolvedHint(Ptr child,HintInfo hints={}):UnaryNode(std::move(child)),hints_(std::move(hints)){}
    const HintInfo&hints()const{return hints_;}
    Attributes output()const override{return child()->output();}
    std::string node_name()const override{return "ResolvedHint";}
    std::string arg_string(size_t)const override{return hints_.to_string();}
    std::string code_arguments()const override{return child()->as_code()+','+hints_.to_string();}
    JsonFields json_fields()const override{return {{"child",child()->to_json()},{"hints",quote_json(hints_.to_string())}};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_expressions(Expressions e)const override{if(!e.empty())throw std::invalid_argument("ResolvedHint has no expressions");return std::make_shared<ResolvedHint>(child(),hints_);}
    Ptr copy_with_children(Children c)const override{return std::make_shared<ResolvedHint>(c.at(0),hints_);}
    bool same_parameters(const LogicalPlan&p)const override{return hints_==static_cast<const ResolvedHint&>(p).hints_;}
    size_t parameter_hash()const override{return hints_.strategy?std::hash<std::string>{}(hints_.strategy->display_name())+1:0;}
    Ptr do_canonicalize()const override{return child()->canonicalized();}
private:const HintInfo hints_;
};
} // namespace cspark::catalyst
