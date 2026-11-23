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
#include "cspark/catalyst/plans/logical/hint_nodes.hpp"
namespace cspark::catalyst {
UnresolvedHint::UnresolvedHint(std::string name,Expressions parameters,Ptr child):UnaryNode(std::move(child)),name_(std::move(name)),parameters_(std::move(parameters)){
    for(const auto&e:parameters_)if(!e)throw std::invalid_argument("null UnresolvedHint parameter");
}
bool UnresolvedHint::same_parameters(const LogicalPlan&p)const{
    const auto&hint=static_cast<const UnresolvedHint&>(p);if(name_!=hint.name_||parameters_.size()!=hint.parameters_.size())return false;
    for(size_t i=0;i<parameters_.size();++i)if(!parameters_[i]->fast_equals(*hint.parameters_[i]))return false;return true;
}
size_t UnresolvedHint::parameter_hash()const{size_t hash=std::hash<std::string>{}(name_);for(const auto&e:parameters_)hash^=e->hash_code()+0x9e3779b9+(hash<<6)+(hash>>2);return hash;}
std::string UnresolvedHint::arg_string(size_t fields)const{std::string result=name_+", [";for(size_t i=0;i<std::min(fields,parameters_.size());++i){if(i)result+=", ";result+=parameters_[i]->simple_string(fields);}return result+']';}
std::string UnresolvedHint::code_arguments()const{std::string p="[";for(size_t i=0;i<parameters_.size();++i){if(i)p+=',';p+=parameters_[i]->as_code();}return quote_json(name_)+','+p+"],"+child()->as_code();}
AnyTreeNode::JsonFields UnresolvedHint::json_fields()const{std::string p="[";for(size_t i=0;i<parameters_.size();++i){if(i)p+=',';p+=parameters_[i]->to_json();}return {{"name",quote_json(name_)},{"parameters",p+']'},{"child",child()->to_json()}};}
} // namespace cspark::catalyst
