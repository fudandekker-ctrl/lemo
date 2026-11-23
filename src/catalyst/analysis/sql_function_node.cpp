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
#include "cspark/catalyst/analysis/sql_function_node.hpp"
#include "cspark/catalyst/errors/query_compilation_errors.hpp"
namespace cspark::catalyst {
SQLFunctionNode::SQLFunctionNode(std::shared_ptr<const SQLFunction> function,Ptr child) : UnaryNode(std::move(child)),function_(std::move(function)) {
    if(!function_)throw std::invalid_argument("SQL function descriptor is missing");
    if(this->child()->tree_pattern_bits().contains_pattern(TreePattern::FUNCTION_TABLE_RELATION_ARGUMENT_EXPRESSION))
        throw QueryCompilationErrors::table_valued_arguments_not_yet_implemented_for_sql_functions("call",FunctionIdentifier(function_->name().func_name).quoted_string());
}
LogicalPlan::Ptr SQLFunctionNode::copy_with_expressions(Expressions e) const {
    if(!e.empty())throw std::invalid_argument("SQLFunctionNode has no expressions");return std::make_shared<SQLFunctionNode>(function_,child());
}
LogicalPlan::Ptr SQLFunctionNode::copy_with_children(Children c) const { return std::make_shared<SQLFunctionNode>(function_,c.at(0)); }
SQLTableFunction::SQLTableFunction(std::string name,std::shared_ptr<const SQLFunction> function,Expressions inputs,Attributes output)
    : name_(std::move(name)),function_(std::move(function)),inputs_(std::move(inputs)),output_(std::move(output)) {
    if(!function_)throw std::invalid_argument("SQL table function descriptor is missing");
    for(const auto &e:inputs_) {
        if(!e)throw std::invalid_argument("null SQL table function input");
        if(e->tree_pattern_bits().contains_pattern(TreePattern::FUNCTION_TABLE_RELATION_ARGUMENT_EXPRESSION))
            throw QueryCompilationErrors::table_valued_arguments_not_yet_implemented_for_sql_functions("call",FunctionIdentifier(name_).quoted_string());
    }
    for(const auto &a:output_)if(!a)throw std::invalid_argument("null SQL table function output");
}
LogicalPlan::Expressions SQLTableFunction::expression_arguments() const {
    auto result=inputs_;result.insert(result.end(),output_.begin(),output_.end());return result;
}
LogicalPlan::Ptr SQLTableFunction::copy_with_expressions(Expressions e) const {
    if(e.size()!=inputs_.size()+output_.size())throw std::invalid_argument("SQL table function expression arity");
    Expressions inputs(e.begin(),e.begin()+inputs_.size());Attributes output;
    for(size_t i=inputs_.size();i<e.size();++i) {
        auto a=std::dynamic_pointer_cast<const Attribute>(e[i]);if(!a)throw std::invalid_argument("SQL table function output requires Attribute");output.push_back(std::move(a));
    }
    return std::make_shared<SQLTableFunction>(name_,function_,std::move(inputs),std::move(output));
}
LogicalPlan::Ptr SQLTableFunction::copy_with_children(Children c) const {
    if(!c.empty())throw std::invalid_argument("SQLTableFunction is a leaf");return std::make_shared<SQLTableFunction>(name_,function_,inputs_,output_);
}
bool SQLTableFunction::same_parameters(const LogicalPlan &p) const {
    const auto &o=static_cast<const SQLTableFunction &>(p);
    if(name_!=o.name_ || !(*function_==*o.function_) || inputs_.size()!=o.inputs_.size() || output_.size()!=o.output_.size())return false;
    for(size_t i=0;i<inputs_.size();++i)if(!inputs_[i]->fast_equals(*o.inputs_[i]))return false;
    for(size_t i=0;i<output_.size();++i)if(!output_[i]->fast_equals(*o.output_[i]))return false;return true;
}
size_t SQLTableFunction::parameter_hash() const {
    size_t h=function_->hash_code()^std::hash<std::string>{}(name_);
    for(const auto &e:expression_arguments())h^=e->hash_code()+(h<<6)+(h>>2);return h;
}
} // namespace cspark::catalyst
