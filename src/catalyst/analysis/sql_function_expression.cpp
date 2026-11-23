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
#include "cspark/catalyst/analysis/sql_function_expression.hpp"
namespace cspark::catalyst {
namespace {
bool same_inputs(const Expression::Children &a,const Expression::Children &b) {
    if(a.size()!=b.size())return false;
    for(size_t i=0;i<a.size();++i)if(!a[i]->fast_equals(*b[i]))return false;return true;
}
size_t inputs_hash(size_t h,const Expression::Children &inputs) {
    for(const auto &e:inputs)h^=e->hash_code()+(h<<6)+(h>>2);return h;
}
std::string display(const std::string &name,const Expression::Children &inputs,bool sql) {
    std::string s=name+"(";for(size_t i=0;i<inputs.size();++i){if(i)s+=", ";s+=sql?inputs[i]->sql():inputs[i]->simple_string();}return s+")";
}
void require_inputs(const Expression::Children &inputs) { for(const auto &e:inputs)if(!e)throw std::invalid_argument("null SQL function input"); }
}
SQLFunctionExpression::SQLFunctionExpression(std::string name,std::shared_ptr<const SQLFunction> function,Children inputs,std::optional<AnnotatedType> return_type)
    : name_(std::move(name)),function_(std::move(function)),inputs_(std::move(inputs)),return_type_(std::move(return_type)) {
    if(!function_)throw std::invalid_argument("SQL function descriptor is missing");require_inputs(inputs_);
}
Expression::Ptr SQLFunctionExpression::copy_with_children(Children inputs) const { return std::make_shared<SQLFunctionExpression>(name_,function_,std::move(inputs),return_type_); }
bool SQLFunctionExpression::same_parameters(const Expression &e) const {
    const auto &o=static_cast<const SQLFunctionExpression &>(e);return name_==o.name_ && *function_==*o.function_ && return_type_==o.return_type_;
}
size_t SQLFunctionExpression::parameter_hash() const {
    size_t h=function_->hash_code()^std::hash<std::string>{}(name_);if(return_type_)h^=return_type_->native_type.Hash()^type_annotations_hash(return_type_->annotations);return h;
}
std::string SQLFunctionExpression::arg_string(size_t) const { return display(name_,inputs_,false); }
SQLScalarFunction::SQLScalarFunction(std::shared_ptr<const SQLFunction> function,Children inputs,Ptr child)
    : UnevaluableExpression<UnaryExpression>(std::move(child)),function_(std::move(function)),inputs_(std::move(inputs)) {
    if(!function_)throw std::invalid_argument("SQL scalar function descriptor is missing");require_inputs(inputs_);
}
Expression::Ptr SQLScalarFunction::copy_with_children(Children children) const { return std::make_shared<SQLScalarFunction>(function_,inputs_,children.at(0)); }
Expression::Ptr SQLScalarFunction::compute_canonicalized() const { return std::make_shared<SQLScalarFunction>(function_,Children{},child()->canonicalized()); }
bool SQLScalarFunction::same_parameters(const Expression &e) const {
    const auto &o=static_cast<const SQLScalarFunction &>(e);return *function_==*o.function_ && same_inputs(inputs_,o.inputs_);
}
size_t SQLScalarFunction::parameter_hash() const { return inputs_hash(function_->hash_code(),inputs_); }
std::string SQLScalarFunction::arg_string(size_t) const { return display(function_->name().to_string(),inputs_,false); }
std::string SQLScalarFunction::sql() const { return display(function_->name().to_string(),inputs_,true); }
} // namespace cspark::catalyst
