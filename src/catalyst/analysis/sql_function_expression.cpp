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
template<class A, class B> bool same_inputs(const A &a,const B &b) {
    if(a.size()!=b.size())return false;
    for(size_t i=0;i<a.size();++i)if(!a[i]->fast_equals(*b[i]))return false;return true;
}
template<class Inputs> size_t inputs_hash(size_t h,const Inputs &inputs) {
    for(const auto &e:inputs)h^=e->hash_code()+(h<<6)+(h>>2);return h;
}
template<class Inputs> std::string display(const std::string &name,const Inputs &inputs,bool sql) {
    std::string s=name+"(";for(size_t i=0;i<inputs.size();++i){if(i)s+=", ";s+=sql?inputs[i]->sql():inputs[i]->simple_string();}return s+")";
}
void require_inputs(const Expression::Children &inputs) { for(const auto &e:inputs)if(!e)throw std::invalid_argument("null SQL function input"); }
}
SQLFunctionExpression::Prepared SQLFunctionExpression::prepare_parts(PlanningOwnerAccess &access, PreparedOrigin &&origin,
    std::string name, PlanningSQLFunctionValue function, Children inputs, std::optional<AnnotatedType> return_type) {
    std::vector<cppgc::Member<const Expression>> stored;
    stored.reserve(inputs.size());
    for (const auto &input : inputs) stored.push_back(access.member(input));
    std::optional<QualifiedNative<AnnotatedType>> type;
    if (return_type) type.emplace(qualify_native(*return_type));
    return {{std::move(origin), Fields(std::make_tuple(std::move(name), qualify_native(std::move(function)), std::move(stored), std::move(type)))}};
}
SQLFunctionExpression::Prepared SQLFunctionExpression::prepare(PlanningOwnerAccess &access, std::string name,
    std::shared_ptr<const SQLFunction> function, Children inputs, std::optional<AnnotatedType> return_type) {
    auto origin = capture_origin();
    if (!function) throw std::invalid_argument("SQL function descriptor is missing");
    require_inputs(inputs);
    return prepare_parts(access, std::move(origin), std::move(name), PlanningSQLFunctionValue(*function), std::move(inputs), std::move(return_type));
}
SQLFunctionExpression::Prepared SQLFunctionExpression::prepare(PlanningOwnerAccess &access, std::string name,
    PlanningSQLFunctionValue function, Children inputs, std::optional<AnnotatedType> return_type) {
    auto origin = capture_origin();
    require_inputs(inputs);
    return prepare_parts(access, std::move(origin), std::move(name), std::move(function), std::move(inputs), std::move(return_type));
}
Expression::Ptr SQLFunctionExpression::copy_with_children(Children inputs) const { auto access = execution::CurrentAccess::get(); return NodeFactory<SQLFunctionExpression>::make(access, name(), fields_.get<1>().get(), std::move(inputs), return_type()); }
bool SQLFunctionExpression::same_parameters(const Expression &e) const {
    const auto &o=static_cast<const SQLFunctionExpression &>(e);return name()==o.name() && *function()==*o.function() && return_type()==o.return_type();
}
size_t SQLFunctionExpression::parameter_hash() const {
    size_t h=function()->hash_code()^std::hash<std::string>{}(name());if(return_type())h^=return_type()->native_type.Hash()^type_annotations_hash(return_type()->annotations);return h;
}
std::string SQLFunctionExpression::arg_string(size_t) const { return display(name(),this->inputs(),false); }
SQLScalarFunction::Prepared SQLScalarFunction::prepare_parts(PlanningOwnerAccess &access, PreparedOrigin &&origin,
    UnaryLike<Expression>::PreparedChildren &&children, PlanningSQLFunctionValue function, Children inputs) {
    std::vector<cppgc::Member<const Expression>> stored;
    stored.reserve(inputs.size());
    for (const auto &input : inputs) stored.push_back(access.member(input));
    return {{std::move(origin), std::move(children), Fields(std::make_tuple(qualify_native(std::move(function)), std::move(stored)))}};
}
SQLScalarFunction::Prepared SQLScalarFunction::prepare(PlanningOwnerAccess &access, std::shared_ptr<const SQLFunction> function,
    Children inputs, Ptr child) {
    auto origin = capture_origin();
    auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(child)});
    if (!function) throw std::invalid_argument("SQL scalar function descriptor is missing");
    require_inputs(inputs);
    return prepare_parts(access, std::move(origin), std::move(children), PlanningSQLFunctionValue(*function), std::move(inputs));
}
SQLScalarFunction::Prepared SQLScalarFunction::prepare(PlanningOwnerAccess &access, PlanningSQLFunctionValue function,
    Children inputs, Ptr child) {
    auto origin = capture_origin();
    auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(child)});
    require_inputs(inputs);
    return prepare_parts(access, std::move(origin), std::move(children), std::move(function), std::move(inputs));
}
Expression::Ptr SQLScalarFunction::copy_with_children(Children children) const { auto access = execution::CurrentAccess::get(); return NodeFactory<SQLScalarFunction>::make(access, fields_.get<0>().get(), Children(this->inputs().begin(), this->inputs().end()), children.at(0)); }
Expression::Ptr SQLScalarFunction::compute_canonicalized() const { auto access = execution::CurrentAccess::get(); return NodeFactory<SQLScalarFunction>::make(access, fields_.get<0>().get(), Children{}, child()->canonicalized()); }
bool SQLScalarFunction::same_parameters(const Expression &e) const {
    const auto &o=static_cast<const SQLScalarFunction &>(e);return *function()==*o.function() && same_inputs(this->inputs(),o.inputs());
}
size_t SQLScalarFunction::parameter_hash() const { return inputs_hash(function()->hash_code(),this->inputs()); }
std::string SQLScalarFunction::arg_string(size_t) const { return display(function()->name().to_string(),this->inputs(),false); }
std::string SQLScalarFunction::sql() const { return display(function()->name().to_string(),this->inputs(),true); }
} // namespace cspark::catalyst
