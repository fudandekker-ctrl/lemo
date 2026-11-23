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
#include "cspark/catalyst/analysis/parameterized_query.hpp"
namespace cspark::catalyst {
namespace {
using Exprs = LogicalPlan::Expressions;
void validate(const Exprs &args) { if (args.empty()) throw std::invalid_argument("parameter query arguments must be nonempty"); for (const auto &e : args) if (!e) throw std::invalid_argument("null parameter argument"); }
bool equal(const Exprs &a, const Exprs &b) { if (a.size() != b.size()) return false; for (size_t i=0;i<a.size();++i) if (!a[i]->fast_equals(*b[i])) return false; return true; }
void mix(size_t &hash,size_t value) { hash ^= value + 0x9e3779b9 + (hash<<6) + (hash>>2); }
size_t hash(const Exprs &args) { size_t result=0;for (const auto &e:args) mix(result,e->hash_code());return result; }
std::string expr_json(const Exprs &args) { std::string result="[";for (const auto &e:args) { if (result.size()>1) result+=',';result+=e->to_json(); }return result+']'; }
std::string names_json(const std::vector<std::string> &names) { std::string result="[";for (const auto &n:names) { if (result.size()>1) result+=',';result+=AnyTreeNode::quote_json(n); }return result+']'; }
std::string expr_code(const Exprs &args) { std::string result="[";for (const auto &e:args) { if (result.size()>1) result+=',';result+=e->as_code(); }return result+']'; }
}
NameParameterizedQuery::NameParameterizedQuery(Ptr child,std::vector<std::string> names,Expressions values)
    : ParameterizedQuery(std::move(child)),names_(std::move(names)),values_(std::move(values)) {
    if (names_.empty()) throw std::invalid_argument("named parameter names must be nonempty"); validate(values_);
}
std::shared_ptr<const NameParameterizedQuery> NameParameterizedQuery::from_args(Ptr child,const std::unordered_map<std::string,Expression::Ptr> &args) {
    std::vector<std::string> names;Expressions values;
    for (const auto &entry:args) { names.push_back(entry.first);values.push_back(entry.second); }
    return std::make_shared<NameParameterizedQuery>(std::move(child),std::move(names),std::move(values));
}
std::string NameParameterizedQuery::arg_string(size_t) const { return names_json(names_)+", "+expr_code(values_); }
std::string NameParameterizedQuery::code_arguments() const { return child()->as_code()+','+arg_string(25); }
LogicalPlan::JsonFields NameParameterizedQuery::json_fields() const { return {{"argNames",names_json(names_)},{"argValues",expr_json(values_)}}; }
bool NameParameterizedQuery::same_parameters(const LogicalPlan &p) const { const auto &other=static_cast<const NameParameterizedQuery &>(p);return names_==other.names_&&equal(values_,other.values_); }
size_t NameParameterizedQuery::parameter_hash() const { auto result=hash(values_);for (const auto &name:names_) mix(result,std::hash<std::string>{}(name));return result; }
PosParameterizedQuery::PosParameterizedQuery(Ptr child,Expressions args) : ParameterizedQuery(std::move(child)),args_(std::move(args)) { validate(args_); }
std::string PosParameterizedQuery::arg_string(size_t) const { return expr_code(args_); }
std::string PosParameterizedQuery::code_arguments() const { return child()->as_code()+','+arg_string(25); }
LogicalPlan::JsonFields PosParameterizedQuery::json_fields() const { return {{"args",expr_json(args_)}}; }
bool PosParameterizedQuery::same_parameters(const LogicalPlan &p) const { return equal(args_,static_cast<const PosParameterizedQuery &>(p).args_); }
size_t PosParameterizedQuery::parameter_hash() const { return hash(args_); }
} // namespace cspark::catalyst
