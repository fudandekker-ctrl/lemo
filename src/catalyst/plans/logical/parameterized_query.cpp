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
NameParameterizedQuery::GCArgs NameParameterizedQuery::prepare(PlanningOwnerAccess &access, Ptr child,
        std::vector<std::string> names, Expressions values) {
    Children raw_children{std::move(child)};
    auto origin = capture_origin();
    auto children = UnaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children));
    if (names.empty()) throw std::invalid_argument("named parameter names must be nonempty");
    validate(values);
    StoredValues stored;
    stored.reserve(values.size());
    for (const auto &value : values) stored.push_back(access.member(value));
    return {std::move(origin), std::move(children), {std::move(names), std::move(stored)}};
}
NameParameterizedQuery::NameParameterizedQuery(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : ParameterizedQuery(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
LogicalPlan::Expressions NameParameterizedQuery::arg_values() const {
    auto access = CurrentAccess::get();
    Expressions values;
    values.reserve(fields_.get<1>().size());
    for (const auto &value : fields_.get<1>()) values.push_back(access.local(value));
    return values;
}
PlanningBorrow<const NameParameterizedQuery> NameParameterizedQuery::from_args(PlanningOwnerAccess &access,
        Ptr child, const std::unordered_map<std::string, Expression::Ptr> &args) {
    std::vector<std::string> names; Expressions values;
    for (const auto &entry : args) { names.push_back(entry.first); values.push_back(entry.second); }
    return NodeFactory<NameParameterizedQuery>::make(access, std::move(child), std::move(names), std::move(values));
}
LogicalPlan::Ptr NameParameterizedQuery::copy_with_expressions(Expressions expressions) const {
    auto access = CurrentAccess::get();
    return NodeFactory<NameParameterizedQuery>::make(access, child(), arg_names(), std::move(expressions));
}
LogicalPlan::Ptr NameParameterizedQuery::copy_with_children(Children children) const {
    auto access = CurrentAccess::get();
    return NodeFactory<NameParameterizedQuery>::make(access, children.at(0), arg_names(), arg_values());
}
std::string NameParameterizedQuery::arg_string(size_t) const { return names_json(arg_names())+", "+expr_code(arg_values()); }
std::string NameParameterizedQuery::code_arguments() const { return child()->as_code()+','+arg_string(25); }
LogicalPlan::JsonFields NameParameterizedQuery::json_fields() const { return {{"argNames",names_json(arg_names())},{"argValues",expr_json(arg_values())}}; }
bool NameParameterizedQuery::same_parameters(const LogicalPlan &p) const {
    const auto &other = static_cast<const NameParameterizedQuery &>(p);
    return arg_names()==other.arg_names() && equal(arg_values(), other.arg_values());
}
size_t NameParameterizedQuery::parameter_hash() const {
    auto result = hash(arg_values());
    for (const auto &name : arg_names()) mix(result, std::hash<std::string>{}(name));
    return result;
}
PosParameterizedQuery::GCArgs PosParameterizedQuery::prepare(PlanningOwnerAccess &access, Ptr child, Expressions args) {
    Children raw_children{std::move(child)};
    auto origin = capture_origin();
    auto children = UnaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children));
    validate(args);
    StoredValues stored;
    stored.reserve(args.size());
    for (const auto &arg : args) stored.push_back(access.member(arg));
    return {std::move(origin), std::move(children), {std::move(stored)}};
}
PosParameterizedQuery::PosParameterizedQuery(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : ParameterizedQuery(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
LogicalPlan::Expressions PosParameterizedQuery::args() const {
    auto access = CurrentAccess::get();
    Expressions args;
    args.reserve(fields_.get<0>().size());
    for (const auto &arg : fields_.get<0>()) args.push_back(access.local(arg));
    return args;
}
LogicalPlan::Ptr PosParameterizedQuery::copy_with_expressions(Expressions expressions) const {
    auto access = CurrentAccess::get();
    return NodeFactory<PosParameterizedQuery>::make(access, child(), std::move(expressions));
}
LogicalPlan::Ptr PosParameterizedQuery::copy_with_children(Children children) const {
    auto access = CurrentAccess::get();
    return NodeFactory<PosParameterizedQuery>::make(access, children.at(0), args());
}
std::string PosParameterizedQuery::arg_string(size_t) const { return expr_code(args()); }
std::string PosParameterizedQuery::code_arguments() const { return child()->as_code()+','+arg_string(25); }
LogicalPlan::JsonFields PosParameterizedQuery::json_fields() const { return {{"args",expr_json(args())}}; }
bool PosParameterizedQuery::same_parameters(const LogicalPlan &p) const { return equal(args(), static_cast<const PosParameterizedQuery &>(p).args()); }
size_t PosParameterizedQuery::parameter_hash() const { return hash(args()); }
} // namespace cspark::catalyst
