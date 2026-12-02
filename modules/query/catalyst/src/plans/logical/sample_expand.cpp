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
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include <iomanip>
#include <cmath>
#include <locale>
#include <limits>
#include <sstream>
namespace lemo::catalyst {
namespace {
void combine(size_t &hash, size_t value) { hash ^= value + (hash << 6) + (hash >> 2); }
}
Sample::GCArgs Sample::prepare(PlanningOwnerAccess &access,double lower,double upper,bool replacement,int64_t seed,Ptr child) {
    Children raw_children{std::move(child)};auto origin=capture_origin();auto children=UnaryLike<LogicalPlan>::prepare_children(access,std::move(raw_children));
    const auto value=upper-lower;
    if(!(value>=-rounding_epsilon&&(replacement||value<=1+rounding_epsilon)))
        throw std::invalid_argument(replacement?"Sampling fraction must be nonnegative with replacement":"Sampling fraction must be on interval [0, 1] without replacement");
    return {std::move(origin),std::move(children),{lower,upper,replacement,seed}};
}
Sample::Sample(PlanningOwnerAccess &access,GCArgs &&args) noexcept:UnaryNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
std::string Sample::arg_string(int32_t) const {
    std::ostringstream out; out << std::setprecision(17) << lower_bound() << ',' << upper_bound() << ',' << with_replacement() << ',' << seed();
    return out.str();
}
Sample::JsonFields Sample::json_fields() const {
    auto number = [&](double value) {
        if (!std::isfinite(value)) return quote_json(value < 0 ? "-Infinity" : "Infinity");
        std::ostringstream out; out.imbue(std::locale::classic()); out << std::setprecision(17) << value; return out.str();
    };
    return {{"lowerBound", number(lower_bound())}, {"upperBound", number(upper_bound())},
            {"withReplacement", with_replacement() ? "true" : "false"}, {"seed", std::to_string(seed())}};
}
LogicalPlan::Ptr Sample::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("Sample has no expression arguments");
    return copy_with_children({child()});
}
bool Sample::same_parameters(const LogicalPlan &node) const {
    const auto &other = static_cast<const Sample &>(node);
    return lower_bound() == other.lower_bound() && upper_bound() == other.upper_bound() && with_replacement() == other.with_replacement() && seed() == other.seed();
}
size_t Sample::parameter_hash() const {
    size_t hash = std::hash<double>{}(lower_bound()); combine(hash, std::hash<double>{}(upper_bound()));
    combine(hash, with_replacement()); combine(hash, std::hash<int64_t>{}(seed())); return hash;
}
Expand::GCArgs Expand::prepare(PlanningOwnerAccess &access,Projections projections,Attributes output,Ptr child) {
    Children raw_children{std::move(child)};auto origin=capture_origin();auto children=UnaryLike<LogicalPlan>::prepare_children(access,std::move(raw_children));
    for(const auto &row:projections)for(const auto &expression:row)if(!expression)throw std::invalid_argument("null Expand projection expression");
    for(const auto &attribute:output)if(!attribute)throw std::invalid_argument("null Expand output attribute");
    StoredProjections rows;rows.reserve(projections.size());
    for(const auto &row:projections){std::vector<cppgc::Member<const Expression>> stored;stored.reserve(row.size());for(const auto &e:row)stored.push_back(access.member(e));rows.push_back(std::move(stored));}
    StoredOutput attributes;attributes.reserve(output.size());for(const auto &attribute:output)attributes.push_back(access.member(attribute));
    return {std::move(origin),std::move(children),{std::move(rows),std::move(attributes),std::nullopt}};
}
Expand::Expand(PlanningOwnerAccess &access,GCArgs &&args) noexcept:UnaryNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
AttributeSet Expand::references() const {
    auto access=CurrentAccess::get();auto &cached=fields_.get<2>();
    if(!cached){Expressions used;for(const auto &row:projections())used.insert(used.end(),row.begin(),row.end());auto value=AttributeSet::from_expressions(used);auto stored=FieldCodec<AttributeSet>::store(access,std::move(value));cached.emplace(std::move(stored));}
    return FieldRead<AttributeSetStored>::read(access,*cached);
}
AttributeSet Expand::produced_attributes() const {
    // Scala Seq.diff is structural multiset subtraction, before AttributeSet
    // applies expression identity. Nullability/name variants are not removed.
    const auto inputs = child()->output(); std::vector<bool> consumed(inputs.size(), false);
    Expressions produced;
    for (const auto &attribute : output()) {
        bool found = false;
        for (size_t i = 0; i < inputs.size(); ++i) if (!consumed[i] && attribute->fast_equals(*inputs[i])) {
            consumed[i] = true; found = true; break;
        }
        if (!found) produced.push_back(attribute);
    }
    return AttributeSet::from_expressions(produced);
}
std::optional<int64_t> Expand::multiply_bound(std::optional<int64_t> bound) const {
    if (!bound) return {};
    BigInt count = BigInt(*bound)*fields_.get<0>().size();
    if (count < std::numeric_limits<int64_t>::min() || count > std::numeric_limits<int64_t>::max()) return {};
    return count.convert_to<int64_t>();
}
std::optional<int64_t> Expand::max_rows() const { return multiply_bound(child()->max_rows()); }
std::optional<int64_t> Expand::max_rows_per_partition() const {
    auto bound = child()->max_rows_per_partition();
    return bound ? multiply_bound(bound) : max_rows();
}
LogicalPlan::Expressions Expand::expression_arguments() const {
    Expressions result;
    for (const auto &row : projections()) result.insert(result.end(), row.begin(), row.end());
    const auto attrs=output();result.insert(result.end(),attrs.begin(),attrs.end()); return result;
}
LogicalPlan::Ptr Expand::copy_with_expressions(Expressions expressions) const {
    auto projections = this->projections(); size_t index = 0;
    size_t expected=fields_.get<1>().size();for(const auto &row:projections)expected+=row.size();
    if (expressions.size() != expected) throw std::invalid_argument("Expand expression arity");
    for (auto &row : projections) for (auto &expression : row) expression = expressions[index++];
    Attributes output;
    auto access=CurrentAccess::get();
    for(size_t i=0;i<fields_.get<1>().size();++i){
        auto attribute=access.cast<const Attribute>(expressions[index++]);
        if (!attribute) throw std::invalid_argument("Expand output requires Attributes");
        output.push_back(std::move(attribute));
    }
    return NodeFactory<Expand>::make(access, std::move(projections), std::move(output), child());
}
bool Expand::same_parameters(const LogicalPlan &node) const {
    const auto &other=static_cast<const Expand &>(node);
    if(fields_.get<0>().size()!=other.fields_.get<0>().size()||fields_.get<1>().size()!=other.fields_.get<1>().size())return false;
    const auto rows=projections(),other_rows=other.projections();const auto attrs=output(),other_attrs=other.output();
    for(size_t i=0;i<rows.size();++i){if(rows[i].size()!=other_rows[i].size())return false;for(size_t j=0;j<rows[i].size();++j)if(!rows[i][j]->fast_equals(*other_rows[i][j]))return false;}
    for(size_t i=0;i<attrs.size();++i)if(!attrs[i]->fast_equals(*other_attrs[i]))return false;return true;
}
size_t Expand::parameter_hash() const {
    size_t hash=fields_.get<0>().size();
    for (const auto &row : projections()) { combine(hash, row.size()); for (const auto &e : row) combine(hash, e->hash_code()); }
    for (const auto &a : output()) combine(hash, a->hash_code()); return hash;
}
std::string Expand::arg_string(int32_t fields) const {
    std::string text = "["; size_t seen = 0;
    for (const auto &row : projections()) {
        if (seen == lemo::catalyst::diagnostic_field_count(fields)) { if (seen) text += ','; text += "..."; break; }
        if (seen++) text += ','; text += '[';
        for (size_t i = 0; i < row.size() && i < lemo::catalyst::diagnostic_field_count(fields); ++i) { if (i) text += ','; text += row[i]->simple_string(fields); }
        if (row.size() > lemo::catalyst::diagnostic_field_count(fields)) text += "..."; text += ']';
    }
    return text + ']';
}
std::string Expand::code_arguments() const {
    std::string rows = "[";
    for (const auto &row : projections()) {
        if (rows.size() > 1) rows += ',';
        rows += '['; bool first = true;
        for (const auto &expression : row) { if (!first) rows += ','; first = false; rows += expression->as_code(); }
        rows += ']';
    }
    std::string attributes = "[";
    for (const auto &attribute : output()) { if (attributes.size() > 1) attributes += ','; attributes += attribute->as_code(); }
    return rows + "]," + attributes + "]," + child()->as_code();
}
Expand::JsonFields Expand::json_fields() const {
    std::string rows = "[";
    for (const auto &row : projections()) {
        if (rows.size() > 1) rows += ',';
        rows += '['; bool first = true;
        for (const auto &expression : row) { if (!first) rows += ','; first = false; rows += expression->to_json(); }
        rows += ']';
    }
    std::string attributes = "[";
    for (const auto &attribute : output()) { if (attributes.size() > 1) attributes += ','; attributes += attribute->to_json(); }
    return {{"projections", rows + ']'}, {"output", attributes + ']'}, {"child", child()->to_json()}};
}
} // namespace lemo::catalyst
