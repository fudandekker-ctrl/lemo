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
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include <iomanip>
#include <cmath>
#include <locale>
#include <limits>
#include <sstream>
namespace cspark::catalyst {
namespace {
void combine(size_t &hash, size_t value) { hash ^= value + (hash << 6) + (hash >> 2); }
}
Sample::Sample(double lower, double upper, bool replacement, int64_t seed, Ptr child)
    : UnaryNode(std::move(child)), lower_(lower), upper_(upper), replacement_(replacement), seed_(seed) {
    const auto value = fraction();
    if (!(value >= -rounding_epsilon && (replacement_ || value <= 1 + rounding_epsilon)))
        throw std::invalid_argument(replacement_ ? "Sampling fraction must be nonnegative with replacement" :
                                   "Sampling fraction must be on interval [0, 1] without replacement");
}
std::string Sample::arg_string(size_t) const {
    std::ostringstream out; out << std::setprecision(17) << lower_ << ',' << upper_ << ',' << replacement_ << ',' << seed_;
    return out.str();
}
Sample::JsonFields Sample::json_fields() const {
    auto number = [&](double value) {
        if (!std::isfinite(value)) return quote_json(value < 0 ? "-Infinity" : "Infinity");
        std::ostringstream out; out.imbue(std::locale::classic()); out << std::setprecision(17) << value; return out.str();
    };
    return {{"lowerBound", number(lower_)}, {"upperBound", number(upper_)},
            {"withReplacement", replacement_ ? "true" : "false"}, {"seed", std::to_string(seed_)}};
}
LogicalPlan::Ptr Sample::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("Sample has no expression arguments");
    return copy_with_children({child()});
}
bool Sample::same_parameters(const LogicalPlan &node) const {
    const auto &other = static_cast<const Sample &>(node);
    return lower_ == other.lower_ && upper_ == other.upper_ && replacement_ == other.replacement_ && seed_ == other.seed_;
}
size_t Sample::parameter_hash() const {
    size_t hash = std::hash<double>{}(lower_); combine(hash, std::hash<double>{}(upper_));
    combine(hash, replacement_); combine(hash, std::hash<int64_t>{}(seed_)); return hash;
}
Expand::Expand(Projections projections, Attributes output, Ptr child)
    : UnaryNode(std::move(child)), projections_(std::move(projections)), output_(std::move(output)) {
    for (const auto &row : projections_) for (const auto &expression : row)
        if (!expression) throw std::invalid_argument("null Expand projection expression");
    for (const auto &attribute : output_) if (!attribute) throw std::invalid_argument("null Expand output attribute");
}
AttributeSet Expand::references() const {
    std::call_once(references_once_, [&] {
        Expressions expressions;
        for (const auto &row : projections_) expressions.insert(expressions.end(), row.begin(), row.end());
        references_ = AttributeSet::from_expressions(expressions);
    });
    return references_;
}
AttributeSet Expand::produced_attributes() const {
    // Scala Seq.diff is structural multiset subtraction, before AttributeSet
    // applies expression identity. Nullability/name variants are not removed.
    const auto inputs = child()->output(); std::vector<bool> consumed(inputs.size(), false);
    Expressions produced;
    for (const auto &attribute : output_) {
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
    BigInt count = BigInt(*bound) * projections_.size();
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
    for (const auto &row : projections_) result.insert(result.end(), row.begin(), row.end());
    result.insert(result.end(), output_.begin(), output_.end()); return result;
}
LogicalPlan::Ptr Expand::copy_with_expressions(Expressions expressions) const {
    auto projections = projections_; size_t index = 0;
    size_t expected = output_.size(); for (const auto &row : projections_) expected += row.size();
    if (expressions.size() != expected) throw std::invalid_argument("Expand expression arity");
    for (auto &row : projections) for (auto &expression : row) expression = expressions[index++];
    Attributes output;
    for (size_t i = 0; i < output_.size(); ++i) {
        auto attribute = std::dynamic_pointer_cast<const Attribute>(expressions[index++]);
        if (!attribute) throw std::invalid_argument("Expand output requires Attributes");
        output.push_back(std::move(attribute));
    }
    return std::make_shared<Expand>(std::move(projections), std::move(output), child());
}
bool Expand::same_parameters(const LogicalPlan &node) const {
    const auto &other = static_cast<const Expand &>(node);
    if (projections_.size() != other.projections_.size() || output_.size() != other.output_.size()) return false;
    for (size_t i = 0; i < projections_.size(); ++i) {
        if (projections_[i].size() != other.projections_[i].size()) return false;
        for (size_t j = 0; j < projections_[i].size(); ++j)
            if (!projections_[i][j]->fast_equals(*other.projections_[i][j])) return false;
    }
    for (size_t i = 0; i < output_.size(); ++i) if (!output_[i]->fast_equals(*other.output_[i])) return false;
    return true;
}
size_t Expand::parameter_hash() const {
    size_t hash = projections_.size();
    for (const auto &row : projections_) { combine(hash, row.size()); for (const auto &e : row) combine(hash, e->hash_code()); }
    for (const auto &a : output_) combine(hash, a->hash_code()); return hash;
}
std::string Expand::arg_string(size_t fields) const {
    std::string text = "["; size_t seen = 0;
    for (const auto &row : projections_) {
        if (seen == fields) { if (seen) text += ','; text += "..."; break; }
        if (seen++) text += ','; text += '[';
        for (size_t i = 0; i < row.size() && i < fields; ++i) { if (i) text += ','; text += row[i]->simple_string(fields); }
        if (row.size() > fields) text += "..."; text += ']';
    }
    return text + ']';
}
Expand::JsonFields Expand::json_fields() const { return {{"projections", std::to_string(projections_.size())}, {"outputWidth", std::to_string(output_.size())}}; }
} // namespace cspark::catalyst
