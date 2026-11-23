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
#include "cspark/catalyst/plans/logical/merge_rows.hpp"
#include <duckdb/common/string_util.hpp>
namespace cspark::catalyst {
namespace {
Expression::Children combine(Expression::Ptr condition, Expression::Children first, const Expression::Children &second = {}) {
    if (!condition) throw std::invalid_argument("null MERGE instruction condition");
    Expression::Children children{std::move(condition)};
    for (const auto &e : first) if (!e) throw std::invalid_argument("null MERGE instruction output");
    for (const auto &e : second) if (!e) throw std::invalid_argument("null MERGE other output");
    children.insert(children.end(), first.begin(), first.end()); children.insert(children.end(), second.begin(), second.end()); return children;
}
std::string expressions_string(const Expression::Children &expressions, size_t max_fields) {
    std::string result = "["; for (size_t i = 0; i < expressions.size() && i < max_fields; ++i) { if (i) result += ", "; result += expressions[i]->simple_string(max_fields); }
    if (expressions.size() > max_fields) { if (max_fields) result += ", "; result += "... " + std::to_string(expressions.size() - max_fields) + " more fields"; } return result + ']';
}
bool equal_expressions(const Expression::Children &a, const Expression::Children &b) { if (a.size() != b.size()) return false; for (size_t i = 0; i < a.size(); ++i) if (!a[i]->fast_equals(*b[i])) return false; return true; }
}
MergeRows::Keep::Keep(Ptr condition, Children output) : children_(combine(std::move(condition), std::move(output))) {}
Expression::Ptr MergeRows::Keep::copy_with_children(Children c) const { return std::make_shared<Keep>(c.at(0), Children(c.begin() + 1, c.end())); }
std::string MergeRows::Keep::arg_string(size_t max_fields) const { return expressions_string(children_, max_fields); }
MergeRows::Split::Split(Ptr condition, Children output, Children other) : output_count_(output.size()), children_(combine(std::move(condition), std::move(output), other)) {}
Expression::Children MergeRows::Split::output() const { return {children_.begin() + 1, children_.begin() + 1 + output_count_}; }
Expression::Children MergeRows::Split::other_output() const { return {children_.begin() + 1 + output_count_, children_.end()}; }
Expression::Ptr MergeRows::Split::copy_with_children(Children c) const { return std::make_shared<Split>(c.at(0), Children(c.begin() + 1, c.begin() + 1 + output_count_), Children(c.begin() + 1 + output_count_, c.end())); }
bool MergeRows::Split::same_parameters(const Expression &e) const { return output_count_ == static_cast<const Split &>(e).output_count_; }
std::string MergeRows::Split::arg_string(size_t max_fields) const { return expressions_string(children_, max_fields); }
MergeRows::Split::JsonFields MergeRows::Split::json_fields() const { return {{"outputCount", std::to_string(output_count_)}}; }
MergeRows::MergeRows(Expression::Ptr source, Expression::Ptr target, Instructions matched, Instructions not_matched, Instructions by_source, bool cardinality, Attributes output, Ptr child)
    : MergeRows(std::move(source), std::move(target), std::move(matched), std::move(not_matched), std::move(by_source), cardinality, std::move(output), std::move(child), Options{}) {}
MergeRows::MergeRows(Expression::Ptr source, Expression::Ptr target, Instructions matched, Instructions not_matched, Instructions by_source, bool cardinality, Attributes output, Ptr child, Options options)
    : UnaryNode(std::move(child)), source_present_(std::move(source)), target_present_(std::move(target)), matched_(std::move(matched)), not_matched_(std::move(not_matched)), not_matched_by_source_(std::move(by_source)), cardinality_(cardinality), output_(std::move(output)), options_(options) {
    if (!source_present_ || !target_present_) throw std::invalid_argument("null MergeRows presence expression");
    for (const auto &i : instructions()) if (!i) throw std::invalid_argument("null MergeRows instruction");
    for (const auto &a : output_) if (!a) throw std::invalid_argument("null MergeRows output");
}
MergeRows::Instructions MergeRows::instructions() const { auto result = matched_; result.insert(result.end(), not_matched_.begin(), not_matched_.end()); result.insert(result.end(), not_matched_by_source_.begin(), not_matched_by_source_.end()); return result; }
std::vector<LogicalPlan::Expressions> MergeRows::outputs() const { std::vector<Expressions> result; for (const auto &i : instructions()) { auto outputs = i->outputs(); result.insert(result.end(), outputs.begin(), outputs.end()); } return result; }
AttributeSet MergeRows::produced_attributes() const {
    std::call_once(produced_once_, [&] { const auto input = input_set(); for (const auto &a : output_) if (!input.contains(*a)) produced_ = produced_.added(a); }); return produced_;
}
AttributeSet MergeRows::references() const {
    std::call_once(references_once_, [&] {
        Expressions used;
        if (cardinality_) {
            AttributePtr row;
            for (const auto &a : child()->output()) if (options_.case_sensitive ? a->name() == row_id : duckdb::StringUtil::Lower(a->name()) == row_id) { row = a; break; }
            if (!row) throw std::logic_error("Cannot find row ID attr"); used.push_back(row);
        }
        const auto &exprs = expressions(); used.insert(used.end(), exprs.begin(), exprs.end());
        references_ = AttributeSet::from_expressions(used).difference(produced_attributes());
    }); return references_;
}
LogicalPlan::Expressions MergeRows::expression_arguments() const {
    Expressions result{source_present_, target_present_}; for (const auto &i : instructions()) result.push_back(i);
    result.insert(result.end(), output_.begin(), output_.end()); return result;
}
LogicalPlan::Ptr MergeRows::copy_with_children(Children children) const { return std::make_shared<MergeRows>(source_present_, target_present_, matched_, not_matched_, not_matched_by_source_, cardinality_, output_, children.at(0), options_); }
LogicalPlan::Ptr MergeRows::copy_with_expressions(Expressions expressions) const {
    if (expressions.size() != expression_arguments().size()) throw std::invalid_argument("MergeRows expression field arity"); size_t offset = 2;
    auto take = [&](size_t count) { Instructions result; for (size_t i = 0; i < count; ++i) { auto instruction = std::dynamic_pointer_cast<const Instruction>(expressions.at(offset++)); if (!instruction) throw std::invalid_argument("MergeRows requires Instruction"); result.push_back(std::move(instruction)); } return result; };
    auto matched = take(matched_.size()); auto not_matched = take(not_matched_.size()); auto by_source = take(not_matched_by_source_.size()); Attributes output;
    for (; offset < expressions.size(); ++offset) { auto a = std::dynamic_pointer_cast<const Attribute>(expressions[offset]); if (!a) throw std::invalid_argument("MergeRows requires output Attribute"); output.push_back(std::move(a)); }
    return std::make_shared<MergeRows>(expressions[0], expressions[1], std::move(matched), std::move(not_matched), std::move(by_source), cardinality_, std::move(output), child(), options_);
}
bool MergeRows::same_parameters(const LogicalPlan &p) const { const auto &o = static_cast<const MergeRows &>(p); return cardinality_ == o.cardinality_ && matched_.size() == o.matched_.size() && not_matched_.size() == o.not_matched_.size() && not_matched_by_source_.size() == o.not_matched_by_source_.size() && equal_expressions(expression_arguments(), o.expression_arguments()); }
size_t MergeRows::parameter_hash() const { size_t hash = cardinality_; for (const auto &e : expression_arguments()) hash ^= e->hash_code() + (hash << 6) + (hash >> 2); hash ^= matched_.size() + (not_matched_.size() << 4); return hash; }
std::string MergeRows::arg_string(size_t max_fields) const { return expressions_string(Expressions(output_.begin(), output_.end()), max_fields); }
std::string MergeRows::simple_string(size_t max_fields) const { return "MergeRows" + arg_string(max_fields); }
MergeRows::JsonFields MergeRows::json_fields() const { return {{"checkCardinality", cardinality_ ? "true" : "false"}, {"matchedCount", std::to_string(matched_.size())}, {"notMatchedCount", std::to_string(not_matched_.size())}, {"notMatchedBySourceCount", std::to_string(not_matched_by_source_.size())}}; }
} // namespace cspark::catalyst
