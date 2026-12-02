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
#include "lemo/catalyst/plans/logical/merge_rows.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <duckdb/common/string_util.hpp>
#include <algorithm>
namespace lemo::catalyst {
namespace {
Expression::Children combine(Expression::Ptr condition, Expression::Children first, const Expression::Children &second = {}) {
    if (!condition) throw std::invalid_argument("null MERGE instruction condition");
    Expression::Children children{std::move(condition)};
    for (const auto &e : first) if (!e) throw std::invalid_argument("null MERGE instruction output");
    for (const auto &e : second) if (!e) throw std::invalid_argument("null MERGE other output");
    children.insert(children.end(), first.begin(), first.end()); children.insert(children.end(), second.begin(), second.end()); return children;
}
std::string expressions_string(const Expression::Children &expressions, int32_t max_fields) {
    std::string result = "["; for (size_t i = 0; i < expressions.size() && i < lemo::catalyst::diagnostic_field_count(max_fields); ++i) { if (i) result += ", "; result += expressions[i]->simple_string(max_fields); }
    if (expressions.size() > lemo::catalyst::diagnostic_field_count(max_fields)) { if (max_fields > 0) result += ", "; result += "... " + std::to_string(expressions.size() - lemo::catalyst::diagnostic_field_count(max_fields)) + " more fields"; } return result + ']';
}
std::string full_expressions(const Expression::Children &expressions, bool code) {
    std::string text = "[";
    for (const auto &expression : expressions) { if (text.size() > 1) text += ','; text += code ? expression->as_code() : expression->to_json(); }
    return text + ']';
}
bool equal_expressions(const Expression::Children &a, const Expression::Children &b) { if (a.size() != b.size()) return false; for (size_t i = 0; i < a.size(); ++i) if (!a[i]->fast_equals(*b[i])) return false; return true; }
}
MergeRows::Keep::GCArgs MergeRows::Keep::prepare(PlanningOwnerAccess &access, Ptr condition, Children output) {
    auto origin = capture_origin();
    const auto children = combine(std::move(condition), std::move(output));
    StoredChildren stored;
    stored.reserve(children.size());
    for (const auto &child : children) stored.push_back(access.member(child));
    return {std::move(origin), {std::move(stored)}};
}
MergeRows::Keep::Keep(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : Instruction(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
Expression::Children MergeRows::Keep::output() const {
    const auto actual_children = children();
    Children result;
    for (size_t i=1; i<actual_children.size(); ++i) result.push_back(actual_children[i]);
    return result;
}
Expression::Ptr MergeRows::Keep::copy_with_children(Children children) const {
    auto condition = children.at(0);
    auto access = CurrentAccess::get();
    return NodeFactory<Keep>::make(access, std::move(condition), Children(children.begin()+1, children.end()));
}
std::string MergeRows::Keep::arg_string(int32_t max_fields) const {
    const auto actual_children = children();
    return expressions_string(Children(actual_children.begin(), actual_children.end()), max_fields);
}
MergeRows::Split::GCArgs MergeRows::Split::prepare(PlanningOwnerAccess &access, Ptr condition, Children output, Children other) {
    auto origin = capture_origin();
    const auto output_count = output.size();
    const auto children = combine(std::move(condition), std::move(output), other);
    StoredChildren stored;
    stored.reserve(children.size());
    for (const auto &child : children) stored.push_back(access.member(child));
    return {std::move(origin), {output_count, std::move(stored)}};
}
MergeRows::Split::Split(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : Instruction(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
Expression::Children MergeRows::Split::output() const {
    const auto actual_children = children();
    Children result;
    for (size_t i=1; i<1+fields_.get<0>(); ++i) result.push_back(actual_children[i]);
    return result;
}
Expression::Children MergeRows::Split::other_output() const {
    const auto actual_children = children();
    Children result;
    for (size_t i=1+fields_.get<0>(); i<actual_children.size(); ++i) result.push_back(actual_children[i]);
    return result;
}
Expression::Ptr MergeRows::Split::copy_with_children(Children children) const {
    auto condition = children.at(0);
    auto access = CurrentAccess::get();
    const auto middle = children.begin()+1+fields_.get<0>();
    return NodeFactory<Split>::make(access, std::move(condition), Children(children.begin()+1, middle), Children(middle, children.end()));
}
bool MergeRows::Split::same_parameters(const Expression &e) const { return fields_.get<0>() == static_cast<const Split &>(e).fields_.get<0>(); }
std::string MergeRows::Split::arg_string(int32_t max_fields) const {
    const auto actual_children = children();
    return expressions_string(Children(actual_children.begin(), actual_children.end()), max_fields);
}
std::string MergeRows::Keep::code_arguments() const { return condition()->as_code() + ',' + full_expressions(output(), true); }
MergeRows::Keep::JsonFields MergeRows::Keep::json_fields() const { return {{"condition", condition()->to_json()}, {"output", full_expressions(output(), false)}}; }
MergeRows::Discard::JsonFields MergeRows::Discard::json_fields() const { return {{"condition", condition()->to_json()}}; }
std::string MergeRows::Split::code_arguments() const { return condition()->as_code() + ',' + full_expressions(output(), true) + ',' + full_expressions(other_output(), true); }
MergeRows::Split::JsonFields MergeRows::Split::json_fields() const { return {{"condition", condition()->to_json()}, {"output", full_expressions(output(), false)}, {"otherOutput", full_expressions(other_output(), false)}}; }
MergeRows::GCArgs MergeRows::prepare(PlanningOwnerAccess &access, Expression::Ptr source, Expression::Ptr target,
        Instructions matched, Instructions not_matched, Instructions by_source, bool cardinality, Attributes output, Ptr child) {
    return prepare(access, std::move(source), std::move(target), std::move(matched), std::move(not_matched),
        std::move(by_source), cardinality, std::move(output), std::move(child),
        Options{sql::internal::SQLConf::get()->case_sensitive_analysis()});
}
MergeRows::GCArgs MergeRows::prepare(PlanningOwnerAccess &access, Expression::Ptr source, Expression::Ptr target,
        Instructions matched, Instructions not_matched, Instructions by_source, bool cardinality, Attributes output, Ptr child, Options options) {
    Children raw_children{std::move(child)};
    auto origin = capture_origin();
    auto children = UnaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children));
    if (!source || !target) throw std::invalid_argument("null MergeRows presence expression");
    // Keep the original matched / not-matched / by-source null-check order.
    for (const auto *instructions : {&matched, &not_matched, &by_source})
        for (const auto &instruction : *instructions) if (!instruction) throw std::invalid_argument("null MergeRows instruction");
    for (const auto &a : output) if (!a) throw std::invalid_argument("null MergeRows output");
    const auto store_instructions = [&](const Instructions &instructions) {
        StoredInstructions stored;
        stored.reserve(instructions.size());
        for (const auto &instruction : instructions) stored.push_back(access.member(instruction));
        return stored;
    };
    StoredOutput stored_output;
    stored_output.reserve(output.size());
    for (const auto &a : output) stored_output.push_back(access.member(a));
    return {std::move(origin), std::move(children), {access.member(source), access.member(target),
        store_instructions(matched), store_instructions(not_matched), store_instructions(by_source),
        cardinality, std::move(stored_output), options.case_sensitive}};
}
MergeRows::MergeRows(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : UnaryNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)),
      cache_(std::tuple<std::optional<AttributeSetStored>, std::optional<AttributeSetStored>>{}) {}
void MergeRows::Trace(cppgc::Visitor *visitor) const { UnaryNode::Trace(visitor); fields_.Trace(visitor); cache_.Trace(visitor); }
Expression::Ptr MergeRows::is_source_row_present() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
Expression::Ptr MergeRows::is_target_row_present() const { auto access = CurrentAccess::get(); return access.local(fields_.get<1>()); }
MergeRows::Instructions MergeRows::matched_instructions() const { auto access = CurrentAccess::get(); return FieldRead<StoredInstructions>::read(access, fields_.get<2>()); }
MergeRows::Instructions MergeRows::not_matched_instructions() const { auto access = CurrentAccess::get(); return FieldRead<StoredInstructions>::read(access, fields_.get<3>()); }
MergeRows::Instructions MergeRows::not_matched_by_source_instructions() const { auto access = CurrentAccess::get(); return FieldRead<StoredInstructions>::read(access, fields_.get<4>()); }
LogicalPlan::Attributes MergeRows::output() const { auto access = CurrentAccess::get(); return FieldRead<StoredOutput>::read(access, fields_.get<6>()); }
MergeRows::Instructions MergeRows::instructions() const {
    auto result = matched_instructions();
    const auto not_matched = not_matched_instructions(), by_source = not_matched_by_source_instructions();
    result.insert(result.end(), not_matched.begin(), not_matched.end()); result.insert(result.end(), by_source.begin(), by_source.end());
    return result;
}
std::vector<LogicalPlan::Expressions> MergeRows::outputs() const {
    std::vector<Expressions> result;
    for (const auto &instruction : instructions()) { auto outputs = instruction->outputs(); result.insert(result.end(), outputs.begin(), outputs.end()); }
    return result;
}
AttributeSet MergeRows::produced_attributes() const {
    auto access = CurrentAccess::get();
    auto &cached = cache_.get<0>();
    if (!cached) {
        const auto input = input_set();
        AttributeSet produced;
        for (const auto &a : output()) if (!input.contains(*a)) produced = produced.added(a);
        auto stored = FieldCodec<AttributeSet>::store(access, std::move(produced));
        cached.emplace(std::move(stored));
    }
    return FieldRead<AttributeSetStored>::read(access, *cached);
}
AttributeSet MergeRows::references() const {
    auto access = CurrentAccess::get();
    auto &cached = cache_.get<1>();
    if (!cached) {
        Expressions used;
        if (check_cardinality()) {
            AttributePtr row;
            for (const auto &a : child()->output()) {
                if (!options().case_sensitive && std::any_of(a->name().begin(), a->name().end(), [](unsigned char value) { return value > 127; }))
                    throw std::logic_error("MergeRows Unicode row-ID case comparison is not implemented");
                if (options().case_sensitive ? a->name() == row_id : duckdb::StringUtil::Lower(a->name()) == row_id) { row = a; break; }
            }
            if (!row) throw std::logic_error("Cannot find row ID attr");
            used.push_back(row);
        }
        const auto exprs = expressions(); used.insert(used.end(), exprs.begin(), exprs.end());
        auto result = AttributeSet::from_expressions(used).difference(produced_attributes());
        auto stored = FieldCodec<AttributeSet>::store(access, std::move(result));
        cached.emplace(std::move(stored));
    }
    return FieldRead<AttributeSetStored>::read(access, *cached);
}
LogicalPlan::Expressions MergeRows::expression_arguments() const {
    Expressions result{is_source_row_present(), is_target_row_present()};
    for (const auto &instruction : instructions()) result.push_back(instruction);
    const auto attributes = output(); result.insert(result.end(), attributes.begin(), attributes.end());
    return result;
}
LogicalPlan::Ptr MergeRows::copy_with_children(Children children) const {
    auto access = CurrentAccess::get();
    return NodeFactory<MergeRows>::make(access, is_source_row_present(), is_target_row_present(), matched_instructions(),
        not_matched_instructions(), not_matched_by_source_instructions(), check_cardinality(), output(), children.at(0), options());
}
LogicalPlan::Ptr MergeRows::copy_with_expressions(Expressions expressions) const {
    if (expressions.size() != expression_arguments().size()) throw std::invalid_argument("MergeRows expression field arity");
    size_t offset = 2;
    auto access = CurrentAccess::get();
    const auto take = [&](size_t count) {
        Instructions result;
        for (size_t i=0; i<count; ++i) {
            auto instruction = access.cast<const Instruction>(expressions.at(offset++));
            if (!instruction) throw std::invalid_argument("MergeRows requires Instruction");
            result.push_back(std::move(instruction));
        }
        return result;
    };
    auto matched = take(fields_.get<2>().size()), not_matched = take(fields_.get<3>().size()), by_source = take(fields_.get<4>().size());
    Attributes output;
    for (; offset<expressions.size(); ++offset) {
        auto a = access.cast<const Attribute>(expressions[offset]);
        if (!a) throw std::invalid_argument("MergeRows requires output Attribute");
        output.push_back(std::move(a));
    }
    return NodeFactory<MergeRows>::make(access, expressions[0], expressions[1], std::move(matched), std::move(not_matched),
        std::move(by_source), check_cardinality(), std::move(output), child(), options());
}
bool MergeRows::same_parameters(const LogicalPlan &p) const {
    const auto &other = static_cast<const MergeRows &>(p);
    return check_cardinality()==other.check_cardinality() && fields_.get<2>().size()==other.fields_.get<2>().size() &&
        fields_.get<3>().size()==other.fields_.get<3>().size() && fields_.get<4>().size()==other.fields_.get<4>().size() &&
        equal_expressions(expression_arguments(), other.expression_arguments());
}
size_t MergeRows::parameter_hash() const {
    size_t hash = check_cardinality();
    for (const auto &e : expression_arguments()) hash ^= e->hash_code() + (hash << 6) + (hash >> 2);
    hash ^= fields_.get<2>().size() + (fields_.get<3>().size() << 4); return hash;
}
std::string MergeRows::arg_string(int32_t max_fields) const { const auto attributes = output(); return expressions_string(Expressions(attributes.begin(), attributes.end()), max_fields); }
std::string MergeRows::simple_string(int32_t max_fields) const { return "MergeRows" + arg_string(max_fields); }
std::string MergeRows::code_arguments() const {
    const auto group = [](const Instructions &instructions) { return full_expressions(Expressions(instructions.begin(), instructions.end()), true); };
    const auto attrs = output();
    return is_source_row_present()->as_code() + ',' + is_target_row_present()->as_code() + ',' + group(matched_instructions()) + ',' +
        group(not_matched_instructions()) + ',' + group(not_matched_by_source_instructions()) + ',' + (check_cardinality() ? "true" : "false") + ',' +
        full_expressions(Expressions(attrs.begin(), attrs.end()), true) + ',' + child()->as_code();
}
MergeRows::JsonFields MergeRows::json_fields() const {
    const auto group = [](const Instructions &instructions) { return full_expressions(Expressions(instructions.begin(), instructions.end()), false); };
    const auto attrs = output();
    return {{"isSourceRowPresent", is_source_row_present()->to_json()}, {"isTargetRowPresent", is_target_row_present()->to_json()},
        {"matchedInstructions", group(matched_instructions())}, {"notMatchedInstructions", group(not_matched_instructions())},
        {"notMatchedBySourceInstructions", group(not_matched_by_source_instructions())}, {"checkCardinality", check_cardinality() ? "true" : "false"},
        {"output", full_expressions(Expressions(attrs.begin(), attrs.end()), false)}, {"child", child()->to_json()}};
}
} // namespace lemo::catalyst
