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
// Apache Spark 4.0.1 MergeRowsExec.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/datasources/v2/merge_rows_exec.hpp"
#include "lemo/catalyst/plans/expression_fields.hpp"
#include "lemo/execution/spark_plan_rdd_backend.hpp"
#include "lemo/catalyst/plans/physical/partitioning.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
namespace lemo::execution::datasources::v2 {
namespace {
// This compares only the source's fixed ASCII ROW_ID identifier. Under Java
// equalsIgnoreCase, its sole non-ASCII equivalents are U+0130/U+0131 for 'i'.
// It is not a general SQL name resolver or a row execution special case.
bool is_row_id(const std::string &name, bool sensitive) {
    const std::string expected = catalyst::MergeRows::row_id;
    if (sensitive) return name == expected;
    size_t offset = 0;
    for (char target : expected) {
        if (offset == name.size()) return false;
        auto value = static_cast<unsigned char>(name[offset++]);
        if (value >= 'A' && value <= 'Z') value += 'a' - 'A';
        if (value == static_cast<unsigned char>(target)) continue;
        if (target == 'i' && value == 0xc4 && offset < name.size() &&
                (static_cast<unsigned char>(name[offset]) == 0xb0 || static_cast<unsigned char>(name[offset]) == 0xb1)) {
            ++offset;
            continue;
        }
        return false;
    }
    return offset == name.size();
}
template<class T> auto store_sequence(PlanningOwnerAccess &access, const std::vector<PlanningBorrow<const T>> &values) {
    return catalyst::FieldCodec<std::vector<PlanningBorrow<const T>>>::store(access, values);
}
}
MergeRowsExec::GCArgs MergeRowsExec::prepare(PlanningOwnerAccess &access, catalyst::Expression::Ptr source,
        catalyst::Expression::Ptr target, Instructions matched, Instructions not_matched, Instructions by_source,
        bool cardinality, Attributes output, Ptr child) {
    return prepare(access, source, target, std::move(matched), std::move(not_matched), std::move(by_source),
        cardinality, std::move(output), child, SessionCapture{QueryExecutionSession::active_session()});
}
MergeRowsExec::GCArgs MergeRowsExec::prepare(PlanningOwnerAccess &access, catalyst::Expression::Ptr source,
        catalyst::Expression::Ptr target, Instructions matched, Instructions not_matched, Instructions by_source,
        bool cardinality, Attributes output, Ptr child, SessionCapture captured) {
    auto base = prepare_base(access, child);
    if (!source || !target) throw std::invalid_argument("MergeRowsExec requires its presence expressions");
    for (const auto *instructions : {&matched, &not_matched, &by_source})
        for (const auto &instruction : *instructions) if (!instruction) throw std::invalid_argument("null MergeRowsExec instruction");
    for (const auto &attribute : output) if (!attribute) throw std::invalid_argument("null MergeRowsExec output");
    return {std::move(base), {access.member(source), access.member(target), store_sequence(access, matched),
        store_sequence(access, not_matched), store_sequence(access, by_source), cardinality, store_sequence(access, output)},
        access.member(captured.session)};
}
MergeRowsExec::Instructions MergeRowsExec::matched_instructions() const {
    auto access = catalyst::CurrentAccess::get();
    return catalyst::FieldRead<StoredInstructions>::read(access, std::get<2>(fields_.get<0>()));
}
MergeRowsExec::Instructions MergeRowsExec::not_matched_instructions() const {
    auto access = catalyst::CurrentAccess::get();
    return catalyst::FieldRead<StoredInstructions>::read(access, std::get<3>(fields_.get<0>()));
}
MergeRowsExec::Instructions MergeRowsExec::not_matched_by_source_instructions() const {
    auto access = catalyst::CurrentAccess::get();
    return catalyst::FieldRead<StoredInstructions>::read(access, std::get<4>(fields_.get<0>()));
}
SparkPlan::Attributes MergeRowsExec::output() const {
    auto access = catalyst::CurrentAccess::get();
    return catalyst::FieldRead<StoredOutput>::read(access, std::get<6>(fields_.get<0>()));
}
catalyst::AttributeSet MergeRowsExec::produced_attributes() const {
    auto access = catalyst::CurrentAccess::get();
    auto &cached = cache_.get<0>();
    if (!cached) {
        const auto input = input_set();
        catalyst::AttributeSet result;
        for (const auto &attribute : output()) if (!input.contains(*attribute)) result = result.added(attribute);
        cached.emplace(catalyst::FieldCodec<catalyst::AttributeSet>::store(access, std::move(result)));
    }
    return catalyst::FieldRead<catalyst::AttributeSetStored>::read(access, *cached);
}
catalyst::AttributePtr MergeRowsExec::row_id_attribute() const {
    auto access = catalyst::CurrentAccess::get();
    const auto session = access.local(session_);
    const auto conf = session ? session->sql_conf() : sql::internal::SQLConf::get();
    if (!conf) throw std::logic_error("MergeRowsExec row ID requires SQLConf");
    for (const auto &attribute : child()->output())
        if (is_row_id(attribute->name(), conf->case_sensitive_analysis())) return attribute;
    throw std::logic_error("Cannot find row ID attr");
}
std::vector<PlanningBorrow<const catalyst::Distribution>> MergeRowsExec::required_child_distribution() const {
    if (!check_cardinality()) return SparkPlan::required_child_distribution();
    auto access = catalyst::CurrentAccess::get();
    return {catalyst::NodeFactory<catalyst::ClusteredDistribution>::make(access,
        Expressions{row_id_attribute()})};
}
catalyst::AttributeSet MergeRowsExec::references() const {
    auto access = catalyst::CurrentAccess::get();
    auto &cached = cache_.get<1>();
    if (!cached) {
        Expressions used;
        if (check_cardinality()) used.push_back(row_id_attribute());
        const auto exprs = expressions();
        used.insert(used.end(), exprs.begin(), exprs.end());
        auto result = catalyst::AttributeSet::from_expressions(used).difference(produced_attributes());
        cached.emplace(catalyst::FieldCodec<catalyst::AttributeSet>::store(access, std::move(result)));
    }
    return catalyst::FieldRead<catalyst::AttributeSetStored>::read(access, *cached);
}
SparkPlan::Expressions MergeRowsExec::expression_arguments() const {
    return catalyst::collect_expression_arguments(is_source_row_present(), is_target_row_present(), matched_instructions(),
        not_matched_instructions(), not_matched_by_source_instructions(), output());
}
SparkPlan::Ptr MergeRowsExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("MergeRowsExec requires one child");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<MergeRowsExec>::make(access, is_source_row_present(), is_target_row_present(), matched_instructions(),
        not_matched_instructions(), not_matched_by_source_instructions(), check_cardinality(), output(), children[0]);
}
SparkPlan::Ptr MergeRowsExec::copy_with_expressions(Expressions expressions) const {
    catalyst::ExpressionFieldRewriter rewrite(expressions);
    auto source = rewrite.rewrite(is_source_row_present());
    auto target = rewrite.rewrite(is_target_row_present());
    auto matched = rewrite.rewrite(matched_instructions());
    auto not_matched = rewrite.rewrite(not_matched_instructions());
    auto by_source = rewrite.rewrite(not_matched_by_source_instructions());
    auto attributes = rewrite.rewrite(output());
    rewrite.require_consumed();
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<MergeRowsExec>::make(access, source, target, matched, not_matched, by_source,
        check_cardinality(), attributes, child());
}
bool MergeRowsExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const MergeRowsExec &>(plan);
    if (check_cardinality() != other.check_cardinality() || matched_instructions().size() != other.matched_instructions().size() ||
            not_matched_instructions().size() != other.not_matched_instructions().size() ||
            not_matched_by_source_instructions().size() != other.not_matched_by_source_instructions().size() ||
            output().size() != other.output().size()) return false;
    const auto ours = expression_arguments(), theirs = other.expression_arguments();
    for (size_t index = 0; index < ours.size(); ++index) if (!ours[index]->fast_equals(*theirs[index])) return false;
    return true;
}
size_t MergeRowsExec::parameter_hash() const {
    size_t hash = check_cardinality();
    auto append = [&](size_t value) { hash = hash * 31U + value; };
    append(matched_instructions().size()); append(not_matched_instructions().size());
    append(not_matched_by_source_instructions().size()); append(output().size());
    for (const auto &expression : expression_arguments()) append(expression->hash_code());
    return hash;
}
std::string MergeRowsExec::arg_string(int32_t max_fields) const {
    std::string result = "[";
    const auto attributes = output();
    for (size_t index = 0; index < attributes.size() && index < lemo::catalyst::diagnostic_field_count(max_fields); ++index) {
        if (index) result += ", ";
        result += attributes[index]->simple_string(max_fields);
    }
    if (attributes.size() > lemo::catalyst::diagnostic_field_count(max_fields)) {
        if (max_fields > 0) result += ", ";
        result += "... " + std::to_string(attributes.size() - lemo::catalyst::diagnostic_field_count(max_fields)) + " more fields";
    }
    return result + ']';
}
std::string MergeRowsExec::simple_string(int32_t max_fields) const { return "MergeRowsExec" + arg_string(max_fields); }
SparkPlan::JsonFields MergeRowsExec::json_fields() const {
    return {{"checkCardinality", check_cardinality() ? "true" : "false"},
        {"matchedCount", std::to_string(matched_instructions().size())},
        {"notMatchedCount", std::to_string(not_matched_instructions().size())},
        {"notMatchedBySourceCount", std::to_string(not_matched_by_source_instructions().size())}};
}
PlanningRDD::Ptr MergeRowsExec::do_execute() const {
    const auto backend = rdd_backend();
    const auto actual = catalyst::CurrentAccess::get().cast<const MergeRowsExec>(self());
    auto result = backend->merge_rows(actual, child()->execute());
    if (!result) throw std::logic_error("MergeRows RDD backend returned null");
    return result;
}
} // namespace lemo::execution::datasources::v2
