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
#include "lemo/catalyst/expressions/ranking_window_functions.hpp"
#include <algorithm>
#include <cctype>
namespace lemo::catalyst {
namespace {
[[noreturn]] void reject_buffer() {
    throw std::logic_error("Ranking window functions require native window state, not aggregate buffer/merge state");
}
void check_order(const Expression::Children &order) {
    for (const auto &child : order) if (!child) throw std::invalid_argument("null ranking ORDER expression");
}
}
bool RankingWindowFunction::binding_matches_input() const {
    if(!definition() || definition()->kind()!=kind())return false;
    if(kind()!=RankingWindowKind::NTile)return true;
    if(!children_resolved() || children().size()!=1)return false;
    if (definition()->uses_runtime_buckets())
        return children()[0]->data_type() == duckdb::LogicalType::INTEGER;
    const auto count=IntegerLiteral::unapply(*children()[0]);
    return count && *count>0 && definition()->bucket_count()==count;
}
bool RankingWindowFunction::accepts_frame(const SpecifiedWindowFrame &frame) const {
    auto access = execution::CurrentAccess::get();
    if (kind() == RankingWindowKind::Rank && frame.frame_type() == RowFrame &&
        frame.native_rows_allow_empty() && frame.exclusion() == WindowFrameExclusion::NoOthers) {
        const auto controls = frame.value_boundary();
        return frame.resolved() && std::all_of(controls.begin(), controls.end(), [](const auto &control) {
            return control->foldable() && control->deterministic() && control->references().empty();
        });
    }
    return frame.exclusion() == WindowFrameExclusion::NoOthers && frame.frame_type() == (kind() == RankingWindowKind::CumeDist ? RangeFrame : RowFrame) &&
        access.cast<const UnboundedPreceding>(frame.lower()) && access.cast<const CurrentRow>(frame.upper());
}
duckdb::LogicalType RankingWindowFunction::data_type() const {
    if (!binding_matches_input()) throw std::logic_error("Ranking window function requires native binding");
    return definition()->result_type();
}
bool RankingWindowFunction::deterministic() const {
    return binding_matches_input() && definition()->deterministic() && Expression::deterministic();
}
bool RankingWindowFunction::throwable() const {
    return !binding_matches_input() || definition()->throwable() || Expression::throwable();
}
duckdb::LogicalType RankingWindowFunction::agg_buffer_schema() const { reject_buffer(); }
AggregateFunction::BufferAttributes RankingWindowFunction::agg_buffer_attributes() const { reject_buffer(); }
AggregateFunction::BufferAttributes RankingWindowFunction::input_agg_buffer_attributes() const { reject_buffer(); }
std::string RankingWindowFunction::pretty_name() const {
    switch (kind()) {
    case RankingWindowKind::RowNumber: return "row_number";
    case RankingWindowKind::Rank: return "rank";
    case RankingWindowKind::DenseRank: return "dense_rank";
    case RankingWindowKind::PercentRank: return "percent_rank";
    case RankingWindowKind::CumeDist: return "cume_dist";
    case RankingWindowKind::NTile: return "ntile";
    }
    throw std::logic_error("unknown ranking window function");
}
std::string RankingWindowFunction::sql() const {
    auto name = pretty_name();
    std::transform(name.begin(),name.end(),name.begin(),[](unsigned char c) { return static_cast<char>(std::toupper(c)); });
    return name + (kind()==RankingWindowKind::NTile?"("+children()[0]->sql()+")":"()");
}
std::string RankingWindowFunction::arg_string(int32_t fields) const {
    std::string result;
    for (const auto &child : children()) { if (!result.empty()) result += ", "; result += child->simple_string(fields); }
    return result;
}
Expression::JsonFields RankingWindowFunction::json_fields() const {
    return {{"nativeBound",binding_matches_input()?"true":"false"}};
}
bool RankingWindowFunction::same_parameters(const Expression &other) const {
    const auto &rank = static_cast<const RankingWindowFunction &>(other);
    return kind() == rank.kind() && ((!definition() && !rank.definition()) ||
        (definition() && rank.definition() && definition()->equals(*rank.definition())));
}
size_t RankingWindowFunction::parameter_hash() const {
    return static_cast<size_t>(kind()) ^ (definition() ? definition()->hash_code() : 0);
}
Rank::Prepared Rank::prepare(PlanningOwnerAccess &access, Children order, Definition definition) {
    auto origin = capture_origin();
    auto native = prepare_definition(access, std::move(definition));
    check_order(order);
    std::vector<cppgc::Member<const Expression>> stored;
    stored.reserve(order.size());
    for (const auto &child : order) stored.push_back(access.member(child));
    return {{std::move(origin), std::move(native), Fields(std::make_tuple(std::move(stored)))}};
}
PlanningBorrow<const RankLike> Rank::with_order(const Children &order) const { auto access = execution::CurrentAccess::get(); return NodeFactory<Rank>::make(access, order, definition()); }
Expression::Ptr Rank::copy_with_children(Children order) const { auto access = execution::CurrentAccess::get(); return NodeFactory<Rank>::make(access, std::move(order), definition()); }
DenseRank::Prepared DenseRank::prepare(PlanningOwnerAccess &access, Children order, Definition definition) {
    auto origin = capture_origin();
    auto native = prepare_definition(access, std::move(definition));
    check_order(order);
    std::vector<cppgc::Member<const Expression>> stored;
    stored.reserve(order.size());
    for (const auto &child : order) stored.push_back(access.member(child));
    return {{std::move(origin), std::move(native), Fields(std::make_tuple(std::move(stored)))}};
}
PlanningBorrow<const RankLike> DenseRank::with_order(const Children &order) const { auto access = execution::CurrentAccess::get(); return NodeFactory<DenseRank>::make(access, order, definition()); }
Expression::Ptr DenseRank::copy_with_children(Children order) const { auto access = execution::CurrentAccess::get(); return NodeFactory<DenseRank>::make(access, std::move(order), definition()); }
PercentRank::Prepared PercentRank::prepare(PlanningOwnerAccess &access, Children order, Definition definition, AttributePtr size) {
    auto origin = capture_origin();
    auto native = prepare_definition(access, std::move(definition));
    auto partition_size = prepare_partition_size(access, size ? size : default_partition_size());
    check_order(order);
    std::vector<cppgc::Member<const Expression>> stored;
    stored.reserve(order.size());
    for (const auto &child : order) stored.push_back(access.member(child));
    return {{std::move(origin), std::move(native), std::move(partition_size), Fields(std::make_tuple(std::move(stored)))}};
}
PlanningBorrow<const RankLike> PercentRank::with_order(const Children &order) const {
    auto access = execution::CurrentAccess::get(); return NodeFactory<PercentRank>::make(access, order, definition(), n());
}
Expression::Ptr PercentRank::copy_with_children(Children order) const {
    auto access = execution::CurrentAccess::get(); return NodeFactory<PercentRank>::make(access, std::move(order), definition(), n());
}
TypeCheckResult NTile::check_input_data_types() const {
    const bool runtime = definition() && definition()->uses_runtime_buckets();
    if(!runtime && !buckets()->foldable())return {TypeCheckResult::Kind::DataTypeMismatch,"NON_FOLDABLE_INPUT",{{"inputName","buckets"},{"inputExpr",buckets()->sql()}}};
    if(buckets()->data_type()!=duckdb::LogicalType::INTEGER)
        return {TypeCheckResult::Kind::DataTypeMismatch,"UNEXPECTED_INPUT_TYPE",{{"paramIndex","first"},{"requiredType","INTEGER"},{"inputType",buckets()->data_type().ToString()}}};
    if (runtime) return {};
    if(const auto literal=execution::CurrentAccess::get().cast<const Literal>(buckets())) {
        const auto count=IntegerLiteral::unapply(*literal);
        if(!count || *count<=0)return {TypeCheckResult::Kind::DataTypeMismatch,"VALUE_OUT_OF_RANGE",{{"exprName","buckets"},{"valueRange","(0, 2147483647]"},{"currentValue",literal->sql()}}};
    }
    return {}; // Native binding freezes a nonliteral foldable control first.
}
} // namespace lemo::catalyst
