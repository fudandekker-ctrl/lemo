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
#include "cspark/catalyst/expressions/ranking_window_functions.hpp"
#include <cctype>
namespace cspark::catalyst {
namespace {
[[noreturn]] void reject_buffer() {
    throw std::logic_error("Ranking window functions require native window state, not aggregate buffer/merge state");
}
void check_order(const Expression::Children &order) {
    for (const auto &child : order) if (!child) throw std::invalid_argument("null ranking ORDER expression");
}
}
bool RankingWindowFunction::binding_matches_input() const {
    return definition_ && definition_->kind() == kind();
}
duckdb::LogicalType RankingWindowFunction::data_type() const {
    if (!binding_matches_input()) throw std::logic_error("Ranking window function requires native binding");
    return definition_->result_type();
}
bool RankingWindowFunction::deterministic() const {
    return binding_matches_input() && definition_->deterministic() && Expression::deterministic();
}
bool RankingWindowFunction::throwable() const {
    return !binding_matches_input() || definition_->throwable() || Expression::throwable();
}
duckdb::LogicalType RankingWindowFunction::agg_buffer_schema() const { reject_buffer(); }
AggregateFunction::BufferAttributes RankingWindowFunction::agg_buffer_attributes() const { reject_buffer(); }
AggregateFunction::BufferAttributes RankingWindowFunction::input_agg_buffer_attributes() const { reject_buffer(); }
std::string RankingWindowFunction::pretty_name() const {
    switch (kind()) {
    case RankingWindowKind::RowNumber: return "row_number";
    case RankingWindowKind::Rank: return "rank";
    case RankingWindowKind::DenseRank: return "dense_rank";
    }
    throw std::logic_error("unknown ranking window function");
}
std::string RankingWindowFunction::sql() const {
    auto name = pretty_name();
    std::transform(name.begin(),name.end(),name.begin(),[](unsigned char c) { return static_cast<char>(std::toupper(c)); });
    return name + "()";
}
std::string RankingWindowFunction::arg_string(size_t fields) const {
    std::string result;
    for (const auto &child : children()) { if (!result.empty()) result += ", "; result += child->simple_string(fields); }
    return result;
}
Expression::JsonFields RankingWindowFunction::json_fields() const {
    return {{"nativeBound",binding_matches_input()?"true":"false"}};
}
bool RankingWindowFunction::same_parameters(const Expression &other) const {
    const auto &rank = static_cast<const RankingWindowFunction &>(other);
    return kind() == rank.kind() && ((!definition_ && !rank.definition_) ||
        (definition_ && rank.definition_ && definition_->equals(*rank.definition_)));
}
size_t RankingWindowFunction::parameter_hash() const {
    return static_cast<size_t>(kind()) ^ (definition_ ? definition_->hash_code() : 0);
}
Rank::Rank(Children order, Definition definition) : RankingWindowFunction(std::move(definition)), order_(std::move(order)) { check_order(order_); }
std::shared_ptr<const RankLike> Rank::with_order(const Children &order) const { return std::make_shared<Rank>(order,definition()); }
Expression::Ptr Rank::copy_with_children(Children order) const { return std::make_shared<Rank>(std::move(order),definition()); }
DenseRank::DenseRank(Children order, Definition definition) : RankingWindowFunction(std::move(definition)), order_(std::move(order)) { check_order(order_); }
std::shared_ptr<const RankLike> DenseRank::with_order(const Children &order) const { return std::make_shared<DenseRank>(order,definition()); }
Expression::Ptr DenseRank::copy_with_children(Children order) const { return std::make_shared<DenseRank>(std::move(order),definition()); }
} // namespace cspark::catalyst
