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
#pragma once
#include "cspark/catalyst/expressions/window_functions.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
namespace cspark::catalyst {
enum class RankingWindowKind { RowNumber, Rank, DenseRank };
// Immutable native function metadata. Ranking state belongs to DuckDB's
// window executor, and is never exposed as mergeable aggregate state.
class NativeRankingWindowDefinition {
public:
    virtual ~NativeRankingWindowDefinition() = default;
    virtual RankingWindowKind kind() const = 0;
    virtual const duckdb::LogicalType &result_type() const = 0;
    virtual bool deterministic() const = 0;
    virtual bool throwable() const = 0;
    virtual bool equals(const NativeRankingWindowDefinition &) const = 0;
    virtual size_t hash_code() const = 0;
};
class RankingWindowFunction : public AggregateFunction {
public:
    using Definition = std::shared_ptr<const NativeRankingWindowDefinition>;
    virtual RankingWindowKind kind() const = 0;
    const Definition &definition() const { return definition_; }
    bool binding_matches_input() const;
    bool resolved() const override { return binding_matches_input() && children_resolved(); }
    duckdb::LogicalType data_type() const override;
    bool nullable() const override { return false; }
    bool deterministic() const override;
    bool throwable() const override;
    duckdb::LogicalType agg_buffer_schema() const override;
    BufferAttributes agg_buffer_attributes() const override;
    BufferAttributes input_agg_buffer_attributes() const override;
    std::string pretty_name() const override;
    using AggregateFunction::sql;
    std::string sql() const override;
    std::string arg_string(size_t fields) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    explicit RankingWindowFunction(Definition definition) : definition_(std::move(definition)) {}
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
private:
    const Definition definition_;
};
class RowNumberLike : public RankingWindowFunction, public virtual AggregateWindowFunction {
protected:
    using RankingWindowFunction::RankingWindowFunction;
};
class RowNumber final : public LeafLike<RowNumberLike> {
public:
    explicit RowNumber(Definition definition = {}) : LeafLike(Children{},std::move(definition)) {}
    RankingWindowKind kind() const override { return RankingWindowKind::RowNumber; }
    std::string node_name() const override { return "RowNumber"; }
protected:
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("RowNumber expects zero children");
        return std::make_shared<RowNumber>(definition());
    }
};
class Rank final : public RankingWindowFunction, public RankLike {
public:
    explicit Rank(Children order = {}, Definition definition = {});
    RankingWindowKind kind() const override { return RankingWindowKind::Rank; }
    const Children &children() const override { return order_; }
    std::shared_ptr<const RankLike> with_order(const Children &order) const override;
    std::string node_name() const override { return "Rank"; }
protected:
    Ptr copy_with_children(Children) const override;
private:
    const Children order_;
};
class DenseRank final : public RankingWindowFunction, public RankLike {
public:
    explicit DenseRank(Children order = {}, Definition definition = {});
    RankingWindowKind kind() const override { return RankingWindowKind::DenseRank; }
    const Children &children() const override { return order_; }
    std::shared_ptr<const RankLike> with_order(const Children &order) const override;
    std::string node_name() const override { return "DenseRank"; }
protected:
    Ptr copy_with_children(Children) const override;
private:
    const Children order_;
};
} // namespace cspark::catalyst
