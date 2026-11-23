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
#include "cspark/catalyst/expressions/named_expression.hpp"
#include <unordered_map>
#include <array>
#include <duckdb/common/identifier.hpp>

namespace cspark::catalyst {
// Immutable input, first-ExprId index and the source name-candidate phase.
// Final resolution delegates nested extraction to the supported ExtractValue nodes.
class AttributeSeq {
public:
    using Resolver = std::function<bool(const std::string &, const std::string &)>;
    using Candidates = std::pair<std::vector<AttributePtr>, std::vector<std::string>>;
    explicit AttributeSeq(std::vector<AttributePtr> attributes);
    AttributeSeq(const AttributeSeq &other) : AttributeSeq(other.attributes_) {}
    const auto &attrs() const { return attributes_; }
    const AttributePtr &operator[](size_t ordinal) const { return attributes_.at(ordinal); }
    size_t size() const { return attributes_.size(); }
    int32_t index_of(const ExprId &id) const;
    static AttributeSeq from_normal_output(std::vector<AttributePtr> attributes);
    Candidates get_candidates_for_resolution(const std::vector<std::string> &name_parts, const Resolver &) const;
    std::vector<std::shared_ptr<const NamedExpression>> resolve_candidates(const std::vector<std::string> &name_parts,
        const Resolver &, const std::vector<AttributePtr> &candidates, const std::vector<std::string> &nested_fields) const;
    std::shared_ptr<const NamedExpression> resolve(const std::vector<std::string> &name_parts, const Resolver &) const;
private:
    using NameKey = std::vector<duckdb::Identifier>;
    struct NameKeyHash { size_t operator()(const NameKey &) const; };
    struct NameKeyEqual { bool operator()(const NameKey &, const NameKey &) const; };
    using NameIndex = std::unordered_map<NameKey, std::vector<AttributePtr>, NameKeyHash, NameKeyEqual>;
    const NameIndex &name_index(size_t qualifier_parts) const;
    Candidates match_with_three_or_less_qualifier_parts(const std::vector<std::string> &, const Resolver &) const;
    Candidates match_with_four_or_more_qualifier_parts(const std::vector<std::string> &, const Resolver &) const;
    const std::vector<AttributePtr> attributes_;
    bool has_three_or_less_qualifier_parts_ = true;
    mutable std::array<std::once_flag, 4> name_index_once_;
    mutable std::array<NameIndex, 4> name_indexes_;
    mutable std::once_flag index_once_;
    mutable std::unordered_map<ExprId, int32_t, ExprIdHash> index_;
};
class BoundReference final : public LeafExpression {
public:
    BoundReference(int32_t ordinal, duckdb::LogicalType type, bool nullable, std::optional<TypeAnnotationsPtr> annotations = {})
        : ordinal_(ordinal), type_(std::move(type)), nullable_(nullable),
          annotations_(annotations ? *annotations : TypeAnnotations::native_empty(type_)) { validate_type_annotations(type_, annotations_); }
    int32_t ordinal() const { return ordinal_; }
    duckdb::LogicalType data_type() const override { return type_; }
    TypeAnnotationsPtr type_annotations() const override { return annotations_; }
    bool nullable() const override { return nullable_; }
    std::string node_name() const override { return "BoundReference"; }
    std::string simple_string(size_t = 25) const override;
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
private:
    const int32_t ordinal_;
    const duckdb::LogicalType type_;
    const bool nullable_;
    const TypeAnnotationsPtr annotations_;
};
class BindReferences {
public:
    static Expression::Ptr bind_reference(const Expression::Ptr &, const AttributeSeq &, bool allow_failures = false);
    static std::vector<Expression::Ptr> bind_references(const std::vector<Expression::Ptr> &, const AttributeSeq &);
};
} // namespace cspark::catalyst
