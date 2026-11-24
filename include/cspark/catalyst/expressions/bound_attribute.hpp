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
namespace detail {
using AttributeNameKey = std::vector<duckdb::Identifier>;
struct AttributeNameKeyHash { size_t operator()(const AttributeNameKey &) const; };
struct AttributeNameKeyEqual { bool operator()(const AttributeNameKey &, const AttributeNameKey &) const; };
}
template<> struct PlanningNativePolicy<detail::AttributeNameKeyHash> : std::true_type {};
template<> struct PlanningNativePolicy<detail::AttributeNameKeyEqual> : std::true_type {};
class AttributeSeq;
class AttributeSeqStored {
    using NameIndex = std::unordered_map<detail::AttributeNameKey, std::vector<cppgc::Member<const Attribute>>,
        detail::AttributeNameKeyHash, detail::AttributeNameKeyEqual>;
    using IdIndex = std::unordered_map<ExprId, int32_t, ExprIdHash>;
    using Fields = PlanningFields<std::vector<cppgc::Member<const Attribute>>, NameIndex, NameIndex, NameIndex, NameIndex, IdIndex, bool>;
private:
    explicit AttributeSeqStored(std::vector<cppgc::Member<const Attribute>> attributes)
        : fields_(std::make_tuple(std::move(attributes), NameIndex{}, NameIndex{}, NameIndex{}, NameIndex{}, IdIndex{}, true)) {}
public:
    AttributeSeqStored(const AttributeSeqStored &other) : AttributeSeqStored(other.fields_.get<0>()) { fields_.get<6>() = other.fields_.get<6>(); }
    AttributeSeqStored(AttributeSeqStored &&other) noexcept : fields_(std::move(other.fields_)) {}
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    friend class AttributeSeq;
    mutable Fields fields_;
    mutable std::array<std::once_flag, 4> name_index_once_;
    mutable std::once_flag index_once_;
    NameIndex &name_index_storage(size_t width) const {
        switch(width) {
        case 0: return fields_.get<1>();
        case 1: return fields_.get<2>();
        case 2: return fields_.get<3>();
        case 3: return fields_.get<4>();
        default: throw std::out_of_range("attribute qualifier width");
        }
    }
};
template<> struct PlanningFieldTraits<AttributeSeqStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const AttributeSeqStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const AttributeSeqStored &value) { value.pin_into(access); }
};
// Owner-frame read envelope. Only AttributeSeqStored may be retained in a graph.
class AttributeSeq {
public:
    using Resolver = std::function<bool(const std::string &, const std::string &)>;
    using Candidates = std::pair<std::vector<AttributePtr>, std::vector<std::string>>;
    explicit AttributeSeq(std::vector<AttributePtr> attributes);
    AttributeSeq(const AttributeSeq &) = default;
    AttributeSeq(AttributeSeq &&) = default;
    std::vector<AttributePtr> attrs() const;
    AttributePtr operator[](size_t ordinal) const;
    size_t size() const;
    int32_t index_of(const ExprId &id) const;
    static AttributeSeq from_normal_output(std::vector<AttributePtr> attributes);
    Candidates get_candidates_for_resolution(const std::vector<std::string> &, const Resolver &) const;
    std::vector<NamedExpressionPtr> resolve_candidates(const std::vector<std::string> &, const Resolver &,
        const std::vector<AttributePtr> &, const std::vector<std::string> &) const;
    NamedExpressionPtr resolve(const std::vector<std::string> &, const Resolver &) const;
private:
    using NameKey = detail::AttributeNameKey;
    using NameIndex = AttributeSeqStored::NameIndex;
    const NameIndex &name_index(size_t) const;
    Candidates match_with_three_or_less_qualifier_parts(const std::vector<std::string> &, const Resolver &) const;
    Candidates match_with_four_or_more_qualifier_parts(const std::vector<std::string> &, const Resolver &) const;
    explicit AttributeSeq(FrameLocal<AttributeSeqStored> value) : local_(std::move(value)) {}
    static FrameLocal<AttributeSeqStored> prepare_local(std::vector<AttributePtr>);
    const AttributeSeqStored &stored(PlanningOwnerAccess &access) const { return local_.checked(access); }
    FrameLocal<AttributeSeqStored> local_;
    friend struct FieldRead<AttributeSeqStored>;
    friend struct FieldCodec<AttributeSeq>;
};
template<> struct FieldRead<AttributeSeqStored> {
    using Local = AttributeSeq;
    static Local read(PlanningOwnerAccess &access, const AttributeSeqStored &stored) {
        return AttributeSeq(FrameLocal<AttributeSeqStored>::load(access, stored));
    }
};
template<> struct FieldCodec<AttributeSeq> {
    using Stored = AttributeSeqStored;
    static Stored store(PlanningOwnerAccess &access, AttributeSeq value) {
        return std::move(value.local_).for_fields(access);
    }
};
class BoundReference final : public LeafExpression {
public:
private:
    struct GCArgs;
public:
    BoundReference(PlanningOwnerAccess &, GCArgs &&) noexcept;
    int32_t ordinal() const { return stored_ordinal(); }
    duckdb::LogicalType data_type() const override { return stored_type(); }
    TypeAnnotationsPtr type_annotations() const override { return stored_annotations(); }
    bool nullable() const override { return stored_nullable(); }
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
    using Fields = PlanningFields<int32_t, QualifiedNative<duckdb::LogicalType>, bool, QualifiedNative<TypeAnnotationsPtr>>;
    struct GCArgs { PreparedOrigin origin; LeafLike<Expression>::PreparedChildren children; Fields fields; };
    struct Prepared { GCArgs args; };
    friend class NodeFactory<BoundReference>;
    static Prepared prepare(PlanningOwnerAccess &, int32_t, duckdb::LogicalType, bool, std::optional<TypeAnnotationsPtr> = {});
    const Fields fields_;
    int32_t stored_ordinal() const { return fields_.get<0>(); }
    const duckdb::LogicalType &stored_type() const { return fields_.get<1>().get(); }
    bool stored_nullable() const { return fields_.get<2>(); }
    const TypeAnnotationsPtr &stored_annotations() const { return fields_.get<3>().get(); }
public:
    void Trace(cppgc::Visitor *visitor) const override { LeafExpression::Trace(visitor); fields_.Trace(visitor); }

};
class BindReferences {
public:
    static Expression::Ptr bind_reference(const Expression::Ptr &, const AttributeSeq &, bool allow_failures = false);
    static std::vector<Expression::Ptr> bind_references(const std::vector<Expression::Ptr> &, const AttributeSeq &);
};
} // namespace cspark::catalyst
