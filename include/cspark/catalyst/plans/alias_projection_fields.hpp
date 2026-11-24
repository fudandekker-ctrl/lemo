// Explicit storage for alias projection alternatives, preserving structural keys.
#pragma once
#include "cspark/catalyst/expressions/attribute_set.hpp"
#include "cspark/catalyst/expressions/expression_set.hpp"
#include <unordered_map>
namespace cspark::catalyst {
using AliasProjectionMap = std::unordered_map<Expression::Ptr, std::vector<AttributePtr>,
    ExpressionHash, StructuralExpressionEquals>;
using StoredAliasProjectionMap = std::unordered_map<cppgc::Member<const Expression>,
    std::vector<cppgc::Member<const Attribute>>, ExpressionHash, StructuralExpressionEquals>;
template<> struct FieldCodec<AliasProjectionMap> {
    using Stored = StoredAliasProjectionMap;
    static Stored store(PlanningOwnerAccess &access, const AliasProjectionMap &values) {
        Stored stored;
        stored.reserve(values.size());
        for (const auto &entry : values) {
            std::vector<cppgc::Member<const Attribute>> alternatives;
            alternatives.reserve(entry.second.size());
            for (const auto &attribute : entry.second) alternatives.push_back(access.member(attribute));
            stored.emplace(access.member(entry.first), std::move(alternatives));
        }
        return stored;
    }
};
template<> struct FieldRead<StoredAliasProjectionMap> {
    using Local = AliasProjectionMap;
    static Local read(PlanningOwnerAccess &access, const StoredAliasProjectionMap &stored) {
        PlanningFieldTraits<StoredAliasProjectionMap>::pin_into(access, stored);
        Local result;
        result.reserve(stored.size());
        for (const auto &entry : stored) {
            std::vector<AttributePtr> alternatives;
            alternatives.reserve(entry.second.size());
            for (const auto &attribute : entry.second) alternatives.push_back(access.local(attribute));
            result.emplace(access.local(entry.first), std::move(alternatives));
        }
        return result;
    }
};
} // namespace cspark::catalyst
