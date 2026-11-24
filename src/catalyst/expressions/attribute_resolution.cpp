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
#include "cspark/catalyst/expressions/bound_attribute.hpp"
#include "cspark/catalyst/expressions/metadata_attribute.hpp"
#include "cspark/catalyst/expressions/complex_type_extractors.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/analysis/name_resolution_error.hpp"

namespace cspark::catalyst {
size_t detail::AttributeNameKeyHash::operator()(const detail::AttributeNameKey &key) const {
    size_t hash = 0;
    for (const auto &part : key) hash ^= static_cast<size_t>(part.Hash()) + 0x9e3779b9 + (hash << 6) + (hash >> 2);
    return hash;
}
bool detail::AttributeNameKeyEqual::operator()(const detail::AttributeNameKey &left, const detail::AttributeNameKey &right) const { return left == right; }
const AttributeSeq::NameIndex &AttributeSeq::name_index(size_t qualifier_parts) const {
    auto access = execution::CurrentAccess::get();
    const auto &value = stored(access);
    std::call_once(value.name_index_once_.at(qualifier_parts), [&] {
        NameIndex index;
        for (const auto &attribute : attrs()) {
            const auto &qualifier = attribute->qualifier();
            if ((qualifier_parts == 1 && qualifier.empty()) ||
                (qualifier_parts == 2 && (qualifier.size() < 2 || qualifier.size() > 3)) ||
                (qualifier_parts == 3 && qualifier.size() != 3)) continue;
            NameKey key;
            for (size_t i = qualifier.size() - qualifier_parts; qualifier_parts && i < qualifier.size(); ++i)
                key.emplace_back(qualifier[i]);
            key.emplace_back(attribute->name());
            auto &entries = index[std::move(key)];
            if (std::none_of(entries.begin(), entries.end(), [&](const auto &entry) { return access.local(entry)->fast_equals(*attribute); })) entries.push_back(access.member(attribute));
        }
        value.name_index_storage(qualifier_parts) = std::move(index);
    });
    return value.name_index_storage(qualifier_parts);
}
AttributeSeq AttributeSeq::from_normal_output(std::vector<AttributePtr> attributes) {
    for (auto &attribute : attributes) attribute = MetadataColumnHelper(attribute).mark_as_allow_any_access();
    return AttributeSeq(std::move(attributes));
}
AttributeSeq::Candidates AttributeSeq::match_with_three_or_less_qualifier_parts(
    const std::vector<std::string> &parts, const Resolver &resolver) const {
    for (size_t width = 3; width > 0; --width) {
        if (parts.size() <= width) continue;
        NameKey key;
        for (size_t i = 0; i <= width; ++i) key.emplace_back(parts[i]);
        const auto &index = name_index(width);
        const auto found = index.find(key);
        std::vector<AttributePtr> matches;
        if (found != index.end()) for (const auto &member : found->second) {
            auto access = execution::CurrentAccess::get();
            auto attribute = access.local(member);
            // collectMatches rewrites the display name before qualifier filtering.
            if (!resolver(attribute->name(), parts[width])) continue;
            auto renamed = attribute->with_name(parts[width]);
            const auto &qualifier = renamed->qualifier();
            bool match = true;
            for (size_t i = 0; i < width && match; ++i) match = resolver(parts[i], qualifier[qualifier.size() - width + i]);
            if (match) matches.push_back(std::move(renamed));
        }
        if (!matches.empty()) return {std::move(matches), {parts.begin() + width + 1, parts.end()}};
    }
    const auto &name = parts.at(0);
    const auto &direct = name_index(0);
    const auto found = direct.find(NameKey{duckdb::Identifier(name)});
    std::vector<AttributePtr> matches;
    if (found != direct.end()) for (const auto &member : found->second) {
        auto access = execution::CurrentAccess::get();
        auto attribute = access.local(member);
        if (!resolver(attribute->name(), name)) continue;
        auto renamed = attribute->with_name(name);
        if (!MetadataColumnHelper(renamed).qualified_access_only()) matches.push_back(std::move(renamed));
    }
    return {std::move(matches), {parts.begin() + 1, parts.end()}};
}
AttributeSeq::Candidates AttributeSeq::match_with_four_or_more_qualifier_parts(
    const std::vector<std::string> &parts, const Resolver &resolver) const {
    const auto &direct = name_index(0);
    for (size_t i = parts.size(); i > 0; --i) {
        const auto name_index = i - 1;
        const auto found = direct.find(NameKey{duckdb::Identifier(parts[name_index])});
        std::vector<AttributePtr> matches;
        if (found != direct.end()) for (const auto &member : found->second) {
        auto access = execution::CurrentAccess::get();
        auto attribute = access.local(member);
            if (name_index == 0 && MetadataColumnHelper(attribute).qualified_access_only()) continue;
            const auto &qualifier = attribute->qualifier();
            if (!resolver(parts[name_index], attribute->name()) || qualifier.size() < name_index) continue;
            bool match = true;
            for (size_t j = 0; j < name_index && match; ++j) match = resolver(qualifier[qualifier.size() - name_index + j], parts[j]);
            if (match) matches.push_back(attribute->with_name(parts[name_index]));
        }
        if (!matches.empty()) return {std::move(matches), {parts.begin() + i, parts.end()}};
    }
    return {};
}
AttributeSeq::Candidates AttributeSeq::get_candidates_for_resolution(
    const std::vector<std::string> &parts, const Resolver &resolver) const {
    if (!resolver) throw std::invalid_argument("empty attribute name resolver");
    auto access = execution::CurrentAccess::get();
    auto result = stored(access).fields_.get<6>() ? match_with_three_or_less_qualifier_parts(parts, resolver) :
        match_with_four_or_more_qualifier_parts(parts, resolver);
    auto &candidates = result.first;
    if (candidates.size() > 1) candidates.erase(std::remove_if(candidates.begin(), candidates.end(),
        [](const auto &candidate) { return candidate->metadata().contains("__is_duplicate"); }), candidates.end());
    return result;
}
std::vector<NamedExpressionPtr> AttributeSeq::resolve_candidates(
    const std::vector<std::string> &, const Resolver &resolver, const std::vector<AttributePtr> &candidates,
    const std::vector<std::string> &nested_fields) const {
    auto current = execution::CurrentAccess::get();
    (void)stored(current);
    std::vector<AttributePtr> distinct;
    for (const auto &candidate : candidates) {
        if (!candidate) throw std::invalid_argument("null resolution candidate");
        if (std::none_of(distinct.begin(), distinct.end(), [&](const auto &entry) { return entry->fast_equals(*candidate); })) distinct.push_back(candidate);
    }
    for (auto &candidate : distinct) candidate = MetadataColumnHelper(candidate).mark_as_allow_any_access();
    if (distinct.size() == 1 && !nested_fields.empty()) {
        auto access = execution::CurrentAccess::get();
        Expression::Ptr extracted = access.cast<const Expression>(distinct[0]);
        for (const auto &field : nested_fields) extracted = ExtractValue::apply(extracted, access.cast<const Expression>(NodeFactory<Literal>::make(access, duckdb::Value(field))), resolver);
        return {access.cast<const NamedExpression>(NodeFactory<Alias>::make(access, std::move(extracted), nested_fields.back()))};
    }
    std::vector<NamedExpressionPtr> result;
    auto access = execution::CurrentAccess::get();
    for (const auto &attribute : distinct) result.push_back(access.cast<const NamedExpression>(attribute));
    return result;
}
NamedExpressionPtr AttributeSeq::resolve(const std::vector<std::string> &parts, const Resolver &resolver) const {
    const auto candidates = get_candidates_for_resolution(parts, resolver);
    const auto resolved = resolve_candidates(parts, resolver, candidates.first, candidates.second);
    if (resolved.empty()) return {};
    if (resolved.size() == 1) return resolved[0];
    std::vector<std::string> names;
    for (const auto &expression : resolved) {
        auto attribute = expression->to_attribute();
        auto name = attribute->qualifier(); name.push_back(attribute->name());
        names.push_back(quote_resolution_name(name));
    }
    std::sort(names.begin(), names.end());
    std::string references = "[";
    for (size_t i = 0; i < names.size(); ++i) { if (i) references += ", "; references += names[i]; }
    throw NameResolutionError("AMBIGUOUS_REFERENCE", "42704", {{"name", quote_resolution_name(parts)}, {"referenceNames", references + ']'}});
}
} // namespace cspark::catalyst
