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
#include "cspark/catalyst/optimizer/like_simplification.hpp"
#include "cspark/catalyst/optimizer/collapse_project.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <algorithm>
#include <codecvt>
#include <limits>
#include <locale>
#include <typeinfo>

namespace cspark::catalyst {
namespace {
using Expr = Expression::Ptr;
enum class PatternKind { None, StartsWith, EndsWith, StartsAndEndsWith, Contains, EqualTo };
struct Pattern {
    PatternKind kind = PatternKind::None;
    std::string first, second;
    size_t utf16_length = 0;
    bool supplementary = false;
};

// Only constructor-pattern metadata is inspected here. Row matching, character
// length evaluation and all generated expressions execute in DuckDB.
Pattern classify(const std::string &pattern, char16_t escape_char) {
    std::u16string utf16;
    try {
        std::wstring_convert<std::codecvt_utf8_utf16<char16_t>, char16_t> converter;
        utf16 = converter.from_bytes(pattern);
        if (converter.converted() != pattern.size())
            throw UnsupportedLikeSimplificationPath("LikeSimplification pattern is not complete UTF-8 metadata");
    } catch (const std::range_error &) {
        throw UnsupportedLikeSimplificationPath("LikeSimplification pattern is not qualified UTF-8 metadata");
    }
    if (utf16.find(escape_char) != std::u16string::npos || pattern.find('_') != std::string::npos) return {};
    const auto first = pattern.find('%');
    if (first == std::string::npos) return {PatternKind::EqualTo, pattern, {}, 0, false};
    const auto second = pattern.find('%', first + 1);
    if (second == std::string::npos) {
        if (first == pattern.size() - 1 && first != 0)
            return {PatternKind::StartsWith, pattern.substr(0, first), {}, 0, false};
        if (first == 0 && pattern.size() > 1)
            return {PatternKind::EndsWith, pattern.substr(1), {}, 0, false};
        if (first != 0 && first + 1 < pattern.size()) {
            const bool supplementary = std::any_of(utf16.begin(), utf16.end(), [](char16_t unit) {
                return unit >= 0xd800 && unit <= 0xdfff;
            });
            return {PatternKind::StartsAndEndsWith, pattern.substr(0, first), pattern.substr(first + 1),
                utf16.size() - 1, supplementary};
        }
        return {};
    }
    if (first == 0 && second == pattern.size() - 1 && second > 1)
        return {PatternKind::Contains, pattern.substr(1, second - 1), {}, 0, false};
    return {};
}

void require_safe_input(const Expr &input) {
    if (!input->deterministic() || input->throwable())
        throw UnsupportedLikeSimplificationPath("LikeSimplification input elimination or duplication requires deterministic nonthrowing input");
}
void require_prefix_suffix(const Pattern &pattern) {
    if (pattern.kind != PatternKind::StartsAndEndsWith) return;
    if (pattern.supplementary)
        throw UnsupportedLikeSimplificationPath("LikeSimplification prefix/suffix UTF-16 threshold is not qualified for supplementary characters");
    if (pattern.utf16_length > static_cast<size_t>(std::numeric_limits<int32_t>::max()))
        throw UnsupportedLikeSimplificationPath("LikeSimplification source Int threshold exceeds the qualified metadata domain");
}

class Rewriter : public PredicateHelper {
public:
    explicit Rewriter(const LikeSimplificationBindings &bindings) : bindings_(bindings) {}
    std::optional<Expr> rewrite(const Expr &expression) const {
        if (const auto like = CurrentAccess::get().cast<const Like>(expression)) {
            const auto literal = CurrentAccess::get().cast<const Literal>(like->right());
            if (!literal || literal->data_type().id() != duckdb::LogicalTypeId::VARCHAR) return {};
            if (literal->value().IsNull()) {
                // Source checks NULL before checking the escape character.
                require_safe_input(like->left());
                validate_source(like);
                return [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value(duckdb::LogicalType::BOOLEAN)); }();
            }
            const auto pattern = classify(literal->value().GetValue<std::string>(), like->escape_char());
            if (pattern.kind == PatternKind::None) return {};
            if (pattern.kind == PatternKind::StartsAndEndsWith) {
                require_safe_input(like->left());
                require_prefix_suffix(pattern);
            }
            validate_source(like);
            return replacement(like->left(), pattern);
        }
        const auto multi = CurrentAccess::get().cast<const MultiLikeBase>(expression);
        if (!multi || !CollapseProject::is_cheap(multi->child())) return {};
        MultiLikeBase::Patterns remaining;
        std::vector<Pattern> matched;
        for (const auto &pattern : multi->patterns()) {
            const auto candidate = pattern ? classify(*pattern, u'\\') : Pattern{};
            if (candidate.kind == PatternKind::None) remaining.push_back(pattern);
            else matched.push_back(candidate);
        }
        // Empty/all-NULL/fully unsimplifiable collections retain identity and
        // do not demand services or qualification for a rewrite that won't run.
        if (matched.empty()) return {};
        require_safe_input(multi->child());
        for (const auto &pattern : matched) require_prefix_suffix(pattern);
        const bool all = matches_all(*multi);
        validate_source(multi);
        Expression::Children replacements;
        replacements.reserve(matched.size());
        for (const auto &pattern : matched) {
            auto result = replacement(multi->child(), pattern);
            if (multi->is_not_specified()) result = [&] { auto access = CurrentAccess::get(); return NodeFactory<Not>::make(access, std::move(result)); }();
            replacements.push_back(std::move(result));
        }
        const PredicateBuilder combine = [all](const Expr &left, const Expr &right) -> Expr {
            return all ? Expr([&] { auto access = CurrentAccess::get(); return NodeFactory<And>::make(access, left, right); }()) : Expr([&] { auto access = CurrentAccess::get(); return NodeFactory<Or>::make(access, left, right); }());
        };
        auto result = build_balanced_predicate(std::move(replacements), combine);
        if (remaining.empty()) return result;
        if (!bindings_.bind_multi)
            throw UnsupportedLikeSimplificationPath("LikeSimplification requires native residual MultiLike binding");
        const auto requested = multi->with_new_patterns(remaining);
        const auto rebound = bindings_.bind_multi(requested);
        if (!rebound || typeid(*rebound) != typeid(*multi) || rebound->patterns() != remaining ||
            !rebound->child()->fast_equals(*multi->child()) || !rebound->binding_matches_input() || !rebound->resolved())
            throw UnsupportedLikeSimplificationPath("LikeSimplification residual MultiLike binding changed source identity or lacks native qualification");
        validate_source(rebound);
        return combine(result, rebound);
    }
private:
    void validate_source(const Expr &source) const {
        if (!bindings_.validate_source)
            throw UnsupportedLikeSimplificationPath("LikeSimplification requires native source validation");
        bindings_.validate_source(source);
    }
    static bool matches_all(const MultiLikeBase &multi) {
        if (dynamic_cast<const LikeAll *>(&multi) || dynamic_cast<const NotLikeAll *>(&multi)) return true;
        if (dynamic_cast<const LikeAny *>(&multi) || dynamic_cast<const NotLikeAny *>(&multi)) return false;
        throw UnsupportedLikeSimplificationPath("LikeSimplification supports the four permanent MultiLike classes only");
    }
    static Expr string_literal(const Expr &input, const std::string &value) {
        auto result = [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value(value), input->type_annotations()); }();
        if (!result->data_type().EqualsIncludingCollation(input->data_type()))
            throw UnsupportedLikeSimplificationPath("LikeSimplification generated string literal requires the qualified native input type");
        return result;
    }
    Expr predicate(const Expr &input, const std::string &value, StringPredicateKind kind) const {
        if (!bindings_.bind_string_predicate)
            throw UnsupportedLikeSimplificationPath("LikeSimplification requires native string predicate binding");
        const auto literal = string_literal(input, value);
        PlanningBorrow<const StringPredicate> requested;
        switch (kind) {
        case StringPredicateKind::StartsWith: requested = [&] { auto access = CurrentAccess::get(); return NodeFactory<StartsWith>::make(access, input, literal); }(); break;
        case StringPredicateKind::EndsWith: requested = [&] { auto access = CurrentAccess::get(); return NodeFactory<EndsWith>::make(access, input, literal); }(); break;
        case StringPredicateKind::Contains: requested = [&] { auto access = CurrentAccess::get(); return NodeFactory<Contains>::make(access, input, literal); }(); break;
        }
        const auto result = bindings_.bind_string_predicate(requested);
        if (!result || typeid(*result) != typeid(*requested) || result->kind() != kind ||
            !result->left()->fast_equals(*input) || !result->right()->fast_equals(*literal) ||
            !result->binding_matches_input() || !result->resolved())
            throw UnsupportedLikeSimplificationPath("LikeSimplification native string predicate binding changed the source rewrite or lacks qualification");
        return result;
    }
    Expr comparison(const PlanningBorrow<const BinaryComparison> &requested) const {
        if (!bindings_.bind_comparison)
            throw UnsupportedLikeSimplificationPath("LikeSimplification requires native comparison binding");
        const auto result = bindings_.bind_comparison(requested);
        if (!result || typeid(*result) != typeid(*requested) ||
            !result->left()->fast_equals(*requested->left()) || !result->right()->fast_equals(*requested->right()) ||
            !result->binding_matches_input() || !result->resolved())
            throw UnsupportedLikeSimplificationPath("LikeSimplification native comparison binding changed the source rewrite or lacks qualification");
        return result;
    }
    Expr replacement(const Expr &input, const Pattern &pattern) const {
        switch (pattern.kind) {
        case PatternKind::StartsWith: return predicate(input, pattern.first, StringPredicateKind::StartsWith);
        case PatternKind::EndsWith: return predicate(input, pattern.first, StringPredicateKind::EndsWith);
        case PatternKind::Contains: return predicate(input, pattern.first, StringPredicateKind::Contains);
        case PatternKind::EqualTo: return comparison([&] { auto access = CurrentAccess::get(); return NodeFactory<EqualTo>::make(access, input, string_literal(input, pattern.first)); }());
        case PatternKind::StartsAndEndsWith: {
            if (!bindings_.bind_length)
                throw UnsupportedLikeSimplificationPath("LikeSimplification requires native Length binding");
            const auto length = bindings_.bind_length([&] { auto access = CurrentAccess::get(); return NodeFactory<Length>::make(access, input); }());
            if (!length || !length->child()->fast_equals(*input) || !length->binding_matches_input() || !length->resolved() ||
                !length->data_type().EqualsIncludingCollation(duckdb::LogicalType::BIGINT))
                throw UnsupportedLikeSimplificationPath("LikeSimplification native Length requires its qualified BIGINT result and unchanged input");
            // The source Int value is represented in native Length's BIGINT
            // domain; its Java UTF-16 count itself is unchanged.
            const auto threshold = [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value::BIGINT(static_cast<int64_t>(pattern.utf16_length))); }();
            const auto enough = comparison([&] { auto access = CurrentAccess::get(); return NodeFactory<GreaterThanOrEqual>::make(access, length, threshold); }());
            const auto prefix = predicate(input, pattern.first, StringPredicateKind::StartsWith);
            const auto suffix = predicate(input, pattern.second, StringPredicateKind::EndsWith);
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<And>::make(access, enough, [&] { auto access = CurrentAccess::get(); return NodeFactory<And>::make(access, prefix, suffix); }()); }();
        }
        case PatternKind::None: break;
        }
        throw std::logic_error("LikeSimplification replacement requires a matched pattern");
    }
    const LikeSimplificationBindings &bindings_;
};
} // namespace

LogicalPlan::Ptr LikeSimplification::apply(const LogicalPlan::Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null LikeSimplification plan");
    const auto binding_snapshot = bindings();
    const Rewriter rewriter(binding_snapshot);
    return plan->transform_all_expressions_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::LIKE_FAMLIY);
    }, rule_id(), [&](const Expression::Ptr &expression) { return rewriter.rewrite(expression); });
}
} // namespace cspark::catalyst
