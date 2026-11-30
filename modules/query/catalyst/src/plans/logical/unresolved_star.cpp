// Apache Spark 4.0.1 unresolved.scala:417-520,766-767; fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#include "lemo/catalyst/analysis/unresolved_star.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include "lemo/catalyst/expressions/metadata_attribute.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include <limits>
namespace lemo::catalyst {
namespace {
std::string sql_id(const std::string &name) {
    std::string result = "`";
    for (char c : name) { result += c; if (c == '`') result += c; }
    return result + '`';
}
}
bool UnresolvedStarBase::matched_qualifier(const Attribute &attribute,
        const std::vector<std::string> &parts, const Resolver &resolver) {
    const auto &qualifier = attribute.qualifier();
    if (parts.size() > qualifier.size()) return false;
    const auto offset = qualifier.size() - parts.size();
    for (size_t i = 0; i < parts.size(); ++i) if (!resolver(parts[i], qualifier[offset + i])) return false;
    return true;
}
bool UnresolvedStarBase::is_qualified_by_table(const LogicalPlan &input, const Resolver &resolver) const {
    if (!target()) return false;
    for (auto attribute : input.output()) if (matched_qualifier(*attribute, *target(), resolver)) return true;
    return false;
}
UnresolvedStarBase::Expanded UnresolvedStarBase::expand(const LogicalPlan &input, const Resolver &resolver) const {
    return expand_star(input.output(), input.metadata_output(),
        [&](const auto &parts, const auto &compare) { return input.resolve(parts, compare); }, input.input_set().to_seq(), resolver);
}
UnresolvedStarBase::Expanded UnresolvedStarBase::expand_star(const Attributes &output, const Attributes &metadata,
        const Resolve &resolve, const Attributes &suggested, const Resolver &resolver, bool cleanup_nested_aliases) const {
    if (!target()) return {output.begin(), output.end()};
    if (!resolver || !resolve) throw std::invalid_argument("star expansion requires resolver");
    Expanded expanded;
    for (auto attribute : metadata) {
        const MetadataColumnHelper helper(attribute);
        if (helper.qualified_access_only()) {
            auto visible = helper.mark_as_allow_any_access();
            if (matched_qualifier(*visible, *target(), resolver)) expanded.push_back(visible);
        }
    }
    for (auto attribute : output) if (matched_qualifier(*attribute, *target(), resolver)) expanded.push_back(attribute);
    if (!expanded.empty()) return expanded;
    // Table qualification takes precedence over STRUCT expansion.
    if (auto attribute = resolve(*target(), resolver)) {
        Expression::Ptr normalized = attribute;
        if (cleanup_nested_aliases)
            if (const auto alias = CurrentAccess::get().cast<const Alias>(attribute)) normalized = alias->child();
        const auto type = normalized->data_type();
        if (!duckdb::StructType::IsStruct(type)) {
            std::string names = "List(";
            for (size_t i = 0; i < target()->size(); ++i) { if (i) names += ", "; names += (*target())[i]; }
            throw AnalysisException("_LEGACY_ERROR_TEMP_1050", "", {{"attributes", names + ')'}}, origin(), "star target is not STRUCT");
        }
        auto access = CurrentAccess::get();
        const auto &fields = duckdb::StructType::GetChildTypes(type);
        if (fields.size() > size_t(std::numeric_limits<int32_t>::max())) throw std::overflow_error("star STRUCT field count exceeds Int32");
        for (size_t i = 0; i < fields.size(); ++i) {
            const auto extract = NodeFactory<GetStructField>::make(access, normalized, int32_t(i));
            expanded.push_back(NodeFactory<Alias>::make(access, extract, fields[i].first.GetIdentifierName()));
        }
        return expanded;
    }
    std::string from, name;
    for (auto attribute : suggested) { if (!from.empty()) from += ", "; from += sql_id(attribute->name()); }
    for (const auto &part : *target()) { if (!name.empty()) name += '.'; name += part; }
    throw AnalysisException("CANNOT_RESOLVE_STAR_EXPAND", "", {{"targetString", sql_id(name)}, {"columns", from}},
        origin(), "cannot resolve star expansion");
}
std::string UnresolvedStar::arg_string(int32_t) const {
    std::string result;
    if (target()) for (const auto &part : *target()) result += part + '.';
    return result + '*';
}
AnyTreeNode::JsonFields UnresolvedStar::json_fields() const {
    if (!target()) return {{"target", "null"}};
    std::string names = "[";
    for (size_t i = 0; i < target()->size(); ++i) { if (i) names += ','; names += quote_json((*target())[i]); }
    return {{"target", names + ']'}};
}
size_t UnresolvedStar::parameter_hash() const {
    size_t hash = target() ? 1 : 0;
    if (target()) for (const auto &part : *target()) hash = hash * 31 + std::hash<std::string>{}(part);
    return hash;
}
} // namespace lemo::catalyst
