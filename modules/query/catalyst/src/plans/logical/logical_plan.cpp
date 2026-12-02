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
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include "lemo/catalyst/analysis/name_resolution_error.hpp"
#include "lemo/catalyst/util/attribute_name_parser.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/errors/data_type_errors_base.hpp"

namespace lemo::catalyst {
namespace { struct MetadataErrorFormatter final : lemo::sql::errors::DataTypeErrorsBase {}; }
LogicalPlan::Attributes LogicalPlan::metadata_output() const {
    Attributes result;
    for (const auto &child : children()) {
        auto metadata = child->metadata_output();
        result.insert(result.end(),metadata.begin(),metadata.end());
    }
    return result;
}
PlanningBorrow<const AttributeReference> LogicalPlan::get_metadata_attribute_by_name_opt(const std::string &name,const Resolver &resolver) const {
    auto access = CurrentAccess::get();
    auto attributes = metadata_output();
    auto regular = output(); attributes.insert(attributes.end(),regular.begin(),regular.end());
    for (const auto &attribute : attributes) {
        auto reference = access.cast<const AttributeReference>(attribute);
        if (!reference) continue;
        auto metadata = MetadataAttributeWithLogicalName::unapply(reference);
        if (metadata && resolver(name,metadata->second)) return metadata->first;
    }
    return {};
}
PlanningBorrow<const AttributeReference> LogicalPlan::get_metadata_attribute_by_name(const std::string &name,const Resolver &resolver) const {
    auto access = CurrentAccess::get();
    if (auto found = get_metadata_attribute_by_name_opt(name,resolver)) return found;
    auto attributes = metadata_output();
    auto regular = output(); attributes.insert(attributes.end(),regular.begin(),regular.end());
    std::vector<std::string> available;
    for (const auto &attribute : attributes) {
        auto reference = access.cast<const AttributeReference>(attribute);
        if (!reference) continue;
        auto metadata = MetadataAttributeWithLogicalName::unapply(reference);
        if (metadata && std::find(available.begin(),available.end(),metadata->second) == available.end()) available.push_back(metadata->second);
    }
    std::map<std::string,std::string> parameters{{"objectName",MetadataErrorFormatter{}.to_sql_id(name)}};
    if (!available.empty()) {
        std::string proposal;
        for (size_t i=0;i<std::min<size_t>(available.size(),5);++i) {
            if (i) proposal += ", ";
            proposal += MetadataErrorFormatter{}.to_sql_id(available[i]);
        }
        parameters.emplace("proposal",std::move(proposal));
    }
    throw NameResolutionError(available.empty()?"UNRESOLVED_COLUMN.WITHOUT_SUGGESTION":"UNRESOLVED_COLUMN.WITH_SUGGESTION","42703",std::move(parameters),origin());
}
bool LogicalPlan::is_streaming() const {
    auto &slot = logical_fields_.get<0>();
    if (!slot) {
        auto next = std::any_of(children().begin(), children().end(), [](const Ptr &p) { return p->is_streaming(); });
        if (!slot) slot = next;
    }
    return *slot;
}
bool LogicalPlan::resolved() const {
    auto &slot = logical_fields_.get<1>();
    if (!slot) {
        auto next = std::all_of(expressions().begin(), expressions().end(), [](const ExprPtr &e) { return e->resolved(); }) && children_resolved();
        if (!slot) slot = next;
    }
    return *slot;
}
bool LogicalPlan::children_resolved() const { return std::all_of(children().begin(),children().end(),[](const Ptr &p) { return p->resolved(); }); }
std::string LogicalPlan::state_prefix() const {
    if (!resolved()) return "'";
    const auto prefix = QueryPlan<LogicalPlan>::state_prefix();
    return prefix.empty() && is_streaming() ? "~" : prefix;
}
std::string LogicalPlan::verbose_string_with_suffix(int32_t fields) const {
    const auto &cached = cached_statistics();
    return QueryPlan<LogicalPlan>::verbose_string(fields) + (cached ? ", " + cached->to_string() : "");
}
AttributeSeq LogicalPlan::child_attributes() const {
    auto access = CurrentAccess::get();
    auto &slot = logical_fields_.get<2>();
    if (!slot) { auto next = AttributeSeq::from_normal_output(all_attributes()); if (!slot) slot.emplace(FieldCodec<AttributeSeq>::store(access, std::move(next))); }
    return FieldRead<AttributeSeqStored>::read(access, *slot);
}
AttributeSeq LogicalPlan::child_metadata_attributes() const {
    auto access = CurrentAccess::get();
    auto &slot = logical_fields_.get<3>();
    if (!slot) {
        Attributes attributes;
        for (const auto &child : children()) {
            auto metadata = child->metadata_output();
            attributes.insert(attributes.end(),metadata.begin(),metadata.end());
        }
        auto next = AttributeSeq(std::move(attributes));
        if (!slot) slot.emplace(FieldCodec<AttributeSeq>::store(access, std::move(next)));
    }
    return FieldRead<AttributeSeqStored>::read(access, *slot);
}
AttributeSeq LogicalPlan::output_attributes() const {
    auto access = CurrentAccess::get();
    auto &slot = logical_fields_.get<4>();
    if (!slot) { auto next = AttributeSeq::from_normal_output(output()); if (!slot) slot.emplace(FieldCodec<AttributeSeq>::store(access, std::move(next))); }
    return FieldRead<AttributeSeqStored>::read(access, *slot);
}
AttributeSeq LogicalPlan::output_metadata_attributes() const {
    auto access = CurrentAccess::get();
    auto &slot = logical_fields_.get<5>();
    if (!slot) { auto next = AttributeSeq(metadata_output()); if (!slot) slot.emplace(FieldCodec<AttributeSeq>::store(access, std::move(next))); }
    return FieldRead<AttributeSeqStored>::read(access, *slot);
}
LogicalPlan::Named LogicalPlan::resolve_children(const std::vector<std::string> &parts,const Resolver &resolver) const {
    auto found = child_attributes().resolve(parts,resolver);
    return found ? found : child_metadata_attributes().resolve(parts,resolver);
}
LogicalPlan::Named LogicalPlan::resolve(const std::vector<std::string> &parts,const Resolver &resolver) const {
    auto found = output_attributes().resolve(parts,resolver);
    return found ? found : output_metadata_attributes().resolve(parts,resolver);
}
LogicalPlan::Named LogicalPlan::resolve_quoted(const std::string &name,const Resolver &resolver) const {
    return resolve(AttributeNameParser::parse_attribute_name(name),resolver);
}
LogicalPlan::Attributes LogicalPlan::resolve_schema(const PlanSchema &schema,const Resolver &resolver) const {
    auto access = CurrentAccess::get();
    Attributes result;
    for (const auto &field : schema.fields) {
        auto found = resolve({field.name},resolver);
        if (!found) {
            std::string output_names;
            for (const auto &attribute : output()) {
                if (!output_names.empty()) output_names += ", ";
                output_names += attribute->name();
            }
            throw NameResolutionError("_LEGACY_ERROR_TEMP_1137","",{{"name",field.name},{"outputStr",std::move(output_names)}});
        }
        auto attribute = access.cast<const AttributeReference>(found);
        if (!attribute) throw NameResolutionError("_LEGACY_ERROR_TEMP_2030","",{{"plan",this->tree_string()}});
        result.push_back(attribute->with_metadata(field.metadata));
    }
    return result;
}
void LogicalPlan::refresh() const { for (const auto &child : children()) child->refresh(); }
bool LogicalPlan::same_output(const LogicalPlan &other) const {
    const auto l = output(), r = other.output();
    if (l.size() != r.size()) return false;
    for (size_t i=0;i<l.size();++i) if (!l[i]->semantic_equals(*r[i])) return false;
    return true;
}
Statistics LeafNode::compute_stats(const StatisticsOptions &) const { throw std::logic_error("_LEGACY_ERROR_TEMP_3114"); }
ExpressionSet UnaryNode::get_all_valid_constraints(const std::vector<Named> &project_list,const ConstraintOptions &options,const EqualityFactory &equality) const {
    auto all = child()->constraints(options);
    auto null_safe_equal = [&](const ExprPtr &left,const ExprPtr &right) {
        if (!equality) throw std::invalid_argument("alias constraints require native NULL-safe equality binding");
        auto result = equality(left,right);
        if (!result || !result->resolved() || !result->left()->fast_equals(*left) || !result->right()->fast_equals(*right))
            throw std::invalid_argument("native equality factory did not preserve resolved alias operands");
        return result;
    };
    for (const auto &named : project_list) {
        const auto *alias = dynamic_cast<const Alias *>(&*named);
        if (!alias) continue;
        const auto &expression = alias->child();
        if (dynamic_cast<const Literal *>(&*expression)) {
            all = all.added(null_safe_equal(alias->to_attribute(),expression));
        } else if (expression->deterministic()) {
            auto aliased = all.map([&](const ExprPtr &constraint) {
                return constraint->transform_down([&](const ExprPtr &e) -> std::optional<ExprPtr> {
                    if (e->semantic_equals(*expression)) return alias->to_attribute();
                    return {};
                });
            });
            all = all.concat(aliased.iterator());
            all = all.added(null_safe_equal(expression,alias->to_attribute()));
        }
    }
    return all;
}
} // namespace lemo::catalyst
