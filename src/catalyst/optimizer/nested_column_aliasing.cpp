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
#include "cspark/catalyst/optimizer/nested_column_aliasing.hpp"
#include "cspark/catalyst/expressions/generators.hpp"
#include "cspark/catalyst/expressions/collection_operations.hpp"
#include "cspark/catalyst/expressions/lambda_function.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <duckdb/common/string_util.hpp>
#include <unordered_set>
namespace cspark::catalyst {
namespace {
using Expr = Expression::Ptr;
using Exprs = Expression::Children;
using ExprSet = std::unordered_set<Expr, ExpressionHash, StructuralExpressionEquals>;
AttributeSet attributes(const LogicalPlan::Attributes &attrs) { return AttributeSet::from_expressions(Exprs(attrs.begin(), attrs.end())); }
AliasProjectionOptions clean_options(AliasProjectionOptions options) { options.empty_to_null_ordering_compatible = false; return options; }
std::optional<Expr> replace_field(const Expr &expression, const NestedColumnAliasing::NestedFieldToAlias &aliases) {
    if (!dynamic_cast<const ExtractValue *>(expression.get())) return {};
    const auto found = aliases.find(expression->canonicalized());
    return found == aliases.end() ? std::optional<Expr>{} : std::optional<Expr>{found->second->to_attribute()};
}
}
bool NestedColumnAliasing::can_prune_on(const LogicalPlan &plan) { return dynamic_cast<const Aggregate *>(&plan) || dynamic_cast<const Expand *>(&plan); }
bool NestedColumnAliasing::can_project_push_through(const LogicalPlan &plan) {
    return dynamic_cast<const GlobalLimit *>(&plan) || dynamic_cast<const LocalLimit *>(&plan) || dynamic_cast<const Repartition *>(&plan) ||
        dynamic_cast<const Sample *>(&plan) || dynamic_cast<const RepartitionByExpression *>(&plan) || dynamic_cast<const RebalancePartitions *>(&plan) ||
        dynamic_cast<const Join *>(&plan) || dynamic_cast<const Window *>(&plan) || dynamic_cast<const Sort *>(&plan);
}
std::optional<LogicalPlan::Ptr> NestedColumnAliasing::unapply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null NestedColumnAliasing plan");
    if (!options_.nested_schema_pruning_enabled) return {};
    if (const auto *project = dynamic_cast<const Project *>(plan.get())) {
        Exprs expressions(project->project_list().begin(), project->project_list().end());
        if (const auto *filter = dynamic_cast<const Filter *>(project->child().get())) {
            if (can_project_push_through(*filter->child())) {
                expressions.push_back(filter->condition()); const auto &child_exprs = filter->child()->expressions();
                expressions.insert(expressions.end(), child_exprs.begin(), child_exprs.end());
                return rewrite_plan_if_subset_fields_used(plan, expressions, filter->child()->produced_attributes().to_seq());
            }
        }
        if (can_project_push_through(*project->child())) {
            const auto &child_exprs = project->child()->expressions(); expressions.insert(expressions.end(), child_exprs.begin(), child_exprs.end());
            return rewrite_plan_if_subset_fields_used(plan, expressions, project->child()->produced_attributes().to_seq());
        }
    }
    if (can_prune_on(*plan)) return rewrite_plan_if_subset_fields_used(plan, plan->expressions(), plan->produced_attributes().to_seq());
    return {};
}
std::optional<LogicalPlan::Ptr> NestedColumnAliasing::rewrite_plan_if_subset_fields_used(const Ptr &plan, const Expressions &expressions, const LogicalPlan::Attributes &exclusive) const {
    const auto map = get_attribute_to_extract_values(expressions, exclusive);
    return map.empty() ? std::optional<Ptr>{} : std::optional<Ptr>{rewrite_plan_with_aliases(plan, map)};
}
LogicalPlan::Ptr NestedColumnAliasing::rewrite_plan_with_aliases(const Ptr &plan, const AttributeToExtractValues &extracts) const {
    NestedFieldToAlias fields; AttributeMap<Aliases>::Entries entries;
    for (const auto &entry : extracts) {
        Aliases aliases;
        for (const auto &field : entry.second) {
            std::string name;
            if (const auto *struct_field = dynamic_cast<const GetStructField *>(field.get())) name = struct_field->extract_field_name();
            else if (const auto *array_field = dynamic_cast<const GetArrayStructFields *>(field.get())) name = array_field->field().name;
            else throw std::logic_error("nested alias requires struct/array struct extractor");
            auto alias = std::make_shared<Alias>(field, "_extract_" + name);
            aliases.push_back(alias); fields.insert_or_assign(field->canonicalized(), std::move(alias));
        }
        entries.emplace_back(entry.first, std::move(aliases));
    }
    const AttributeMap<Aliases> attr_aliases(std::move(entries));
    if (const auto *project = dynamic_cast<const Project *>(plan.get()))
        return std::make_shared<Project>(get_new_project_list(project->project_list(), fields), replace_with_aliases(project->child(), fields, attr_aliases), clean_options(project->projection_options()));
    return replace_with_aliases(plan, fields, attr_aliases);
}
Project::ProjectList NestedColumnAliasing::get_new_project_list(const Project::ProjectList &list, const NestedFieldToAlias &aliases) {
    Project::ProjectList result;
    for (const auto &field : list) {
        auto replaced = std::dynamic_pointer_cast<const NamedExpression>(field->transform([&](const Expr &e) { return replace_field(e, aliases); }));
        if (!replaced) throw std::logic_error("nested aliases lost NamedExpression"); result.push_back(std::move(replaced));
    }
    return result;
}
LogicalPlan::Ptr NestedColumnAliasing::replace_with_aliases(const Ptr &plan, const NestedFieldToAlias &fields, const AttributeMap<Aliases> &aliases) const {
    LogicalPlan::Children children;
    for (const auto &child : plan->children()) {
        Project::ProjectList projection;
        for (const auto &attribute : child->output()) {
            if (auto found = aliases.get(*attribute)) projection.insert(projection.end(), found->begin(), found->end());
            else projection.push_back(attribute);
        }
        children.push_back(std::make_shared<Project>(std::move(projection), child, clean_options(options_.projection)));
    }
    return plan->with_new_children(std::move(children))->transform_expressions([&](const Expr &e) { return replace_field(e, fields); });
}
Expression::Children NestedColumnAliasing::collect_root_reference_and_extract_value(const Expr &e) {
    if (dynamic_cast<const AttributeReference *>(e.get())) return {e};
    const auto can_alias = [&] { return !e->exists([](const Expr &p) { return dynamic_cast<const NamedLambdaVariable *>(p.get()) != nullptr; }) && e->references().size() == 1; };
    if (const auto *field = dynamic_cast<const GetStructField *>(e.get())) {
        if ((dynamic_cast<const ExtractValue *>(field->child().get()) || dynamic_cast<const AttributeReference *>(field->child().get())) && can_alias()) return {e};
    } else if (const auto *field = dynamic_cast<const GetArrayStructFields *>(e.get())) {
        const auto *child = field->child().get();
        if ((dynamic_cast<const MapKeys *>(child) || dynamic_cast<const MapValues *>(child) || dynamic_cast<const ExtractValue *>(child) || dynamic_cast<const AttributeReference *>(child)) && can_alias()) return {e};
    }
    Exprs result; for (const auto &child : e->children()) { auto more = collect_root_reference_and_extract_value(child); result.insert(result.end(), more.begin(), more.end()); } return result;
}
int32_t NestedColumnAliasing::total_field_num(const duckdb::LogicalType &type) {
    uint32_t total = 0;
    if (duckdb::StructType::IsStruct(type)) { for (size_t i = 0; i < duckdb::StructType::GetChildCount(type); ++i) total += static_cast<uint32_t>(total_field_num(duckdb::StructType::GetChildType(type, i))); return static_cast<int32_t>(total); }
    if (type.id() == duckdb::LogicalTypeId::LIST) return total_field_num(duckdb::ListType::GetChildType(type));
    if (type.id() == duckdb::LogicalTypeId::ARRAY) return total_field_num(duckdb::ArrayType::GetChildType(type));
    if (type.id() == duckdb::LogicalTypeId::MAP) { total = static_cast<uint32_t>(total_field_num(duckdb::MapType::KeyType(type))) + static_cast<uint32_t>(total_field_num(duckdb::MapType::ValueType(type))); return static_cast<int32_t>(total); }
    return 1;
}
NestedColumnAliasing::AttributeToExtractValues NestedColumnAliasing::get_attribute_to_extract_values(const Expressions &expressions, const LogicalPlan::Attributes &exclusive, Extractor extractor) {
    if (!extractor) extractor = collect_root_reference_and_extract_value;
    Exprs nested; auto excluded = attributes(exclusive);
    for (const auto &expression : expressions) for (const auto &found : extractor(expression)) {
        if (dynamic_cast<const ExtractValue *>(found.get())) nested.push_back(found);
        else if (const auto attr = std::dynamic_pointer_cast<const AttributeReference>(found)) excluded = excluded.added(attr);
        else throw std::logic_error("nested extractor returned unsupported expression");
    }
    AttributeToExtractValues grouped, result;
    for (const auto &field : nested) {
        const auto refs = field->references(); if (refs.subset_of(excluded)) continue;
        if (refs.empty()) throw std::logic_error("nested field has no root reference");
        auto root = std::dynamic_pointer_cast<const Attribute>(refs.iterator().front()->canonicalized());
        if (!root) throw std::logic_error("canonical nested root lost Attribute"); grouped[root].push_back(field);
    }
    for (const auto &entry : grouped) {
        Exprs dedup; ExprSet seen;
        for (const auto &field : entry.second) {
            bool redundant = false;
            if (dynamic_cast<const GetStructField *>(field.get()) || dynamic_cast<const GetArrayStructFields *>(field.get()))
                redundant = field->children().front()->exists([&](const Expr &p) { return std::any_of(entry.second.begin(), entry.second.end(), [&](const Expr &other) { return p->semantic_equals(*other); }); });
            if (redundant || !seen.insert(field).second) continue;
            if (field->exists([](const Expr &p) { return dynamic_cast<const AggregateFunction *>(p.get()) != nullptr; })) continue;
            dedup.push_back(field);
        }
        uint32_t count = 0; ExprSet canonical;
        for (const auto &field : dedup) if (canonical.insert(field->canonicalized()).second) count += static_cast<uint32_t>(total_field_num(field->data_type()));
        if (!dedup.empty() && static_cast<int32_t>(count) < total_field_num(entry.first->data_type())) result.emplace(entry.first, std::move(dedup));
    }
    return result;
}
bool GeneratorNestedColumnAliasing::can_prune_generator(const Generator &generator) { return dynamic_cast<const Explode *>(&generator) || dynamic_cast<const Stack *>(&generator) || dynamic_cast<const PosExplode *>(&generator) || dynamic_cast<const Inline *>(&generator); }
Expression::Children GeneratorNestedColumnAliasing::collect_nested_get_struct_fields(const Expr &expression) {
    using Pair = std::pair<Exprs, Exprs>;
    std::function<Pair(const Expr &)> helper = [&](const Expr &e) -> Pair {
        if (dynamic_cast<const AttributeReference *>(e.get())) return {{e}, {}};
        if (const auto *field = dynamic_cast<const GetStructField *>(e.get())) {
            auto children = helper(field->child()); for (auto &p : children.first) p = field->with_new_children({p}); return children;
        }
        Pair children;
        for (const auto &child : e->children()) { auto found = helper(child); children.first.insert(children.first.end(), found.first.begin(), found.first.end()); children.second.insert(children.second.end(), found.second.begin(), found.second.end()); }
        children.first.insert(children.first.end(), children.second.begin(), children.second.end()); return {{}, std::move(children.first)};
    };
    auto result = helper(expression); result.first.insert(result.first.end(), result.second.begin(), result.second.end());
    result.first.erase(std::remove_if(result.first.begin(), result.first.end(), [](const Expr &e) { return dynamic_cast<const Attribute *>(e.get()) != nullptr; }), result.first.end()); return result.first;
}
Expression::Ptr GeneratorNestedColumnAliasing::replace_generator(const Expr &input, const Expr &expression) const {
    if (const auto attr = std::dynamic_pointer_cast<const Attribute>(expression)) if (expression->references().contains(*attr)) return input;
    if (const auto *field = dynamic_cast<const GetStructField *>(expression.get())) {
        const auto name = field->extract_field_name();
        const auto element_annotations = field->child()->type_annotations();
        const auto child = replace_generator(input, field->child());
        const auto resolver = [&](const std::string &a, const std::string &b) { return options_.case_sensitive ? a == b : duckdb::StringUtil::Lower(a) == duckdb::StringUtil::Lower(b); };
        return ExtractValue::apply(child, std::make_shared<Literal>(duckdb::Value(name)), resolver, true, element_annotations);
    }
    return expression->map_children([&](const Expr &child) { return replace_generator(input, child); });
}
std::optional<LogicalPlan::Ptr> GeneratorNestedColumnAliasing::unapply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null GeneratorNestedColumnAliasing plan");
    const NestedColumnAliasing nested(options_);
    if (const auto *project = dynamic_cast<const Project *>(plan.get())) {
        const auto *generate = dynamic_cast<const Generate *>(project->child().get());
        if (generate && (options_.nested_pruning_on_expressions || options_.nested_schema_pruning_enabled) && can_prune_generator(*generate->generator())) {
            Exprs expressions(project->project_list().begin(), project->project_list().end());
            const auto &children = generate->generator()->children(); expressions.insert(expressions.end(), children.begin(), children.end());
            auto extracts = NestedColumnAliasing::get_attribute_to_extract_values(expressions, {}); if (extracts.empty()) return {};
            const auto outputs = attributes(generate->qualified_generator_output());
            NestedColumnAliasing::AttributeToExtractValues on_generator, other;
            for (auto &entry : extracts) (entry.first->references().subset_of(outputs) ? on_generator : other).emplace(entry);
            auto pushed = nested.rewrite_plan_with_aliases(plan, other);
            const auto input_type = children.at(0)->data_type();
            if (input_type.id() == duckdb::LogicalTypeId::MAP) return pushed;
            if (input_type.id() == duckdb::LogicalTypeId::LIST || input_type.id() == duckdb::LogicalTypeId::ARRAY) {
                const auto element = input_type.id() == duckdb::LogicalTypeId::LIST ? duckdb::ListType::GetChildType(input_type) : duckdb::ArrayType::GetChildType(input_type);
                if (element.id() == duckdb::LogicalTypeId::LIST || element.id() == duckdb::LogicalTypeId::ARRAY) return pushed;
            }
            if (!dynamic_cast<const ExplodeBase *>(generate->generator().get())) return pushed;
            Exprs on_fields; for (const auto &entry : on_generator) on_fields.insert(on_fields.end(), entry.second.begin(), entry.second.end());
            on_generator = NestedColumnAliasing::get_attribute_to_extract_values(on_fields, {}, collect_nested_get_struct_fields);
            ExprSet fields; for (const auto &entry : on_generator) fields.insert(entry.second.begin(), entry.second.end());
            if (fields.size() != 1) return pushed;
            const auto field = *fields.begin(); const auto p = std::dynamic_pointer_cast<const Project>(pushed);
            if (!p || !dynamic_cast<const Generate *>(p->child().get())) throw std::logic_error("Unreasonable plan after nested generator optimization");
            auto rewritten = std::dynamic_pointer_cast<const Generate>(p->child()->transform_expressions([&](const Expr &e) -> std::optional<Expr> {
                if (const auto *generator = dynamic_cast<const ExplodeBase *>(e.get())) return e->with_new_children({replace_generator(generator->child(), field)}); return {};
            }));
            const auto annotations = rewritten->generator()->element_schema_annotations(); const auto &schema = annotations->fields(); const auto &old = rewritten->generator_output();
            LogicalPlan::Attributes output;
            for (size_t i = 0; i < std::min(schema.size(), old.size()); ++i) {
                const auto &f = schema[i]; auto fresh = std::make_shared<AttributeReference>(f.name, f.data_type, f.nullable, f.metadata, ExprId::new_expr_id(), std::vector<std::string>{}, f.type_annotations);
                output.push_back(std::dynamic_pointer_cast<const Attribute>(fresh->with_expr_id(old[i]->expr_id())->with_name(old[i]->name())));
            }
            if (output.size() != old.size()) throw std::logic_error("Updated generator output must have the same length with original generator output.");
            auto updated = std::make_shared<Generate>(rewritten->generator(), rewritten->unrequired_child_index(), rewritten->outer(), rewritten->qualifier(), std::move(output), rewritten->child());
            const auto updated_output = updated->output();
            return p->with_new_children({updated})->transform_expressions([&](const Expr &e) -> std::optional<Expr> {
                if (!dynamic_cast<const GetStructField *>(e.get()) || !fields.count(e)) return {};
                for (const auto &a : updated_output) for (const auto &entry : on_generator) if (a->expr_id() == entry.first->expr_id()) return a; return {};
            });
        }
    }
    if (const auto *generate = dynamic_cast<const Generate *>(plan.get()))
        if (options_.nested_schema_pruning_enabled && can_prune_generator(*generate->generator())) return nested.rewrite_plan_if_subset_fields_used(plan, generate->generator()->children(), generate->required_child_output());
    return {};
}
} // namespace cspark::catalyst
