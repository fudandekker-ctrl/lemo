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
#include "lemo/catalyst/optimizer/optimize_csv_json_exprs.hpp"
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/constraint_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <set>
namespace lemo::catalyst {
namespace {
// Match Alias's metadata inheritance without probing an unknown field.
// Nonempty or unknown metadata conservatively keeps the original parser.
bool round_trip_metadata_is_empty(const Expression::Ptr &expression) {
    auto access = CurrentAccess::get();
    if (const auto alias = access.cast<const Alias>(expression)) {
        if (alias->explicit_metadata()) return alias->explicit_metadata()->empty();
        return round_trip_metadata_is_empty(alias->child());
    }
    if (const auto attribute = access.cast<const AttributeReference>(expression)) return attribute->metadata().empty();
    if (const auto field = access.cast<const GetStructField>(expression))
        return field->child()->type_annotations() && field->metadata().empty();
    return !access.cast<const NamedExpression>(expression);
}
AnnotatedType single_field(const AnnotatedType &schema, int32_t ordinal) {
    if (schema.native_type.id() != duckdb::LogicalTypeId::STRUCT || ordinal < 0 ||
        static_cast<size_t>(ordinal) >= duckdb::StructType::GetChildCount(schema.native_type))
        throw std::invalid_argument("format schema field outside STRUCT");
    const auto index = static_cast<duckdb::idx_t>(ordinal);
    const auto native = duckdb::LogicalType::STRUCT({{duckdb::StructType::GetChildName(schema.native_type, index),
        duckdb::StructType::GetChildType(schema.native_type, index)}});
    return AnnotatedType(native, schema.annotations ? TypeAnnotations::struct_type(native,
        {schema.annotations->fields().at(index)}) : TypeAnnotationsPtr{});
}
}
PlanningBorrow<const FormatExpression> OptimizeCsvJsonExprs::bind(const PlanningBorrow<const FormatExpression> &request) const {
    const auto provider = backend();
    if (!provider) throw UnsupportedOptimizerPath("format schema rewrite requires a native binding backend");
    const auto result = provider->bind(request);
    if (!result || typeid(*result) != typeid(*request) || result->child() != request->child() ||
        !(result->schema() == request->schema()) || result->options() != request->options() ||
        result->time_zone_id() != request->time_zone_id() ||
        result->variant_allow_duplicate_keys() != request->variant_allow_duplicate_keys() ||
        result->required_schema().has_value() != request->required_schema().has_value() || !result->binding_matches_input())
        throw std::logic_error("native format binder changed the requested parser contract");
    if (request->required_schema() && !(result->required_schema()->get() == request->required_schema()->get()))
        throw std::logic_error("native format binder changed the required schema");
    return result;
}
Expression::Ptr OptimizeCsvJsonExprs::json_optimization(const Expression::Ptr &expression) const {
    auto access = CurrentAccess::get();
    if (const auto create = access.cast<const CreateNamedStruct>(expression)) {
        const auto values = create->val_exprs();
        if (values.empty() || !create->binding_matches_input()) return expression;
        PlanningBorrow<const JsonToStructs> parser;
        std::set<std::string> unique;
        for (size_t i = 0; i < values.size(); ++i) {
            const auto field = access.cast<const GetStructField>(values[i]);
            const auto current = field ? access.cast<const JsonToStructs>(field->child()) : PlanningBorrow<const JsonToStructs>{};
            if (!current || !current->binding_matches_input() || !current->deterministic() || !current->function()->can_prune_schema() ||
                current->schema().native_type.id() != duckdb::LogicalTypeId::STRUCT || field->ordinal() < 0 ||
                static_cast<size_t>(field->ordinal()) >= duckdb::StructType::GetChildCount(current->schema().native_type) ||
                !create->names()[i] || *create->names()[i] != duckdb::StructType::GetChildName(current->schema().native_type, field->ordinal()) ||
                !unique.insert(*create->names()[i]).second || (parser && !current->semantic_equals(*parser))) return expression;
            parser = current;
        }
        // Binding, including field annotations, is redone for the pruned schema.
        const auto annotations = create->type_annotations();
        const auto pruned = bind(NodeFactory<JsonToStructs>::make(access,
            AnnotatedType(create->data_type(), annotations), parser->options(), parser->child(),
            parser->time_zone_id(), parser->variant_allow_duplicate_keys()));
        Expression::Children null_fields;
        const auto names = create->name_exprs();
        for (size_t i = 0; i < values.size(); ++i) {
            null_fields.push_back(names[i]);
            null_fields.push_back(NodeFactory<Literal>::make(access, duckdb::Value(values[i]->data_type()), values[i]->type_annotations()));
        }
        const auto provider = backend();
        const auto request = NodeFactory<CreateNamedStruct>::make(access, std::move(null_fields));
        auto null_struct = provider->bind_struct(request);
        if (!null_struct || !null_struct->binding_matches_input() || null_struct->children().size() != request->children().size() ||
            !null_struct->data_type().EqualsIncludingCollation(create->data_type()))
            throw std::logic_error("native NULL struct binder changed the requested schema");
        if (!annotations) {
            // The typed NULL literals have no inherited fields and would
            // otherwise infer known-empty metadata for an unknown schema.
            auto binding = *null_struct->native_binding();
            binding.result_annotations.emplace(annotations);
            null_struct = null_struct->with_native_binding(std::move(binding));
        }
        if (!same_type_annotations(null_struct->type_annotations(), annotations))
            throw std::logic_error("native NULL struct binder changed the requested metadata");
        for (size_t i = 0; i < request->children().size(); ++i)
            if (request->children()[i] != null_struct->children()[i]) throw std::logic_error("native NULL struct binder changed a child");
        // Native JSON "null" may produce a NULL struct even for a non-NULL
        // input string. Preserve CreateNamedStruct's non-NULL all-NULL value,
        // and evaluate the native parser once instead of assuming KnownNotNull.
        const auto result = NodeFactory<Coalesce>::make(access, Expression::Children{pruned, null_struct});
        if (!result->data_type().EqualsIncludingCollation(create->data_type())) throw std::logic_error("pruned JSON struct changed output type");
        return result;
    }
    if (const auto parse = access.cast<const JsonToStructs>(expression)) {
        const auto write = access.cast<const StructsToJson>(parse->child());
        if (write && parse->options().empty() && write->options().empty() && parse->time_zone_id() == write->time_zone_id() &&
            parse->binding_matches_input() && write->binding_matches_input() &&
            parse->data_type().EqualsIncludingCollation(write->child()->data_type()) &&
            parse->nullable() == write->child()->nullable() && round_trip_metadata_is_empty(write->child()) &&
            same_type_annotations(parse->type_annotations(), write->child()->type_annotations()) &&
            parse->function()->can_eliminate_round_trip(*write->function())) return write->child();
    }
    if (const auto field = access.cast<const GetStructField>(expression)) {
        const auto parse = access.cast<const JsonToStructs>(field->child());
        if (parse && parse->binding_matches_input() && parse->function()->can_prune_schema() && parse->options().empty() &&
            parse->schema().native_type.id() == duckdb::LogicalTypeId::STRUCT &&
            duckdb::StructType::GetChildCount(parse->schema().native_type) > 1) {
            const auto pruned = bind(NodeFactory<JsonToStructs>::make(access, single_field(parse->schema(), field->ordinal()),
                parse->options(), parse->child(), parse->time_zone_id(), parse->variant_allow_duplicate_keys()));
            return NodeFactory<GetStructField>::make(access, pruned, 0, field->name());
        }
    }
    if (const auto field = access.cast<const GetArrayStructFields>(expression)) {
        const auto parse = access.cast<const JsonToStructs>(field->child());
        if (parse && parse->binding_matches_input() && parse->function()->can_prune_schema() && parse->options().empty() &&
            parse->schema().native_type.id() == duckdb::LogicalTypeId::LIST) {
            const auto &element = duckdb::ListType::GetChildType(parse->schema().native_type);
            if (element.id() != duckdb::LogicalTypeId::STRUCT || duckdb::StructType::GetChildCount(element) <= 1) return expression;
            const auto annotation = parse->schema().annotations;
            const auto selected = single_field(AnnotatedType(element, annotation && !annotation->children().empty() ? annotation->children()[0] : nullptr), field->ordinal());
            const auto native = duckdb::LogicalType::LIST(selected.native_type);
            const auto pruned = bind(NodeFactory<JsonToStructs>::make(access, AnnotatedType(native,
                annotation ? TypeAnnotations::collection(native, field->contains_null(), selected.annotations) : nullptr),
                parse->options(), parse->child(), parse->time_zone_id(), parse->variant_allow_duplicate_keys()));
            return NodeFactory<GetArrayStructFields>::make(access, pruned, field->field(), 0, 1, field->contains_null());
        }
    }
    return expression;
}
Expression::Ptr OptimizeCsvJsonExprs::csv_optimization(const Expression::Ptr &expression, const std::string &corrupt) const {
    auto access = CurrentAccess::get();
    const auto field = access.cast<const GetStructField>(expression);
    const auto parse = field ? access.cast<const CsvToStructs>(field->child()) : PlanningBorrow<const CsvToStructs>{};
    if (!parse || !parse->binding_matches_input() || !parse->function()->can_prune_schema() || !parse->options().empty() ||
        parse->required_schema() || parse->schema().native_type.id() != duckdb::LogicalTypeId::STRUCT ||
        duckdb::StructType::GetChildCount(parse->schema().native_type) <= 1) return expression;
    const auto selected = single_field(parse->schema(), field->ordinal());
    if (duckdb::StructType::GetChildName(selected.native_type, 0) == corrupt) return expression;
    const auto pruned = bind(NodeFactory<CsvToStructs>::make(access, parse->schema(), parse->options(), parse->child(),
        parse->time_zone_id(), std::optional<AnnotatedType>(selected)));
    return NodeFactory<GetStructField>::make(access, pruned, 0, field->name());
}
LogicalPlan::Ptr OptimizeCsvJsonExprs::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null OptimizeCsvJsonExprs plan");
    if (!backend()) return plan;
    const bool json_enabled = conf()->json_expression_optimization(), csv_enabled = conf()->csv_expression_optimization();
    const auto corrupt = conf()->column_name_of_corrupt_record();
    const auto json_relevant = [](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::CREATE_NAMED_STRUCT) || bits.contains_pattern(TreePattern::EXTRACT_VALUE) ||
            bits.contains_pattern(TreePattern::JSON_TO_STRUCT);
    };
    return plan->transform_with_pruning(json_relevant, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        auto result = json_enabled ? node->transform_expressions_with_pruning(json_relevant, unknown_rule_id,
            [&](const Expression::Ptr &e) -> std::optional<Expression::Ptr> { return json_optimization(e); }) : node;
        if (csv_enabled) result = result->transform_expressions_with_pruning([](const TreePatternBits &bits) {
            return bits.contains_pattern(TreePattern::EXTRACT_VALUE);
        }, unknown_rule_id, [&](const Expression::Ptr &e) -> std::optional<Expression::Ptr> { return csv_optimization(e, corrupt); });
        return result;
    });
}
} // namespace lemo::catalyst
