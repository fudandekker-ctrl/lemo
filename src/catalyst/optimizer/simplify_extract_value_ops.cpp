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
#include "cspark/catalyst/optimizer/simplify_extract_value_ops.hpp"
#include "cspark/catalyst/expressions/complex_type_extractors.hpp"
#include "cspark/catalyst/expressions/update_fields.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"

namespace cspark::catalyst {
bool SimplifyExtractValueOps::discardable(const Expression::Ptr &expression) {
    return expression->deterministic() && !expression->throwable();
}
bool SimplifyExtractValueOps::others_discardable(const Expression::Children &children, std::optional<size_t> keep) {
    for (size_t i = 0; i < children.size(); ++i) if ((!keep || i != *keep) && !discardable(children[i])) return false;
    return true;
}
std::optional<Expression::Ptr> SimplifyExtractValueOps::simplify(const Expression::Ptr &expression) const {
    if (const auto *field = dynamic_cast<const GetStructField *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        if (const auto *constructor = dynamic_cast<const CreateNamedStruct *>([&] { const auto planning_checked_borrow = field->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            const auto values = constructor->val_exprs();
            if (field->ordinal() < 0 || static_cast<size_t>(field->ordinal()) >= values.size()) throw std::out_of_range("struct extraction ordinal");
            if (!others_discardable(values, static_cast<size_t>(field->ordinal()))) return {};
            return values.at(static_cast<size_t>(field->ordinal()));
        }
        if (const auto *updated = dynamic_cast<const UpdateFields *>([&] { const auto planning_checked_borrow = field->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            if (dynamic_cast<const UpdateFields *>([&] { const auto planning_checked_borrow = updated->struct_expr(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return {};
            const auto values = updated->new_exprs();
            if (field->ordinal() < 0 || static_cast<size_t>(field->ordinal()) >= values.size()) throw std::out_of_range("updated struct extraction ordinal");
            if (!discardable(updated->struct_expr()) || !others_discardable(values, static_cast<size_t>(field->ordinal()))) return {};
            const auto value = values.at(static_cast<size_t>(field->ordinal()));
            if (const auto *original = dynamic_cast<const GetStructField *>([&] { const auto planning_checked_borrow = value; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
                if (original->child()->semantic_equals(*updated->struct_expr())) return value;
            if (updated->struct_expr()->nullable()) return [&] { auto access = CurrentAccess::get(); return NodeFactory<If>::make(access, [&] { auto access = CurrentAccess::get(); return NodeFactory<IsNull>::make(access, updated->struct_expr()); }(),
                [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value(value->data_type()), value->type_annotations()); }(), value); }();
            return value;
        }
    }
    if (const auto *fields = dynamic_cast<const GetArrayStructFields *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        if (const auto *array = dynamic_cast<const CreateArray *>([&] { const auto planning_checked_borrow = fields->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            const auto check = array->check_input_data_types();
            if (check.is_failure()) throw std::invalid_argument(check.message);
            if (!array->children().empty()) {
                const auto element_type = array->children().front()->data_type();
                if (!duckdb::StructType::IsStruct(element_type)) throw std::invalid_argument("array field extraction requires STRUCT/TUPLE elements");
                const auto count = duckdb::StructType::GetChildCount(element_type);
                if (fields->num_fields() < 0 || static_cast<size_t>(fields->num_fields()) != count)
                    throw std::invalid_argument("array field extraction numFields differs from element schema");
                if (fields->ordinal() < 0 || static_cast<size_t>(fields->ordinal()) >= count)
                    throw std::out_of_range("array field extraction ordinal outside element schema");
                if (!fields->field().data_type.EqualsIncludingCollation(duckdb::StructType::GetChildType(element_type, fields->ordinal())))
                    throw std::invalid_argument("array field extraction type differs from element schema");
            }
            Expression::Children values;
            for (const auto &element : array->children()) values.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<GetStructField>::make(access, element, fields->ordinal(), fields->field().name); }());
            // An untyped empty constructor cannot establish an extracted element type.
            if (values.empty()) return {};
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<CreateArray>::make(access, std::move(values), array->use_string_type_when_empty()); }();
        }
    }
    if (const auto *item = dynamic_cast<const GetArrayItem *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        if (const auto *array = dynamic_cast<const CreateArray *>([&] { const auto planning_checked_borrow = item->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            const auto ordinal = IntegerLiteral::unapply(*item->ordinal());
            if (!ordinal) return {};
            const auto values = array->children().to_vector();
            if (*ordinal >= 0 && static_cast<size_t>(*ordinal) < values.size()) {
                if (!others_discardable(values, static_cast<size_t>(*ordinal))) return {};
                return values.at(static_cast<size_t>(*ordinal));
            }
            // DuckDB's strict adapter must still execute the bounds error.
            if (item->fail_on_error() || !others_discardable(values)) return {};
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value(item->data_type()), item->type_annotations()); }();
        }
    }
    if (const auto *lookup = dynamic_cast<const GetMapValue *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        if (const auto *map = dynamic_cast<const CreateMap *>([&] { const auto planning_checked_borrow = lookup->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            const auto values = map->children();
            const Expression::Children map_values(values.begin(), values.end());
            if (!discardable(lookup->key()) || !others_discardable(map_values)) return {};
            if (!map_keys_value()) throw std::logic_error("SimplifyExtractValueOps requires native map key proof");
            if (!map_keys_value()(*map, lookup->key())) return {};
            if (map->children().empty()) return [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value(lookup->data_type()), lookup->type_annotations()); }();
            const auto equality = equality_value();
            // CaseKeyWhen consumes this callback synchronously; preserve its empty-factory check.
            CaseKeyWhen::EqualityFactory local_equality;
            if (equality) {
                local_equality = [&equality](const Expression::Ptr &left, const Expression::Ptr &right) {
                    return equality(left, right);
                };
            }
            return CaseKeyWhen::apply(lookup->key(), map_values, local_equality);
        }
    }
    return {};
}
LogicalPlan::Ptr SimplifyExtractValueOps::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null extraction simplification plan");
    const auto contains = [](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::EXTRACT_VALUE); };
    return plan->transform_with_pruning(contains, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        return node->transform_expressions_up_with_pruning(contains, rule_id(),
            [&](const Expression::Ptr &expression) { return simplify(expression); });
    });
}
} // namespace cspark::catalyst
