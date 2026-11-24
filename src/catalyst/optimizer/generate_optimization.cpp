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
#include "cspark/catalyst/optimizer/generate_optimization.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/generators.hpp"
#include "cspark/catalyst/expressions/complex_type_extractors.hpp"
#include <duckdb/common/types/row/tuple_data_layout.hpp>
#include <limits>

namespace cspark::catalyst {
namespace {
uint64_t native_default_size(const duckdb::LogicalType &type) {
    // Same read-only native layout estimate as EstimationUtils: a cost fact,
    // not a C++ value evaluator or a second type implementation.
    duckdb::TupleDataLayout layout;
    layout.Initialize({type}, duckdb::TupleDataValidityType::CAN_HAVE_NULL_VALUES);
    return layout.GetDataWidth();
}
}
LogicalPlan::Ptr GenerateOptimization::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("GenerateOptimization: null plan");
    return plan->transform_down_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_all_patterns({TreePattern::PROJECT, TreePattern::GENERATE});
    }, rule_id(), [](const Ptr &node) -> std::optional<Ptr> {
        const auto *project = dynamic_cast<const Project *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        if (!project || !project->references().empty()) return {};
        const auto *generate = dynamic_cast<const Generate *>([&] { const auto planning_checked_borrow = project->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        if (!generate || !dynamic_cast<const ExplodeBase *>([&] { const auto planning_checked_borrow = generate->generator(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return {};
        const auto input = generate->generator()->children()[0];
        const auto type = input->data_type();
        if (type.id() != duckdb::LogicalTypeId::LIST && type.id() != duckdb::LogicalTypeId::ARRAY) return {};
        const auto element = type.id() == duckdb::LogicalTypeId::LIST
            ? duckdb::ListType::GetChildType(type) : duckdb::ArrayType::GetChildType(type);
        if (!duckdb::StructType::IsStruct(element) || duckdb::StructType::GetChildCount(element) <= 1) return {};
        const auto annotations = input->type_annotations() ? input->type_annotations() : TypeAnnotations::native_empty(type);
        const auto &fields = annotations->children().at(0)->fields();
        if (fields.size() > static_cast<size_t>(std::numeric_limits<int32_t>::max()))
            throw std::overflow_error("GenerateOptimization field count exceeds source ordinal domain");
        size_t ordinal = 0;
        auto smallest = native_default_size(fields.at(0).data_type);
        for (size_t i = 1; i < fields.size(); ++i) {
            const auto size = native_default_size(fields[i].data_type);
            if (size < smallest) { ordinal = i; smallest = size; }
        }
        auto extractor = [&] { auto access = CurrentAccess::get(); return NodeFactory<GetArrayStructFields>::make(access, input, fields[ordinal],
            static_cast<int32_t>(ordinal), static_cast<int32_t>(fields.size()),
            annotations->contains_null().value_or(true) || fields[ordinal].nullable); }();
        auto rewritten = CurrentAccess::get().cast<const Generate>(generate->transform_expressions(
            [&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
                if (dynamic_cast<const ExplodeBase *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return expression->with_new_children({extractor});
                return {};
            }));
        const auto schema = rewritten->generator()->element_schema_annotations();
        const auto &output = rewritten->generator_output();
        // Spark asserts the zipped output retained its original arity. Always
        // enforce this in C++, including builds with assertions disabled.
        if (schema->fields().size() < output.size())
            throw std::logic_error("GenerateOptimization updated generator output arity differs");
        LogicalPlan::Attributes updated;
        for (size_t i = 0; i < output.size(); ++i) {
            const auto &field = schema->fields()[i];
            updated.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<AttributeReference>::make(access, output[i]->name(), field.data_type,
                field.nullable, field.metadata, output[i]->expr_id(), std::vector<std::string>{}, field.type_annotations); }());
        }
        size_t expression_index = 0;
        const auto updated_generate = rewritten->map_expressions([&](const Expression::Ptr &expression) -> Expression::Ptr {
            const auto index = expression_index++;
            return index == 0 ? expression : updated.at(index - 1);
        });
        return node->with_new_children({updated_generate});
    });
}
} // namespace cspark::catalyst
