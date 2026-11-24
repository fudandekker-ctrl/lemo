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
#include "cspark/catalyst/analysis/resolver/expression_resolution_validator.hpp"
#include "cspark/catalyst/analysis/resolver/resolution_validator.hpp"
#include "cspark/catalyst/expressions/predicates.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/time_zone_aware_expression.hpp"
namespace cspark::catalyst {
void ExpressionResolutionValidator::Trace(cppgc::Visitor *v)const{PlanningHeapObject::Trace(v);fields_.Trace(v);}
PlanningBorrow<const AttributeScopeStack> ExpressionResolutionValidator::scope()const{auto access=CurrentAccess::get();return access.local(fields_.get<0>());}
void ExpressionResolutionValidator::validate_attribute_reference(const AttributeReference &attribute) const {
    if (!scope()->top().contains(attribute)) throw std::logic_error("Attribute is missing from attribute scope: "+attribute.name());
}
void ExpressionResolutionValidator::validate_input_data_types(const Expression &expression) {
    if (!expression.check_input_data_types().is_success()) throw std::logic_error("Input types must be valid: "+expression.node_name());
}
void ExpressionResolutionValidator::validate(const Expression::Ptr &expression) const {
    if (!expression) throw std::invalid_argument("null expression to validate");
    if (const auto *a=dynamic_cast<const AttributeReference *>(&*expression)) { validate_attribute_reference(*a);return; }
    if (const auto *a=dynamic_cast<const Alias *>(&*expression)) { validate(a->child());return; }
    if (const auto *binary=dynamic_cast<const BinaryExpression *>(&*expression)) {
        validate(binary->left());validate(binary->right());validate_input_data_types(*binary);
        if (const auto zone=dynamic_cast<const TimeZoneAwareExpression *>(binary);zone && !zone->time_zone_id())
            throw std::logic_error("Timezone expression must have a timezone");
        return;
    }
    if (dynamic_cast<const Literal *>(&*expression)) return;
    if (dynamic_cast<const PredicateMarker *>(&*expression)) {
        for (const auto &child:expression->children()) validate(child);
        if (expression->data_type()!=duckdb::LogicalType::BOOLEAN) throw std::logic_error("Output type of a predicate must be boolean");
        validate_input_data_types(*expression);return;
    }
    if (const auto zone=dynamic_cast<const TimeZoneAwareExpression *>(&*expression)) {
        for (const auto &child:expression->children()) validate(child);
        if (!zone->time_zone_id()) throw std::logic_error("Timezone expression must have a timezone");
        return;
    }
    // Source generic-expression branch. ArraysZip names remain a separate
    // pending domain; Cast uses DuckDB native binding checks.
    for (const auto &child:expression->children()) validate(child);
    validate_input_data_types(*expression);
}
void ExpressionResolutionValidator::validate_project_list(const std::vector<PlanningBorrow<const NamedExpression>> &list) const {
    for (const auto &expression:list) {
        if (const auto *a=dynamic_cast<const AttributeReference *>(&*expression)) validate_attribute_reference(*a);
        else if (const auto *a=dynamic_cast<const Alias *>(&*expression)) validate(a->child());
        else throw std::logic_error("Unsupported expression kind in project list");
    }
}
} // namespace cspark::catalyst
