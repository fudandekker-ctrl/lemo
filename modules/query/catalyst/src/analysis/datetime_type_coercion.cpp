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
#include "lemo/catalyst/analysis/datetime_type_coercion.hpp"
#include "lemo/catalyst/expressions/datetime_expressions.hpp"
namespace lemo::catalyst {
namespace {
bool timestamp_type(const duckdb::LogicalType &type) {
    using Id = duckdb::LogicalTypeId;
    switch (type.id()) {
    case Id::TIMESTAMP: case Id::TIMESTAMP_TZ: case Id::TIMESTAMP_SEC:
    case Id::TIMESTAMP_MS: case Id::TIMESTAMP_NS: return true;
    default: return false;
    }
}
template<class Cast>
Expression::Ptr coerce_date_start(const Expression::Ptr &expression, bool allow_string,
    const Cast &cast) {
    if (!expression) throw std::invalid_argument("null datetime coercion expression");
    const auto add = CurrentAccess::get().cast<const DateAdd>(expression);
    const auto sub = CurrentAccess::get().cast<const DateSub>(expression);
    if (!add && !sub) return expression;
    const auto &start = add ? add->start_date() : sub->start_date();
    const auto &days = add ? add->days() : sub->days();
    const auto type = start->data_type();
    if (timestamp_type(type) || (allow_string && type.id() == duckdb::LogicalTypeId::VARCHAR))
        return expression->with_new_children({cast(start, duckdb::LogicalType::DATE), days});
    return expression;
}
}
Expression::Ptr DateTimeOperationsTypeCoercion::apply(const Expression::Ptr &expression) const {
    return coerce_date_start(expression, true, [this](auto child, auto type) { return cast(std::move(child), std::move(type)); });
}
Expression::Ptr AnsiDateTimeOperationsTypeCoercion::apply(const Expression::Ptr &expression) const {
    return coerce_date_start(expression, false, [this](auto child, auto type) { return cast(std::move(child), std::move(type)); });
}
Expression::Ptr AnsiGetDateFieldOperationsTypeCoercion::apply(const Expression::Ptr &expression) const {
    if (!expression) throw std::invalid_argument("null date field coercion expression");
    const auto field = CurrentAccess::get().cast<const GetDateField>(expression);
    if (!field || !timestamp_type(field->child()->data_type())) return expression;
    return expression->with_new_children({cast(field->child(), duckdb::LogicalType::DATE)});
}
} // namespace lemo::catalyst
