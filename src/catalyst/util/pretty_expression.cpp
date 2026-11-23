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
#include "cspark/catalyst/util/pretty_expression.hpp"
#include "cspark/catalyst/expressions/named_expression.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/complex_type_extractors.hpp"
#include "cspark/catalyst/expressions/cast.hpp"
#include "cspark/catalyst/expressions/runtime_replaceable.hpp"

namespace cspark::catalyst {
Expression::Ptr use_pretty_expression(const Expression::Ptr &expression) {
    if (!expression) throw std::invalid_argument("null pretty expression");
    return expression->transform_down([](const Expression::Ptr &e) -> std::optional<Expression::Ptr> {
        if (const auto *attribute = dynamic_cast<const Attribute *>(e.get()))
            return std::make_shared<PrettyAttribute>(*attribute);
        if (const auto *literal = dynamic_cast<const Literal *>(e.get())) {
            const auto type = literal->data_type();
            if (literal->value().IsNull()) return std::make_shared<PrettyAttribute>("NULL", type);
            if (type.id() == duckdb::LogicalTypeId::VARCHAR || type.IsNumeric())
                return std::make_shared<PrettyAttribute>(literal->value().ToString(), type);
        }
        if (const auto *field = dynamic_cast<const GetStructField *>(e.get()))
            return std::make_shared<PrettyAttribute>(to_pretty_sql(field->child()) + "." + field->extract_field_name(), field->data_type());
        if (const auto *field = dynamic_cast<const GetArrayStructFields *>(e.get()))
            return std::make_shared<PrettyAttribute>(use_pretty_expression(field->child())->simple_string() + "." + field->field().name, field->data_type());
        if (const auto *runtime = dynamic_cast<const InheritAnalysisRules *>(e.get())) {
            std::vector<std::string> parameters_sql;
            for (const auto &parameter : runtime->parameters()) parameters_sql.push_back(to_pretty_sql(parameter));
            return std::make_shared<PrettyAttribute>(runtime->make_sql_string(parameters_sql), runtime->data_type());
        }
        if (const auto *cast = dynamic_cast<const Cast *>(e.get()); cast && !cast->get_tag_value(Cast::user_specified_cast))
            return std::make_shared<PrettyAttribute>(to_pretty_sql(cast->child()), cast->data_type());
        // The Python expression family is not ported yet.
        return {};
    });
}
std::string to_pretty_sql(const Expression::Ptr &expression) { return use_pretty_expression(expression)->sql(); }
} // namespace cspark::catalyst
