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
#include "lemo/catalyst/util/pretty_expression.hpp"
#include "lemo/catalyst/expressions/named_expression.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/expressions/runtime_replaceable.hpp"
#include "lemo/catalyst/expressions/python_udf.hpp"
#include "lemo/catalyst/expressions/python_udaf.hpp"
#include "lemo/catalyst/expressions/python_udtf.hpp"

namespace lemo::catalyst {
std::string non_sql_expression_sql(const Expression::Ptr &expression) {
    auto pretty = expression->transform([](const Expression::Ptr &node) -> std::optional<Expression::Ptr> {
        auto access = CurrentAccess::get();
        if (auto attribute = access.cast<const Attribute>(node)) return NodeFactory<PrettyAttribute>::make(access, *attribute);
        if (auto alias = access.cast<const Alias>(node)) return NodeFactory<PrettyAttribute>::make(access, alias->sql(), alias->data_type());
        if (auto function = dynamic_cast<const PythonFuncExpression *>(&*node))
            return NodeFactory<PrettyPythonUDF>::make(access, function->name(), AnnotatedType{node->data_type(), node->type_annotations()},
                Expression::Children(node->children().begin(), node->children().end()));
        return {};
    });
    return pretty->simple_string();
}
Expression::Ptr use_pretty_expression(const Expression::Ptr &expression) {
    if (!expression) throw std::invalid_argument("null pretty expression");
    return expression->transform_down([](const Expression::Ptr &e) -> std::optional<Expression::Ptr> {
        auto access = execution::CurrentAccess::get();
        if (const auto attribute = access.cast<const Attribute>(e))
            return NodeFactory<PrettyAttribute>::make(access, *attribute);
        if (const auto literal = access.cast<const Literal>(e)) {
            const auto type = literal->data_type();
            if (literal->value().IsNull()) return NodeFactory<PrettyAttribute>::make(access, "NULL", type);
            if (type.id() == duckdb::LogicalTypeId::VARCHAR || type.IsNumeric())
                return NodeFactory<PrettyAttribute>::make(access, literal->value().ToString(), type);
        }
        if (const auto field = access.cast<const GetStructField>(e))
            return NodeFactory<PrettyAttribute>::make(access, to_pretty_sql(field->child()) + "." + field->extract_field_name(), field->data_type());
        if (const auto field = access.cast<const GetArrayStructFields>(e))
            return NodeFactory<PrettyAttribute>::make(access, use_pretty_expression(field->child())->simple_string() + "." + field->field().name, field->data_type());
        if (const auto runtime = access.cast<const InheritAnalysisRules>(e)) {
            std::vector<std::string> parameters_sql;
            for (const auto &parameter : runtime->parameters()) parameters_sql.push_back(to_pretty_sql(parameter));
            return NodeFactory<PrettyAttribute>::make(access, runtime->make_sql_string(parameters_sql), runtime->data_type());
        }
        if (const auto cast = access.cast<const Cast>(e); cast && !cast->get_tag_value(Cast::user_specified_cast))
            return NodeFactory<PrettyAttribute>::make(access, to_pretty_sql(cast->child()), cast->data_type());
        if (const auto udf = access.cast<const PythonUDF>(e))
            return NodeFactory<PrettyAttribute>::make(access, udf->sql(), udf->data_type());
        if (const auto udaf = access.cast<const PythonUDAF>(e))
            return NodeFactory<PrettyAttribute>::make(access, udaf->sql(), udaf->data_type());
        if (const auto udtf = access.cast<const PythonUDTF>(e))
            return NodeFactory<PrettyAttribute>::make(access, udtf->sql(), udtf->data_type());
        return {};
    });
}
std::string to_pretty_sql(const Expression::Ptr &expression) { return use_pretty_expression(expression)->sql(); }
} // namespace lemo::catalyst
