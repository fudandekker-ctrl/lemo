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
#include "cspark/spark_task/scan.hpp"
#include "cspark/native_planning/task.hpp"
#include "cspark/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/relation/table_function_relation.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <numeric>
namespace cspark {
namespace d = duckdb;
d::unique_ptr<d::LogicalOperator> compile_native_scan_input(d::Connection &connection,
    const execution::datasources::v2::BatchScanExec &scan, const NativeTaskSource &source,
    d::Binder &task_index_owner, const std::vector<uint32_t> &output_to_source_column) {
    if (&task_index_owner.context != connection.context.get())
        throw std::invalid_argument("native scan Binder belongs to another connection");
    validate_storage_schema(source.schema);
    const auto definition = native_source_definition(source);
    const auto output = scan.output();
    catalyst::validate_scan_output(*scan.scan(), output);
    auto mapping = output_to_source_column;
    if (mapping.empty()) {
        if (output.size() != definition.types.size())
            throw std::invalid_argument("native scan identity mapping requires the complete physical schema");
        mapping.resize(output.size());
        std::iota(mapping.begin(), mapping.end(), uint32_t(0));
    }
    if (mapping.size() != output.size()) throw std::invalid_argument("native scan output mapping width differs");
    for (size_t i = 0; i < mapping.size(); ++i) {
        const auto position = mapping[i];
        if (position >= definition.types.size()) throw std::invalid_argument("native scan source column is outside its schema");
        if (!output[i]->data_type().EqualsIncludingCollation(definition.types[position]) ||
            (!output[i]->nullable() && source.schema[position].nullable))
            throw std::invalid_argument("native scan mapped output type or nullability differs");
    }
    register_native_fragment_source(connection, definition);
    d::unique_ptr<d::LogicalOperator> result;
    connection.context->RunFunctionInTransaction([&] {
        // Only bind the metadata table function. Its execution still requires
        // Worker fixed-input rebinding. There is no business-query optimizer.
        d::TableFunctionRelation relation(connection.context, native_source_function(source.port),
            d::vector<d::Value>{}, d::named_parameter_map_t{}, nullptr, false);
        auto query = relation.GetQueryNode();
        auto binder = d::Binder::CreateBinder(*connection.context, &task_index_owner);
        auto bound = binder->Bind(*query);
        if (!bound.plan || bound.types.size() != definition.types.size())
            throw std::invalid_argument("native scan proxy binding width differs");
        bound.plan->ResolveOperatorTypes();
        const auto bindings = bound.plan->GetColumnBindings();
        if (bindings.size() != definition.types.size())
            throw std::invalid_argument("native scan proxy binding layout differs");
        d::vector<d::unique_ptr<d::Expression>> expressions;
        for (size_t i = 0; i < mapping.size(); ++i) {
            const auto position = mapping[i];
            if (!bound.types[position].EqualsIncludingCollation(definition.types[position]))
                throw std::invalid_argument("native scan proxy binding type differs");
            auto expression = d::make_uniq<d::BoundColumnRefExpression>(definition.types[position], bindings[position]);
            expression->SetAlias(d::Identifier(output[i]->name()));
            expressions.push_back(std::move(expression));
        }
        auto projection = d::make_uniq<d::LogicalProjection>(task_index_owner.GenerateTableIndex(), std::move(expressions));
        projection->children.push_back(std::move(bound.plan));
        projection->ResolveOperatorTypes();
        result = std::move(projection);
    });
    return result;
}
} // namespace cspark
