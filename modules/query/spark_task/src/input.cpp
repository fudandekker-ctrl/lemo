#include <duckdb/main/connection.hpp>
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
#include "lemo/spark_task/input.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/native_planning/state.hpp"
#include "lemo/duckdb/types.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/relation/table_function_relation.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <numeric>
#include <algorithm>
namespace lemo {
namespace d = duckdb;
d::unique_ptr<d::LogicalOperator> compile_native_boundary_input(d::Connection &connection,
    const execution::SparkPlan::Attributes &output, const NativeTaskSource &source,
    d::Binder &task_index_owner, const std::vector<uint32_t> &output_to_source_column) {
    return compile_native_boundary_input(connection,output,source,task_index_owner,
        output_to_source_column.empty()?NativeInputProjection::identity():NativeInputProjection::columns(output_to_source_column));
}
d::unique_ptr<d::LogicalOperator> compile_native_boundary_input(d::Connection &connection,
    const execution::SparkPlan::Attributes &output,const NativeTaskSource &source,
    d::Binder &task_index_owner,const NativeInputProjection &projection) {
    if (&task_index_owner.context != connection.context.get())
        throw std::invalid_argument("native input Binder belongs to another connection");
    validate_storage_schema(source.schema);
    auto definition = native_source_definition(source);
    auto mapping = projection.ordinals();
    if (projection.is_identity()) {
        if (output.size() != definition.types.size())
            throw std::invalid_argument("native input identity mapping requires the complete physical schema");
        mapping.resize(output.size());
        std::iota(mapping.begin(), mapping.end(), uint32_t(0));
    }
    if (mapping.size() != output.size()) throw std::invalid_argument("native input output mapping width differs");
    std::vector<bool> covered(definition.types.size(), false);
    bool private_layout = false;
    for (size_t i = 0; i < mapping.size(); ++i) {
        const auto position = mapping[i];
        if (position >= definition.types.size()) throw std::invalid_argument("native input source column is outside its schema");
        const auto &native_type = output[i]->data_type();
        if (!decode_duckdb_type(source.schema[position].type).EqualsIncludingCollation(native_boundary_storage_type(native_type)) ||
            (!output[i]->nullable() && source.schema[position].nullable))
            throw std::invalid_argument("native input mapped output type or nullability differs");
        if (covered[position] && (!definition.types[position].EqualsIncludingCollation(native_type) ||
                (native_value_codec_type(native_type) &&
                 native_value_type_identity(definition.types[position]) != native_value_type_identity(native_type))))
            throw std::invalid_argument("native input repeated source column has conflicting native type identity");
        definition.types[position] = native_type;
        covered[position] = true;
        private_layout |= native_value_codec_type(native_type);
    }
    // File metadata describes the full native source layout. Storage carriers
    // alone cannot recover an omitted state's function/arguments/type identity.
    // Ordinary Scan projections retain their existing partial/duplicate mapping.
    if (private_layout && std::find(covered.begin(), covered.end(), false) != covered.end())
        throw std::invalid_argument("native private input requires complete source type coverage");
    register_native_fragment_source(connection, definition);
    d::unique_ptr<d::LogicalOperator> result;
    connection.context->RunFunctionInTransaction([&] {
        // Only bind the metadata table function. Its execution still requires
        // Worker fixed-input rebinding. There is no business-query optimizer.
        d::TableFunctionRelation relation(connection.context, native_source_function(source.port),
            d::vector<d::Value>{}, d::named_parameter_map_t{}, nullptr, false);
        auto table = relation.GetTableRef();
        auto binder = d::Binder::CreateBinder(*connection.context, &task_index_owner);
        auto bound = binder->Bind(*table);
        if (!bound.plan || bound.types.size() != definition.types.size())
            throw std::invalid_argument("native input proxy binding width differs");
        // Bind the registered table function directly. Request every source
        // column in storage order before DuckDB resolves an empty GET to a
        // single column. Only the projection below maps business occurrences.
        if (bound.plan->type != d::LogicalOperatorType::LOGICAL_GET)
            throw std::invalid_argument("native input proxy requires a table function scan");
        auto &scan = bound.plan->Cast<d::LogicalGet>();
        if (!scan.GetColumnIds().empty() || !scan.projection_ids.empty())
            throw std::invalid_argument("native input proxy already has a projection");
        for (size_t i = 0; i < bound.types.size(); ++i) scan.AddColumnId(i);
        bound.plan->ResolveOperatorTypes();
        const auto bindings = bound.plan->GetColumnBindings();
        if (bindings.size() != definition.types.size() || scan.types.size() != definition.types.size())
            throw std::invalid_argument("native input proxy binding layout differs");
        for (size_t i = 0; i < definition.types.size(); ++i)
            if (!scan.types[i].EqualsIncludingCollation(definition.types[i]))
                throw std::invalid_argument("native input proxy binding type differs");
        d::vector<d::unique_ptr<d::Expression>> expressions;
        expressions.reserve(mapping.size());
        for (size_t i = 0; i < mapping.size(); ++i) {
            const auto position = mapping[i];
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
} // namespace lemo
