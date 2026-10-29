#include "cspark/native_planning/stage.hpp"
#include "cspark/native_planning/distribution.hpp"
#include "cspark/native_planning/task.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/database.hpp>
#include <duckdb/main/relation.hpp>
#include <duckdb/optimizer/column_binding_replacer.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <algorithm>
#include <map>
#include <set>
#include <stdexcept>

namespace cspark {
namespace {
namespace d = duckdb;
void require(bool ok, const char *message) {
    if (!ok) throw std::invalid_argument(std::string("native Stage split: ") + message);
}
bool row_local(d::LogicalOperator &op) {
    using O = d::LogicalOperatorType;
    if (op.type == O::LOGICAL_GET) return op.children.empty();
    return (op.type == O::LOGICAL_FILTER || op.type == O::LOGICAL_PROJECTION) &&
        op.children.size() == 1 && row_local(*op.children[0]);
}
} // namespace
ExecutionPlan lower_native_query(d::Connection &owner, const NativeLogicalPlan &plan,
    const std::vector<NativeSourceFiles> &sources, Schema output_schema, uint32_t buckets) {
    require(plan.root && buckets && buckets <= 4096, "missing graph/invalid buckets");
    // Verify the caller's fixed source contracts against actual graph proxies before cutting.
    const auto actual_sources = native_fragment_sources(*plan.root);
    require(actual_sources.size() == sources.size(), "source coverage mismatch");
    std::map<uint32_t, const NativeSourceFiles *> by_port;
    for (const auto &input : sources) {
        validate_schema(input.source.schema);
        require(by_port.emplace(input.source.port, &input).second, "duplicate source port");
    }
    for (const auto &source : actual_sources) {
        const auto found = by_port.find(source.port);
        require(found != by_port.end(), "missing source port");
        const auto definition = native_source_definition(found->second->source);
        require(source.identity == definition.identity && source.names == definition.names && source.types == definition.types,
            "source identity/schema mismatch");
    }
    // Use private source state so repeated compilations do not retain Exchange contracts
    // in the caller's connection. Catalog functions themselves are immutable by port.
    d::Connection connection(d::DatabaseInstance::GetDatabase(*owner.context));
    for (const auto &source : actual_sources) register_native_fragment_source(connection, source);
    NativeLogicalPlan consumer;
    consumer.names = plan.names; consumer.types = plan.types;
    d::shared_ptr<d::Binder> binder;
    connection.context->RunFunctionInTransaction([&] {
        // Seed the native Binder above all table indexes; keep the caller's graph immutable.
        auto copy = plan.root->Copy(*connection.context);
        binder = d::Binder::CreateBinder(*connection.context);
        d::LogicalPlanStatement statement(std::move(copy));
        auto bound = binder->Bind(static_cast<d::SQLStatement &>(statement));
        consumer.root = std::move(bound.plan);
        consumer.root->ResolveOperatorTypes();
    });
    auto *join = consumer.root.get();
    using O = d::LogicalOperatorType;
    while ((join->type == O::LOGICAL_FILTER || join->type == O::LOGICAL_PROJECTION) && join->children.size() == 1)
        join = join->children[0].get();
    require(join->type == O::LOGICAL_COMPARISON_JOIN && join->children.size() == 2,
        "requires one comparison Join with row-local consumers");
    require(row_local(*join->children[0]) && row_local(*join->children[1]), "requires row-local producers");
    const auto requirements = native_distribution_requirements(*join, buckets).front();
    require(requirements.children.size() == 2 && requirements.children[0].kind == NativeDistributionKind::Hash &&
        requirements.children[1].kind == NativeDistributionKind::Hash, "Join has no supported Hash key");

    NativeTaskFragment producers[2];
    std::vector<NativeTaskSource> exchanges;
    std::vector<std::filesystem::path> files[2];
    std::set<uint32_t> used;
    for (const auto &source : actual_sources) used.insert(source.port);
    d::ColumnBindingReplacer replacer;
    for (size_t side = 0; side < 2; ++side) {
        auto &child = join->children[side];
        const auto definitions = native_fragment_sources(*child);
        require(definitions.size() == 1, "producer source count");
        const auto &input = *by_port.at(definitions[0].port);
        const auto old_bindings = child->GetColumnBindings();
        auto schema = native_intermediate_schema(child->types);
        uint32_t port = 1;
        while (port <= 128 && used.count(port)) ++port;
        require(port <= 128, "no free Exchange port"); used.insert(port);
        NativeTaskSource exchange{port, "native-exchange-" + std::to_string(side + 1), schema};
        auto definition = native_source_definition(exchange);
        register_native_fragment_source(connection, definition);
        auto query = connection.TableFunction(native_source_function(port))->GetQueryNode();
        NativeLogicalPlan producer;
        producer.types = child->types;
        for (const auto &field : schema) producer.names.emplace_back(field.name);
        producer.root = std::move(child);
        connection.context->RunFunctionInTransaction([&] {
            // A subtree is becoming a query root: pin its output bindings/order explicitly.
            // Worker-local optimization must not widen a Filter/Get root's visible columns.
            d::vector<d::unique_ptr<d::Expression>> expressions;
            for (size_t i = 0; i < old_bindings.size(); ++i)
                expressions.push_back(d::make_uniq<d::BoundColumnRefExpression>(
                    d::Identifier(schema[i].name), producer.types[i], old_bindings[i]));
            auto projection = d::make_uniq<d::LogicalProjection>(binder->GenerateTableIndex(), std::move(expressions));
            projection->children.push_back(std::move(producer.root));
            projection->ResolveOperatorTypes();
            producer.root = std::move(projection);
        });
        producers[side] = native_task_fragment(serialize_native_fragment(connection, producer), {input.source}, schema);
        files[side] = input.files;
        connection.context->RunFunctionInTransaction([&] {
            auto child_binder = d::Binder::CreateBinder(*connection.context, binder.get());
            auto bound = child_binder->Bind(*query);
            child = std::move(bound.plan);
            child->ResolveOperatorTypes();
            require(child->types == producer.types, "Exchange proxy type mismatch");
            replacer.AddReplacements(old_bindings, child->GetColumnBindings());
        });
        exchanges.push_back(std::move(exchange));
    }
    connection.context->RunFunctionInTransaction([&] {
        replacer.VisitOperator(*consumer.root);
        consumer.root->ResolveOperatorTypes();
        d::Planner::VerifyPlan(*connection.context, consumer.root);
    });
    auto fragment = native_task_fragment(serialize_native_fragment(connection, consumer), std::move(exchanges), std::move(output_schema));
    return native_hash_join_stages(producers[0], files[0], producers[1], files[1], fragment, buckets);
}
} // namespace cspark
