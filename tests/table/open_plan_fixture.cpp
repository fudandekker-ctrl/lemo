#include "cspark/plan/bound_plan.hpp"
#include <fstream>
#include <iostream>
#include <stdexcept>

// Test data, not a SQL compiler: the four shapes are explicitly selected by the suite.
int main(int argc, char **argv) {
    using namespace cspark;
    try {
        if (argc != 4) throw std::invalid_argument("SHAPE input|hudi|hudi-nullable|scalars OUTPUT");
        const std::string shape = argv[1], mode = argv[2];
        if (shape != "rows" && shape != "filter" && shape != "join" && shape != "aggregate")
            throw std::invalid_argument("unknown fixture shape");
        Schema schema;
        if (mode == "input" || mode == "hudi" || mode == "hudi-nullable")
            schema = {{1, "user_id", {}, mode != "hudi"}, {2, "amount", {}, true}};
        else if (mode == "scalars")
            schema = {{1, "user_id", {TypeKind::Varchar}, false}, {2, "flag", {TypeKind::Boolean}, true},
                      {3, "small", {TypeKind::Integer}, false}, {4, "day", {TypeKind::Date}, true}};
        else throw std::invalid_argument("unknown fixture schema");
        if (mode == "scalars" && shape != "rows") throw std::invalid_argument("scalar fixture only supports rows");
        const auto column = [](uint32_t side, const ColumnField &field) {
            return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Column, field.type, field.nullable, side, field.id, {}, field.name, 0, {}});
        };
        BoundPlan plan; plan.format_version = 4; plan.graph = BoundOperatorGraph{};
        auto &bound = *plan.graph; auto &graph = bound.operators;
        bound.sources = {{1, "t", "l", TableDefinition({}, schema)}};
        graph.inputs = {{1, schema}};
        LocalPlanNode input; input.id = 1; input.input_port = 1; input.schema = schema;
        graph.nodes = {input};
        LocalPlanNode output; output.id = 2; output.kind = LocalNodeKind::Project; output.children = {1};
        output.schema = schema;
        for (const auto &field : schema) output.expressions.push_back(column(0, field));
        if (shape == "filter") {
            LocalPlanNode filter; filter.id = 2; filter.kind = LocalNodeKind::Filter; filter.children = {1}; filter.schema = schema;
            filter.predicate = null_test_expression(column(0, schema[1]), true);
            graph.nodes.push_back(filter); output.id = 3; output.children = {2};
        } else if (shape == "join") {
            bound.sources.push_back({2, "t", "r", TableDefinition({}, schema)});
            graph.inputs.push_back({2, schema});
            auto right = input; right.id = 2; right.input_port = 2; graph.nodes.push_back(right);
            output.id = 3; output.kind = LocalNodeKind::InnerJoin; output.children = {1, 2};
            output.predicate = comparison_expression("=", column(0, schema[0]), column(1, schema[0]));
        } else if (shape == "aggregate") {
            output.kind = LocalNodeKind::Aggregate;
            output.expressions = {column(0, schema[0])};
            output.schema = {schema[0], {2, "total", {TypeKind::Decimal, 38, 0}, true}};
            output.aggregates = {{LocalAggregateKind::Sum, column(0, schema[1])}};
        }
        graph.nodes.push_back(output); graph.outputs = {{0, output.id, true}};
        validate_bound_plan(plan);
        std::ofstream file(argv[3]); file << encode_bound_plan(plan);
        if (!file) throw std::runtime_error("cannot write fixture plan");
        return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
