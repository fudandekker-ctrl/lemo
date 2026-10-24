#include "cspark/protocol/local_plan.hpp"
#include <functional>
#include <iostream>

namespace {
void require(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
cspark::Expression column(uint32_t input, const cspark::ColumnField &field) {
    return std::make_shared<const cspark::BoundExpression>(cspark::BoundExpression{
        cspark::ExpressionKind::Column, field.type, field.nullable, input, field.id, {}, field.name, 0, {}});
}
}
int main() {
    using namespace cspark;
    try {
        const Schema schema{{17, "k", {}, true}};
        LocalPlan plan;
        plan.inputs = {{3, schema}, {7, schema}};
        LocalPlanNode left; left.id = 10; left.input_port = 3; left.schema = schema;
        LocalPlanNode right = left; right.id = 20; right.input_port = 7;
        LocalPlanNode join; join.id = 30; join.kind = LocalNodeKind::InnerJoin;
        join.children = {10, 20}; join.schema = {{91, "joined", {}, true}};
        join.expressions = {column(0, schema[0])};
        join.predicate = comparison_expression("=", column(0, schema[0]), column(1, schema[0]));
        LocalPlanNode aggregate; aggregate.id = 40; aggregate.kind = LocalNodeKind::Aggregate;
        aggregate.children = {30}; aggregate.schema = {{92, "total", {TypeKind::Decimal, 38, 0}, true}};
        aggregate.aggregates = {{LocalAggregateKind::Sum, column(0, join.schema[0])}};
        plan.nodes = {aggregate, right, join, left}; // Definition order is not execution order.
        plan.outputs = {{5, 30, true}, {9, 40, true}};
        require(validate_local_plan(plan) == std::vector<uint32_t>({10,20,30,40}), "topological order");
        auto encoded = encode_local_plan(plan);
        require(encode_local_plan(decode_local_plan(encoded)) == encoded, "multi-input/output codec roundtrip");
        auto rejects = [&](const std::function<void(LocalPlan &)> &change) {
            auto invalid = plan; change(invalid); bool rejected = false;
            try { validate_local_plan(invalid); } catch (const std::invalid_argument &) { rejected = true; }
            require(rejected, "malformed local plan accepted");
        };
        rejects([](auto &p) { p.nodes[2].children[0] = 40; });
        rejects([](auto &p) { p.nodes[2].children.pop_back(); });
        rejects([](auto &p) { p.nodes[2].expressions[0] = column(2, p.inputs[0].schema[0]); });
        rejects([](auto &p) { auto field = p.inputs[0].schema[0]; field.id = 999; p.nodes[2].expressions[0] = column(0, field); });
        rejects([](auto &p) { p.outputs[1].id = p.outputs[0].id; });
        rejects([](auto &p) { p.inputs.push_back({99, p.inputs[0].schema}); });
        rejects([](auto &p) { p.nodes[0].schema[0].type = {}; });
        rejects([](auto &p) { p.nodes[2].schema[0].nullable = false; });
        auto fused=plan;
        LocalPlanNode filter;filter.id=50;filter.kind=LocalNodeKind::Filter;
        filter.children={40};filter.schema=aggregate.schema;
        filter.predicate=null_test_expression(column(0,filter.schema[0]),true);
        fused.nodes.push_back(filter);fused.outputs.push_back({12,50,true});
        require(!validate_local_plan(fused).empty(),"Stage-local checked computation rejected");
        require(encode_local_plan(decode_local_plan(encode_local_plan(fused)))==encode_local_plan(fused),"checked fused wire roundtrip");
        rejects([](auto &p) { p.outputs[0].required = p.outputs[1].required = false; });
        bool rejected = false;
        try { decode_local_plan(encoded + "trailing"); } catch (const std::exception &) { rejected = true; }
        require(rejected, "trailing wire data accepted");
        auto version = encoded; version.replace(version.find(" 1"), 2, " 2"); rejected = false;
        try { decode_local_plan(version); } catch (const std::exception &) { rejected = true; }
        require(rejected, "future wire version accepted");
        std::cout << "PASS typed multi-input/output graph, schema, fields, cycles, arity, versioned wire\n";
    } catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
