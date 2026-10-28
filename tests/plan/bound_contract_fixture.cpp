#include "cspark/plan/bound_plan.hpp"
#include "cspark/table/table.hpp"
#include <fstream>
#include <iostream>
#include <stdexcept>

// A finite set of owned test plans, never a SQL parser or compiler.
int main(int argc, char **argv) {
    using namespace cspark;
    try {
        if (argc != 4) throw std::invalid_argument("source|CASE INPUT OUTPUT");
        const std::string shape = argv[1];
        BoundPlan plan;
        if (shape == "source") plan = source_binding("orders", discover_parquet_table({argv[2]}));
        else {
            const auto descriptor = read_bound_plan(argv[2]);
            TableDefinition source({}, descriptor.source_schema); source.snapshot = descriptor.snapshot;
            plan = source_binding(descriptor.source_name, source);
            const auto field = [&](const std::string &name) -> const ColumnField & {
                for (const auto &f : source.schema) if (f.name == name) return f;
                throw std::invalid_argument("missing fixture field: " + name);
            };
            const auto column = [&](const std::string &name) {
                const auto &f = field(name); return PlanExpression{BoundExprKind::Column,f.type,f.id,{}, {}};
            };
            const auto compare = [&](const std::string &name, const std::string &op, int64_t value) {
                return PlanExpression{BoundExprKind::Compare,{TypeKind::Boolean},0,op,
                    {column(name), {BoundExprKind::Integer,{},0,std::to_string(value),{}}}};
            };
            std::optional<PlanExpression> predicate;
            std::vector<std::string> selected;
            std::string sum;
            if (shape == "sum_filter") { sum="amount"; predicate=compare("id",">",10); }
            else if (shape == "integer_sum") sum="id";
            else if (shape == "scan") selected={"id","amount","label","active","day"};
            else if (shape == "project_filter") {
                selected={"id"}; predicate=PlanExpression{BoundExprKind::And,{TypeKind::Boolean},0,{},
                    {compare("amount",">",10), {BoundExprKind::IsNotNull,{TypeKind::Boolean},0,{}, {column("active")}}}};
            } else if (shape == "empty") { sum="amount"; predicate=compare("id","<",0); }
            else if (shape == "null") { sum="amount"; predicate=compare("id","=",3); }
            else if (shape == "nullable_id") {
                selected={"amount"}; predicate=PlanExpression{BoundExprKind::IsNull,{TypeKind::Boolean},0,{}, {column("id")}};
            } else if (shape == "date_filter") {
                selected={"id","day"}; predicate=PlanExpression{BoundExprKind::And,{TypeKind::Boolean},0,{}, {
                    {BoundExprKind::Compare,{TypeKind::Boolean},0,">=",{column("day"),{BoundExprKind::Date,{TypeKind::Date},0,"2026-01-02",{}}}},
                    {BoundExprKind::IsNotNull,{TypeKind::Boolean},0,{}, {column("active")}}}};
            } else throw std::invalid_argument("unknown fixture case");
            auto &output=plan.nodes.back(); output.outputs.clear();
            if (!sum.empty()) {
                output.kind=BoundNodeKind::Aggregate;
                output.outputs={{{1,"total",sum_type(field(sum).type),true},column(sum)}};
            } else {
                uint32_t id=0;
                for (const auto &name : selected) {
                    auto result=field(name); result.id=++id;
                    output.outputs.push_back({result,column(name)});
                }
            }
            if (predicate) {
                output.id=3; output.input=2;
                BoundPlanNode filter; filter.id=2; filter.input=1; filter.kind=BoundNodeKind::Filter; filter.predicate=predicate;
                plan.nodes.insert(plan.nodes.begin()+1,filter);
            }
        }
        validate_bound_plan(plan);
        std::ofstream out(argv[3]); out << encode_bound_plan(plan);
        if (!out) throw std::runtime_error("cannot write contract fixture");
        return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
