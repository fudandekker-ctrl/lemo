#include "cspark/plan/bound_plan.hpp"
#include "cspark/table/table.hpp"
#include "cspark/table/scan.hpp"
#include <fstream>
#include <iostream>
#include <stdexcept>

int main(int argc, char **argv) {
    using namespace cspark;
    try {
        const std::string shape = argc > 1 ? argv[1] : "";
        BoundPlan plan; const char *output = nullptr;
        if (shape == "source" && argc == 5) {
            plan = source_binding(argv[2], discover_parquet_table({argv[3]})); output = argv[4];
        } else if (shape == "external" && argc == 6) {
            const Schema schema{{2,"value",{},true},{3,"key",{TypeKind::Integer},true}};
            IcebergTableFormat format(argv[4]);
            const auto pinned = format.plan(CatalogSnapshot{argv[2],"payments",1,argv[3],schema},LocalFileIO{});
            plan = source_binding("payments",pinned.table); output = argv[5];
        } else {
            if (argc != 5) throw std::invalid_argument("CASE LEFT_BOUND RIGHT_BOUND OUTPUT");
            const auto left = read_bound_plan(argv[2]);
            const auto right = shape == "self" ? left : read_bound_plan(argv[3]);
            const auto definition = [](const BoundPlan &bound) {
                TableDefinition value({},bound.source_schema); value.snapshot=bound.snapshot; return value;
            };
            LogicalPlan query; query.relations={{1,left.source_name,"l",definition(left)},{2,right.source_name,"r",definition(right)}};
            const auto col=[&](uint32_t side,const std::string &name) {
                return bind_column(side,side==1?"l":"r",side==1?left.source_schema:right.source_schema,name);
            };
            const auto select=[&](const std::string &name,Expression expression,AggregateFunction function=AggregateFunction::None) {
                const auto type=function==AggregateFunction::Count?DataType{}:
                    function==AggregateFunction::Sum?sum_type(expression->type):expression->type;
                const bool nullable=function==AggregateFunction::Count?false:function==AggregateFunction::None?expression->nullable:true;
                query.projections.push_back({name,expression,function});
                query.output_schema.push_back({static_cast<uint32_t>(query.output_schema.size()+1),name,type,nullable});
            };
            query.join_condition=comparison_expression("=",col(1,shape=="fixed"?"stock":"k"),col(2,shape=="fixed"?"key":"k"));
            if (shape == "rows") { select("k",col(1,"k")); select("v",col(1,"v")); select("other",col(2,"v")); }
            else if (shape == "group" || shape == "bad-sum-type" || shape == "bad-count-nullability") {
                query.group_key=col(1,"k"); select("k",col(1,"k"));
                select("total",col(1,"v"),AggregateFunction::Sum); select("n",{},AggregateFunction::Count);
                select("lo",col(2,"v"),AggregateFunction::Min); select("hi",col(2,"v"),AggregateFunction::Max);
            } else if (shape == "right-group") {
                query.group_key=col(2,"v"); select("v",col(2,"v"));
                select("total",col(1,"v"),AggregateFunction::Sum); select("n",col(1,"v"),AggregateFunction::Count);
            } else if (shape == "global" || shape == "empty") {
                select("total",col(1,"v"),AggregateFunction::Sum); select("n",{},AggregateFunction::Count);
                if (shape=="empty") query.filter=comparison_expression("<",col(1,"k"),integer_expression(0));
            } else if (shape == "filter") {
                select("k",col(1,"k")); select("other",col(2,"v"));
                query.filter=boolean_expression(ExpressionKind::And,{comparison_expression(">",col(1,"v"),integer_expression(0)),
                    comparison_expression(">=",col(2,"v"),integer_expression(4))});
            } else if (shape == "self") { query.group_key=col(1,"k"); select("k",col(1,"k")); select("n",{},AggregateFunction::Count); }
            else if (shape == "fixed") {
                query.group_key=col(1,"stock"); select("stock",col(1,"stock"));
                select("total",col(2,"value"),AggregateFunction::Sum); select("n",{},AggregateFunction::Count);
            } else throw std::invalid_argument("unknown relational fixture");
            if (shape=="bad-sum-type") query.output_schema[1].type={};
            if (shape=="bad-count-nullability") query.output_schema[2].nullable=true;
            plan.format_version=3; plan.relational=std::move(query); output=argv[4];
        }
        validate_bound_plan(plan);
        std::ofstream out(output); out << encode_bound_plan(plan);
        if (!out) throw std::runtime_error("cannot write relational fixture");
        return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
