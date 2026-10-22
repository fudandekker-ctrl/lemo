#include "cspark/master/planning.hpp"
#include "cspark/plan/bound_plan.hpp"
#include "cspark/executor/executor.hpp"
#include <unistd.h>
#include <functional>
#include <iostream>
using namespace cspark;
namespace {
void check(bool b) { if (!b) throw std::runtime_error("bound plan assertion failed"); }
void rejects(const std::function<void()> &f) { try { f(); } catch (const std::exception &) { return; } throw std::runtime_error("bad bound plan accepted"); }
}
int main() {
    try {
        BoundPlan p; p.source_name = "orders";
        p.source_schema = {{11,"id",{},true},{29,"amount",{},true}};
        PlanExpression id{BoundExprKind::Column, {}, 11, {}, {}}, amount{BoundExprKind::Column, {}, 29, {}, {}};
        PlanExpression ten{BoundExprKind::Integer, {}, 0, "10", {}};
        PlanExpression pred{BoundExprKind::Compare,{TypeKind::Boolean},0,">",{id,ten}};
        p.nodes = {{1,BoundNodeKind::Scan,0,{},{}},{2,BoundNodeKind::Filter,1,pred,{}},
            {3,BoundNodeKind::Aggregate,2,{},{{{71,"total",{TypeKind::Decimal,38,0},true},amount}}}};
        const auto encoded = encode_bound_plan(p); check(encode_bound_plan(decode_bound_plan(encoded)) == encoded);
        TableDefinition definition({"/input.parquet"},p.source_schema);
        auto physical = lower_bound_plan(p,{{"orders",definition}},4);
        check(physical.stages.size() == 2 && physical.stages[1].tasks.size() == 1 && physical.snapshots.empty());
        auto bad = p; bad.format_version=2; rejects([&]{validate_bound_plan(bad);});
        bad=p;bad.semantic_version=2;rejects([&]{validate_bound_plan(bad);});
        bad=p;bad.nodes[2].input=3;rejects([&]{validate_bound_plan(bad);});
        bad=p;bad.nodes[2].outputs[0].expression.field_id=999;rejects([&]{validate_bound_plan(bad);});
        bad=p;bad.nodes[1].predicate->type={};rejects([&]{validate_bound_plan(bad);});
        bad=p;bad.nodes[2].outputs[0].field.type={};rejects([&]{validate_bound_plan(bad);});
        bad=p;bad.nodes[2].outputs[0].field.nullable=false;rejects([&]{validate_bound_plan(bad);});
        bad=p;bad.source_schema[1].id=11;rejects([&]{validate_bound_plan(bad);});
        bad=p;bad.nodes[1].predicate->children.pop_back();rejects([&]{validate_bound_plan(bad);});
        bad=p;bad.nodes[1].predicate->value="> 0 OR true";rejects([&]{validate_bound_plan(bad);});
        bad=p;bad.nodes.back().outputs.push_back(bad.nodes.back().outputs[0]);rejects([&]{validate_bound_plan(bad);});
        bad=p;bad.nodes.back().kind=static_cast<BoundNodeKind>(99);rejects([&]{validate_bound_plan(bad);});
        bad=p;bad.nodes.back().outputs[0].expression.type={TypeKind::Decimal,39,0};rejects([&]{validate_bound_plan(bad);});
        bad=p;bad.nodes[1].predicate->children[1].value="9223372036854775808";rejects([&]{validate_bound_plan(bad);});
        bad=p;bad.source_schema[1].nullable=false;
        rejects([&]{lower_bound_plan(bad,{{"orders",definition}});});
        auto unknown=encoded;unknown.replace(unknown.find("filter"),6,"join");rejects([&]{decode_bound_plan(unknown);});
        rejects([&]{decode_bound_plan(encoded+"ignored");});
        rejects([&]{decode_bound_plan(encoded.substr(0,encoded.size()/2));});
        auto text=encoded; text.replace(text.find("snapshot 0"),10,"snapshot -1"); rejects([&]{decode_bound_plan(text);});
        rejects([&]{lower_bound_plan(p,{});});
        auto other=definition;other.schema[1].name="renamed";rejects([&]{lower_bound_plan(p,{{"orders",other}});});
        // v2 keeps source, aggregate-result and final-output ID spaces distinct.
        BoundPlan grouped; grouped.format_version=2;grouped.source_name="orders";grouped.source_schema=p.source_schema;
        PlanExpression sum_ref{BoundExprKind::Column,{TypeKind::Decimal,38,0},101,{},{}},
            group_ref{BoundExprKind::Column,{},100,{},{}}, count_ref{BoundExprKind::Column,{},102,{}, {}};
        BoundPlanNode root{2,BoundNodeKind::AggregateSet,1,{},{}};
        root.group=PlanOutput{{100,"__group_result",{},true},id};
        root.aggregates={
            {BoundAggregateFunction::Sum,{101,"__sum",{TypeKind::Decimal,38,0},true},amount},
            {BoundAggregateFunction::CountStar,{102,"__count",{},false},{}}};
        root.having=PlanExpression{BoundExprKind::Compare,{TypeKind::Boolean},0,">",{sum_ref,{BoundExprKind::Decimal,{TypeKind::Decimal,38,0},0,"0",{}}}};
        root.outputs={{{201,"id",{},true},group_ref},{{202,"n",{},false},count_ref},{{203,"total",{TypeKind::Decimal,38,0},true},sum_ref}};
        grouped.nodes={{1,BoundNodeKind::Scan,0,{},{}},root};
        const auto v2=encode_bound_plan(grouped);check(encode_bound_plan(decode_bound_plan(v2))==v2);
        const auto g=lower_bound_plan(grouped,{{"orders",definition}},4);
        check(g.stages.size()==3 && g.result_stage==2 && g.stages[1].tasks.size()==4 && g.stages[2].tasks.size()==4);
        check(g.stages[1].local_sql.find("SUM exceeds")!=std::string::npos && g.stages[1].local_sql.find("WHERE")==std::string::npos);
        auto invalid=grouped;invalid.nodes.back().aggregates[1].field.nullable=true;rejects([&]{validate_bound_plan(invalid);});
        invalid=grouped;invalid.nodes.back().aggregates[0].argument.reset();rejects([&]{validate_bound_plan(invalid);});
        invalid=grouped;invalid.nodes.back().outputs[0].expression.field_id=11;rejects([&]{validate_bound_plan(invalid);});
        invalid=grouped;invalid.nodes.back().having->children[0].field_id=29;rejects([&]{validate_bound_plan(invalid);});
        invalid=grouped;invalid.nodes.back().group->expression.field_id=999;rejects([&]{validate_bound_plan(invalid);});
        invalid=grouped;invalid.nodes.back().aggregates[1].field.id=101;rejects([&]{validate_bound_plan(invalid);});
        invalid=grouped;invalid.nodes.back().aggregates[0].function=static_cast<BoundAggregateFunction>(99);rejects([&]{validate_bound_plan(invalid);});
        rejects([&]{decode_bound_plan(v2+"tail");});
        auto global=grouped;global.nodes.back().group.reset();global.nodes.back().outputs.erase(global.nodes.back().outputs.begin());
        const auto global_graph=lower_bound_plan(global,{{"orders",definition}},4);
        check(global_graph.stages[1].tasks.size()==1 && global_graph.stages[2].tasks.size()==1 &&
              global_graph.stages[0].operation==TaskOperation::ScanProject);
        // Exercise the generated COUNT merge boundary with synthetic state rows,
        // without claiming to have generated 2^63 real source records.
        auto counts=global;counts.nodes.back().aggregates.erase(counts.nodes.back().aggregates.begin());
        counts.nodes.back().outputs.erase(counts.nodes.back().outputs.begin()+1);counts.nodes.back().having.reset();
        auto count_graph=lower_bound_plan(counts,{{"orders",definition}},4);
        DuckDBExecutor count_db((std::filesystem::temp_directory_path()/("cspark-count-range-"+std::to_string(getpid()))).string());
        count_db.query("CREATE TEMP TABLE input AS SELECT NULL::BIGINT __group,CAST(v AS DECIMAL(38,0)) __state0 FROM (VALUES ('9223372036854775807'),('0')) t(v)");
        bool count_seen=false;int64_t count_value=0;
        count_db.query(count_graph.stages[1].local_sql,[&](duckdb_data_chunk chunk) {
            count_value=*static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk,0)));
            count_seen=duckdb_data_chunk_get_size(chunk)==1 && count_value==INT64_MAX;
            return true;
        });
        if(!count_seen) throw std::runtime_error("COUNT maximum boundary returned "+std::to_string(count_value)+": "+count_graph.stages[1].local_sql);
        count_db.query("UPDATE input SET __state0=1 WHERE __state0=0");
        bool count_overflow=false;std::string count_error;
        try {count_db.query(count_graph.stages[1].local_sql);}
        catch(const std::exception &e){count_error=e.what();count_overflow=count_error.find("9223372036854775808")!=std::string::npos && count_error.find("INT64")!=std::string::npos;}
        if(!count_overflow) throw std::runtime_error("COUNT overflow boundary did not fail: "+count_error);
        p.snapshot=SourceSnapshot{"table",7,"file:///metadata-7.json",42};definition.snapshot=p.snapshot;
        physical=lower_bound_plan(p,{{"orders",definition}});check(physical.snapshots.size()==1 && physical.snapshots[0].snapshot_id==42);
        for(int i=0;i<4;++i) {
            auto stale=definition;
            if(i==0)stale.snapshot->catalog_revision++;
            if(i==1)stale.snapshot->snapshot_id++;
            if(i==2)stale.snapshot->table_id="other";
            if(i==3)stale.snapshot->metadata_uri="file:///new.json";
            rejects([&]{lower_bound_plan(p,{{"orders",stale}});});
        }
        definition.snapshot.reset();rejects([&]{lower_bound_plan(p,{{"orders",definition}});});
        check(encode_bound_plan(decode_bound_plan(encode_bound_plan(p)))==encode_bound_plan(p));
        std::cout<<"PASS public typed contract, codec rejection, stable field IDs, fixed snapshots and single SUM consumer\n";
    } catch(const std::exception &e) {std::cerr<<e.what()<<'\n';return 1;}
}
