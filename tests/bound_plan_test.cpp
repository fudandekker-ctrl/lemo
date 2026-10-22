#include "cspark/bound_plan.hpp"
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
