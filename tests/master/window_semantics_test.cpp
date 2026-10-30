#include "../../tests/legacy/master/window_semantics.hpp"
#include "cspark/plan/statement.hpp"
#include <iostream>
#include <stdexcept>
using namespace cspark;
int main(){try{
    BoundPlan p;p.format_version=7;p.graph=BoundOperatorGraph{};auto &g=p.graph->operators;g.version=58;
    LocalPlanNode v;v.id=1;v.kind=LocalNodeKind::Values;v.schema={{1,"x",{},true}};v.expressions={null_expression()};
    LocalPlanNode w;w.id=2;w.kind=LocalNodeKind::WindowAggregate;w.children={1};w.schema=v.schema;
    w.schema.push_back({2,"row",{},false});w.schema.push_back({3,"dense",{},false});
    w.window_rankings={LocalNodeKind::WindowRowNumber,LocalNodeKind::WindowDenseRank};g.nodes={v,w};g.outputs={{0,2,true}};
    const auto lowered=lower_bound_window_semantics(p);const auto &n=lowered.graph->operators.nodes;
    if(n.size()!=3 || n[1].id!=2 || n[1].schema!=w.schema || n[1].kind!=LocalNodeKind::WindowDenseRank || n[2].kind!=LocalNodeKind::WindowRowNumber || n[1].children!=std::vector<uint32_t>{n[2].id} || n[2].children!=std::vector<uint32_t>{1})throw std::runtime_error("ranking lowering identity/prefix");
    if(encode_bound_plan(lower_bound_window_semantics(lowered))!=encode_bound_plan(lowered))throw std::runtime_error("ranking lowering idempotence");
    std::cout<<"PASS owned multiple ranking expressions lower in master with stable output identity\n";return 0;
}catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}}
