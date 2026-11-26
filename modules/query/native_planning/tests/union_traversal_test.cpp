#include "lemo/cli/query_planning.hpp"
#include "union_traversal_counter.hpp"
#include "../../../../tests/native_query_fixture.hpp"
#include "lemo/native_planning/physical.hpp"
#include "lemo/plan/plan.hpp"
#include "lemo/executor/executor.hpp"
#include <filesystem>
#include <iostream>
#include <deque>
#include <set>
#include <unistd.h>

namespace {
using namespace lemo;
namespace p=physical;
namespace walk=test::union_walk;
void check(bool value,const char *message) {if(!value)throw std::runtime_error(message);}
NativeQuery seeded_series(const TableDefinition &source) {
    auto query=test::scan_query_fixture("seed",source);query.native_query_version=22;
    auto &block=query.native_blocks.front();
    block.project_set=NativeQueryProjectSet{NativeQueryGenerator{{TypeKind::BigInt},integer_expression(1),
        integer_expression(3),integer_expression(1),false},NativeQueryProjectSetPhase::AfterWindow};
    BoundExpression generated{ExpressionKind::Scalar,{TypeKind::BigInt},true};
    generated.name="__cspark_native_series_value";generated.integer=1;
    test::query_outputs(query,{{"k",test::query_column(query,1,"k")},
        {"v",std::make_shared<const BoundExpression>(generated)}});
    return query;
}
// A shortest-path search independently expresses reachability within the
// existing 128-edge budget; it does not share the production DFS/memo logic.
bool reference_shared(const p::PreparedPhysicalPlan &prepared,const p::PhysicalRDDGraph &graph,
        const p::PhysicalNode &node) {
    if(node.kind()!=p::PhysicalNodeKind::UnionAll || node.inputs().size()<2)return false;
    const std::vector<uint32_t> *domain=nullptr;
    for(const auto &input:node.inputs()) {
        const auto &parts=graph.rdds.at(graph.outputs.at(input.producer)).partitions;
        if(!domain || parts.size()>domain->size())domain=&parts;
    }
    std::deque<std::pair<p::OutputRef,size_t>> queue;
    std::set<p::OutputRef> seen;
    for(const auto &input:node.inputs()) {
        if(prepared.plan().node(input.producer.node).kind()==p::PhysicalNodeKind::Exchange)return false;
        const auto &parts=graph.rdds.at(graph.outputs.at(input.producer)).partitions;
        for(auto id:parts)if(std::find(domain->begin(),domain->end(),id)==domain->end())return false;
        queue.emplace_back(input.producer,0);
    }
    while(!queue.empty()) {
        const auto [ref,depth]=queue.front();queue.pop_front();
        if(depth>128 || !seen.insert(ref).second)continue;
        const auto &current=prepared.plan().node(ref.node);
        if(current.kind()==p::PhysicalNodeKind::SharedBoundary)return true;
        if(current.kind()==p::PhysicalNodeKind::Exchange)continue;
        const auto &rdd=graph.rdds.at(graph.outputs.at(ref));
        if(rdd.concatenated_inputs)continue;
        for(const auto &input:current.inputs())
            if(graph.rdds.at(graph.outputs.at(input.producer)).partitions==rdd.partitions)
                queue.emplace_back(input.producer,depth+1);
    }
    return false;
}
void concatenated_capacity(unsigned depth, bool accepted) {
    p::DraftPhysicalPlan draft({p::PlanId(1), 0}, p::SessionId(1));
    const p::Columns columns{{p::ValueId(1), "k", duckdb::LogicalType::BIGINT, true, p::ValueRole::Business, {}}};
    draft.add_node(std::make_unique<p::EmptyNode>(
        p::NodeDescription{p::NodeId(1), {}, {{0, p::DatasetId(1), columns}}, {}, {}}, p::EmptySpec{}));
    for (uint64_t id = 2; id <= depth + 1; ++id) {
        p::InputPort left{0, {p::NodeId(id - 1), 0}, p::InputKind::Data, p::ConsumptionDomain::PerPartition, columns, {{0, 0, p::ValueId(1)}}};
        auto right = left;
        right.port = 1;
        draft.add_node(std::make_unique<p::UnionAllNode>(
            p::NodeDescription{p::NodeId(id), {left, right}, {{0, p::DatasetId(id), columns}}, {}, {}},
            p::UnionAllSpec{}));
    }
    p::ResultContract result;
    const p::OutputRef root{p::NodeId(depth + 1), 0};
    result.root = root;
    result.columns = columns;
    result.bindings = {{0, 0, p::ValueId(1)}};
    draft.set_result(std::move(result));
    auto prepared = p::prepare_physical_plan(std::move(draft));
    try {
        const auto partitioned = p::lower_physical_partitions(prepared);
        check(accepted, "Union accepted partitions beyond the execution limit");
        const auto count = uint32_t{1} << depth;
        check(partitioned.output(root).partitions.size() == count, "Union lost branch occurrences");
        check(partitioned.reads(root, 0, count / 2).empty(), "Union partition mapped to two branches");
        const auto reads = partitioned.reads(root, 1, count / 2);
        check(reads.size() == 1 && reads.front().partition == 0, "Union lost the second branch boundary");
    } catch (const PlanCapacityExceeded &error) {
        check(!accepted && std::string(error.what()).find("Union partition count 262144") == 0,
            "unexpected Union capacity failure");
    }
}
void structural_boundaries(unsigned length,bool short_branch,bool exchange,bool reverse) {
    p::DraftPhysicalPlan draft({p::PlanId(1),0},p::SessionId(1));
    const p::Columns columns{{p::ValueId(1),"k",duckdb::LogicalType::BIGINT,true,p::ValueRole::Business,{}}};
    auto edge=[&](uint32_t port,uint64_t id) {
        p::InputPort input;input.port=port;input.producer={p::NodeId(id),0};input.columns=columns;
        input.bindings={{0,0,p::ValueId(1)}};return input;
    };
    auto description=[&](uint64_t id,p::InputPorts inputs) {
        return p::NodeDescription{p::NodeId(id),std::move(inputs),{{0,p::DatasetId(id),columns}},{},{}};
    };
    draft.add_node(std::make_unique<p::EmptyNode>(description(1,{}),p::EmptySpec{}));
    draft.add_node(std::make_unique<p::SharedBoundaryNode>(description(2,{edge(0,1)}),p::SharedSpec{p::SharedId(1),true}));
    uint64_t parent=2,next=3,short_parent=2;
    if(exchange) {
        draft.add_node(std::make_unique<p::ExchangeNode>(description(next,{edge(0,parent)}),p::ExchangeSpec{}));
        parent=next++;
    }
    for(unsigned i=0;i<length;++i) {
        auto node=description(next,{edge(0,parent)});
        const p::RegionRef ref{p::SessionId(1),p::RegionId(next)};node.regions={ref};
        p::LocalRegionSpec spec;spec.steps={{p::LocalStepKind::Project,ref}};
        draft.add_node(std::make_unique<p::PartitionLocalNode>(std::move(node),std::move(spec)));
        parent=next++;if(i==0)short_parent=parent;
    }
    uint64_t first=parent,second=short_branch?short_parent:parent;
    if(reverse)std::swap(first,second);
    auto node=description(next,{edge(0,first),edge(1,second)});
    draft.add_node(std::make_unique<p::UnionAllNode>(node,p::UnionAllSpec{}));
    p::ResultContract result;result.root={p::NodeId(next),0};result.columns=columns;
    result.bindings={{0,0,p::ValueId(1)}};draft.set_result(std::move(result));
    auto prepared=p::prepare_physical_plan(std::move(draft));
    const auto partitioned=p::lower_physical_partitions(prepared);
    const bool expected=!exchange && (short_branch || length<=128);
    const auto &root=prepared.plan().node(p::NodeId(next));
    check(reference_shared(prepared,partitioned.graph(),root)==expected,"reference boundary construction differs");
    check(p::shared_union_partition_domain(prepared,partitioned.graph(),root)==expected,
        "depth or Exchange boundary changed");
    check(partitioned.output({p::NodeId(next),0}).concatenated_inputs==!expected,"derived Union mapping differs");
    std::cout<<"boundary length="<<length<<" short="<<short_branch<<" exchange="<<exchange<<" reverse="<<reverse<<" shared="<<expected<<'\n';
}
void production_shape(const TableDefinition &source,bool slices) {
    PhysicalBuildOptions options;options.buckets=8;options.global_windows=slices;
    auto native=build_native_physical_query(seeded_series(source),{{"seed",source}},options);
    auto prepared=p::prepare_physical_plan(std::move(native.plan));
    const auto partitioned=p::lower_physical_partitions(prepared);
    size_t unions=0,repeated=0;
    for(const auto &entry:prepared.plan().nodes()) {
        if(entry.second->kind()!=p::PhysicalNodeKind::UnionAll)continue;
        ++unions;walk::visits.clear();walk::enabled=true;
        bool shared;
        try {shared=p::shared_union_partition_domain(prepared,partitioned.graph(),*entry.second);}
        catch(...){walk::enabled=false;throw;}
        walk::enabled=false;
        size_t total=0,maximum=0;
        for(const auto &visit:walk::visits){total+=visit.second;maximum=std::max(maximum,visit.second);}
        // The node counter also sees the mandatory outer Exchange check for
        // each Union input. This equal-depth seed shape needs one recursive
        // visit per node in addition to those checks, not one total lookup.
        check(total>0,"RDD traversal counter did not observe the production helper");
        repeated+=total>walk::visits.size()+entry.second->inputs().size();
        check(reference_shared(prepared,partitioned.graph(),*entry.second)==shared,"production BFS reference differs");
        check(partitioned.output({entry.first,0}).concatenated_inputs==!shared,"Union classification changed");
        std::cout<<"union slices="<<slices<<" shared="<<shared<<" visits="<<total<<" distinct="<<walk::visits.size()<<" max="<<maximum<<'\n';
    }
    check(!slices || unions>0,"production seeded generator did not create Union branches");
    check(!repeated,"production Union search revisited the shared seed subtree");
}
}
int main() {
    const auto root=std::filesystem::temp_directory_path()/("lemo-union-traversal-"+std::to_string(getpid()));
    try {
        std::filesystem::create_directories(root);const auto input=root/"source.parquet";
        DuckDBExecutor executor((root/"spill").string());
        executor.query("COPY (SELECT 42::BIGINT k) TO "+sql_string(input.string())+" (FORMAT PARQUET)");
        const TableDefinition source({input},{{1,"k",{},true}});
        production_shape(source,true);production_shape(source,false);
        concatenated_capacity(17, true);
        concatenated_capacity(18, false);
        for(unsigned length:{0u,1u,128u,129u})for(bool reverse:{false,true}) {
            structural_boundaries(length,false,false,reverse);
            structural_boundaries(length,true,false,reverse);
            structural_boundaries(length,false,true,reverse);
        }
        std::filesystem::remove_all(root);return 0;
    }catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}
}
