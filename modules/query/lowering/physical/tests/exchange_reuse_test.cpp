#include "gtest_runner.hpp"
#include "lemo/plan/physical_lowering.hpp"

namespace {
namespace p = lemo::physical;
p::InputPort reuse_edge(const p::DraftPhysicalPlan &draft,uint64_t parent,uint32_t port=0) {
    p::InputPort input; input.port=port; input.producer={p::NodeId(parent),0};
    input.columns=draft.plan().output(input.producer).columns;
    input.bindings={{0,0,input.columns.front().value}};
    return input;
}
void reuse_exchange(p::DraftPhysicalPlan &draft,uint64_t id,uint64_t parent) {
    auto input=reuse_edge(draft,parent);
    p::NodeDescription node{p::NodeId(id),{input},{{0,p::DatasetId(id),input.columns}},{},{}};
    p::ExchangeSpec spec; spec.mode=p::ExchangeMode::Hash; spec.buckets=3;
    spec.keys={{input.producer,0,input.columns.front().value}};
    spec.hash=p::HashContract{"v2.0.0","duckdb_hash","unsigned_hash_modulo",
        {input.columns.front().type},{input.columns.front().comparison}};
    draft.add_node(std::make_unique<p::ExchangeNode>(node,spec));
}
void reuse_local(p::DraftPhysicalPlan &draft,uint64_t id,uint64_t parent) {
    auto input=reuse_edge(draft,parent);
    const p::RegionRef region{draft.plan().session(),p::RegionId(id)};
    p::NodeDescription node{p::NodeId(id),{input},{{0,p::DatasetId(id),input.columns}},{region},{}};
    p::LocalRegionSpec spec; spec.steps={{p::LocalStepKind::Project,region}};
    draft.add_node(std::make_unique<p::PartitionLocalNode>(node,spec));
}
p::PreparedPhysicalPlan reuse_plan(bool chain=false) {
    p::DraftPhysicalPlan draft({p::PlanId(81),0},p::SessionId(82));
    p::Columns columns{{p::ValueId(1),"k",duckdb::LogicalType::BIGINT,true,p::ValueRole::Business,
        {"contract:BIGINT","",false,false}}};
    p::FixedSource source; source.id=p::SourceId(1); source.identity="reuse-contract"; source.columns=columns;
    source.ranges={{"file:///contract-only/first.parquet",{}},{"file:///contract-only/second.parquet",{}}};
    draft.add_source(std::move(source));
    p::NodeDescription node{p::NodeId(1),{},{{0,p::DatasetId(1),columns}},{},{}};
    draft.add_node(std::make_unique<p::SourceNode>(node,p::SourceSpec{p::SourceId(1)}));
    reuse_exchange(draft,2,1);
    uint64_t root=4;
    if (chain) {
        reuse_local(draft,3,2); reuse_exchange(draft,4,3); reuse_local(draft,5,4); root=5;
    } else {
        reuse_exchange(draft,3,1);
        columns.front().value=p::ValueId(4);
        p::NodeDescription concat{p::NodeId(4),{reuse_edge(draft,2),reuse_edge(draft,3,1)},
            {{0,p::DatasetId(4),columns}},{},{}};
        draft.add_node(std::make_unique<p::UnionAllNode>(concat,p::UnionAllSpec{}));
    }
    p::ResultContract result; result.root={p::NodeId(root),0};
    result.columns=draft.plan().output(result.root).columns;
    result.bindings={{0,0,result.columns.front().value}};
    draft.set_result(std::move(result));
    return p::prepare_physical_plan(std::move(draft));
}
p::ExchangeReuseAnalysis reuse_proof(const p::PreparedPhysicalPlan &prepared,
        p::OutputRef requested={p::NodeId(3),0},p::OutputRef representative={p::NodeId(2),0}) {
    p::ExchangeReuseAnalysis proof;
    proof.identity=prepared.plan().identity(); proof.session=prepared.plan().session();
    const auto left=prepared.plan().output(representative).columns.front().value;
    const auto right=prepared.plan().output(requested).columns.front().value;
    proof.candidates={{requested,representative,{{{representative,0,left},{requested,0,right}}},
        prepared.properties().at(requested)}};
    return proof;
}

TEST(PhysicalDistribution, ExchangeReuseChecksCompilationAndVerifierGates) {
    const auto prepared=reuse_plan();
    const auto partitioned=p::lower_physical_partitions(prepared,p::fixed_source_partitions);
    auto proof=reuse_proof(prepared);
    unsigned calls=0;
    const p::ExchangeReuseProofVerifier reject=[&](const auto &,const auto &,const auto &) { ++calls; return false; };
    EXPECT_THROW(p::validate_physical_exchange_reuse_analysis(prepared,partitioned,proof,{}),p::InvalidPhysicalPlan);
    EXPECT_THROW(p::validate_physical_exchange_reuse_analysis(prepared,partitioned,proof,reject),p::InvalidPhysicalPlan);
    EXPECT_EQ(calls,1u);
    proof.enabled=false;
    EXPECT_THROW(p::validate_physical_exchange_reuse_analysis(prepared,partitioned,proof,reject),p::InvalidPhysicalPlan);
    EXPECT_EQ(calls,1u);
    proof.candidates.clear();
    EXPECT_NO_THROW(p::validate_physical_exchange_reuse_analysis(prepared,partitioned,proof,reject));
    proof.enabled=true;
    EXPECT_NO_THROW(p::validate_physical_exchange_reuse_analysis(prepared,partitioned,proof,reject));
    EXPECT_EQ(calls,1u);
    auto foreign=proof; ++foreign.identity.revision;
    EXPECT_THROW(p::validate_physical_exchange_reuse_analysis(prepared,partitioned,foreign,reject),p::InvalidPhysicalPlan);
    foreign=proof; foreign.session=p::SessionId(99);
    EXPECT_THROW(p::validate_physical_exchange_reuse_analysis(prepared,partitioned,foreign,reject),p::InvalidPhysicalPlan);
    EXPECT_EQ(calls,1u);
}

TEST(PhysicalDistribution, ExchangeReuseStillChecksFieldsAndPropertiesAfterVerifierAcceptance) {
    const auto prepared=reuse_plan();
    const auto partitioned=p::lower_physical_partitions(prepared,p::fixed_source_partitions);
    const auto valid=reuse_proof(prepared);
    unsigned calls=0;
    // Deliberately accept the borrowed proof service at this component seam.
    // These are structural validator tests, not native equivalence proofs.
    const p::ExchangeReuseProofVerifier accept=[&](const auto &plan,const auto &domain,const auto &) {
        ++calls; EXPECT_EQ(&plan,&prepared); EXPECT_EQ(&domain,&partitioned); return true;
    };
    EXPECT_NO_THROW(p::validate_physical_exchange_reuse_analysis(prepared,partitioned,valid,accept));
    for (unsigned mutation=0;mutation<7;++mutation) {
        auto proof=valid; auto &candidate=proof.candidates.front();
        if (mutation==0) candidate.fields.clear();
        if (mutation==1) candidate.fields.front().requested.ordinal=1;
        if (mutation==2) candidate.fields.front().representative.value=p::ValueId(999);
        if (mutation==3) candidate.representative=candidate.requested;
        if (mutation==4) candidate.requested.port=1;
        if (mutation==5) candidate.properties.partitioning.partitions=4;
        if (mutation==6) proof.candidates.push_back(candidate);
        EXPECT_THROW(p::validate_physical_exchange_reuse_analysis(prepared,partitioned,proof,accept),p::InvalidPhysicalPlan);
    }
    EXPECT_EQ(calls,8u);
}

TEST(PhysicalDistribution, ExchangeReuseCannotAliasAnAncestorToItsDescendant) {
    const auto prepared=reuse_plan(true);
    const auto partitioned=p::lower_physical_partitions(prepared,p::fixed_source_partitions);
    const auto proof=reuse_proof(prepared,{p::NodeId(2),0},{p::NodeId(4),0});
    unsigned calls=0;
    const p::ExchangeReuseProofVerifier accept=[&](const auto &,const auto &,const auto &) { ++calls; return true; };
    try {
        p::validate_physical_exchange_reuse_analysis(prepared,partitioned,proof,accept);
        FAIL() << "effective reuse dependency cycle accepted";
    } catch (const p::InvalidPhysicalPlan &error) {
        EXPECT_STREQ(error.what(),"invalid_physical_plan: cycle in selected Exchange reuse references");
    }
    EXPECT_EQ(calls,1u);
}
}
