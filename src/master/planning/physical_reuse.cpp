#include "cspark/plan/physical_lowering.hpp"
#include <algorithm>

namespace cspark::physical {
namespace {
void require(bool condition, const char *message) {
    if (!condition) throw InvalidPhysicalPlan(message);
}
bool same_comparison(const ComparisonSemantics &a, const ComparisonSemantics &b) {
    return a.domain==b.domain && a.collation==b.collation && a.nulls_equal==b.nulls_equal && a.nans_equal==b.nans_equal;
}
bool same_key(const PhysicalValueRef &a, const PhysicalValueRef &b) {
    return a.output==b.output && a.ordinal==b.ordinal && a.value==b.value;
}
bool same_layout(const PartitioningGuarantee &a, const PartitioningGuarantee &b) {
    if(a.kind!=b.kind || a.partitions!=b.partitions || a.bounds!=b.bounds || bool(a.hash)!=bool(b.hash) ||
        a.keys.size()!=b.keys.size() || a.bucket_groups.size()!=b.bucket_groups.size()) return false;
    if(a.hash && !same_hash_contract(*a.hash,*b.hash)) return false;
    for(size_t i=0;i<a.keys.size();++i) if(!same_key(a.keys[i],b.keys[i])) return false;
    for(size_t i=0;i<a.bucket_groups.size();++i)
        if(a.bucket_groups[i].partition!=b.bucket_groups[i].partition || a.bucket_groups[i].buckets!=b.bucket_groups[i].buckets) return false;
    return true;
}
bool same_properties(const OutputProperties &a, const OutputProperties &b) {
    if(!same_layout(a.partitioning,b.partitioning) || a.proven_alternatives.size()!=b.proven_alternatives.size() ||
        a.ordering.keys.size()!=b.ordering.keys.size()) return false;
    for(size_t i=0;i<a.proven_alternatives.size();++i)
        if(!same_layout(a.proven_alternatives[i],b.proven_alternatives[i])) return false;
    for(size_t i=0;i<a.ordering.keys.size();++i) {
        const auto &x=a.ordering.keys[i], &y=b.ordering.keys[i];
        if(!same_key(x.value,y.value) || x.descending!=y.descending || x.nulls_first!=y.nulls_first ||
            !same_comparison(x.comparison,y.comparison)) return false;
    }
    return true;
}
void validate_candidates(const PreparedPhysicalPlan &prepared, const PartitionedPhysicalPlan &partitioned,
        const ExchangeReuseAnalysis &proof, const ExchangeReuseProofVerifier &verify) {
    const auto &plan=prepared.plan();
    require(proof.identity==plan.identity() && proof.session==plan.session(),"foreign Exchange reuse proof");
    validate_physical_rdd_graph(prepared,partitioned.graph());
    require(proof.enabled || proof.candidates.empty(),"disabled Exchange reuse selected references");
    if(proof.candidates.empty()) return;
    require(bool(verify) && verify(prepared,partitioned,proof),"Exchange reuse differs from current frozen native proof");
    std::set<OutputRef> requested;
    for(const auto &candidate:proof.candidates)
        require(requested.insert(candidate.requested).second,"duplicate Exchange reuse output");
    for(const auto &candidate:proof.candidates) {
        require(!(candidate.requested==candidate.representative) && !requested.count(candidate.representative),
            "Exchange reuse self-reference or representative chain");
        const auto *a=dynamic_cast<const ExchangeNode *>(&plan.node(candidate.representative.node));
        const auto *b=dynamic_cast<const ExchangeNode *>(&plan.node(candidate.requested.node));
        require(a && b && candidate.representative.port==0 && candidate.requested.port==0,"reuse must reference existing Exchange outputs");
        const auto &x=a->parameters(), &y=b->parameters();
        require((x.mode==ExchangeMode::Hash || x.mode==ExchangeMode::Broadcast) && x.mode==y.mode &&
            x.buckets==y.buckets && bool(x.hash)==bool(y.hash) && x.keys.size()==y.keys.size(),
            "Exchange reuse changed selected distribution");
        if(x.hash) require(same_hash_contract(*x.hash,*y.hash),"Exchange reuse changed Hash contract");
        for(size_t i=0;i<x.keys.size();++i) require(x.keys[i].ordinal==y.keys[i].ordinal,"Exchange reuse changed Hash key position");
        const auto &left=plan.output(candidate.representative).columns, &right=plan.output(candidate.requested).columns;
        require(physical_wire_schema(left)==physical_wire_schema(right) && candidate.fields.size()==right.size(),
            "Exchange reuse changed physical file schema or field coverage");
        for(size_t i=0;i<right.size();++i) {
            const auto &field=candidate.fields[i];
            require(field.representative.output==candidate.representative && field.requested.output==candidate.requested &&
                field.representative.ordinal==i && field.requested.ordinal==i &&
                field.representative.value==left[i].value && field.requested.value==right[i].value &&
                left[i].role==right[i].role && same_comparison(left[i].comparison,right[i].comparison),
                "Exchange reuse changed frozen field mapping");
        }
        require(partitioned.output(candidate.representative).partitions==partitioned.output(candidate.requested).partitions,
            "Exchange reuse changed actual partition domain");
        require(same_properties(candidate.properties,prepared.properties().at(candidate.requested)),
            "Exchange reuse changed requested output properties");
    }
    // Verify the effective dependency graph before any fragment factory is called.
    std::map<OutputRef,OutputRef> references;
    for(const auto &candidate:proof.candidates) references.emplace(candidate.requested,candidate.representative);
    std::map<NodeId,unsigned> colors;
    std::vector<std::pair<NodeId,bool>> stack{{plan.result().root.node,false}};
    while(!stack.empty()) {
        const auto item=stack.back();stack.pop_back();
        if(item.second){colors[item.first]=2;continue;}
        if(colors[item.first]==2)continue;
        require(colors[item.first]!=1,"cycle in selected Exchange reuse references");
        colors[item.first]=1;stack.push_back({item.first,true});
        const auto &node=plan.node(item.first);
        const auto alias=references.find({node.id(),node.outputs().front().port});
        if(alias!=references.end())stack.push_back({alias->second.node,false});
        else for(const auto &input:node.inputs())stack.push_back({input.producer.node,false});
    }
}
} // namespace
PhysicalExchangeReusePlan select_physical_exchange_reuse(const PreparedPhysicalPlan &prepared,
        const PartitionedPhysicalPlan &partitioned, const ExchangeReuseAnalysis &proof,
        const ExchangeReuseProofVerifier &verify) {
    validate_candidates(prepared,partitioned,proof,verify);
    PhysicalExchangeReusePlan selected(proof);
    for(const auto &candidate:proof.candidates)selected.references_.emplace(candidate.requested,candidate.representative);
    return selected;
}
void validate_physical_exchange_reuse(const PreparedPhysicalPlan &prepared, const PartitionedPhysicalPlan &partitioned,
        const PhysicalExchangeReusePlan &selected, const ExchangeReuseProofVerifier &verify) {
    validate_candidates(prepared,partitioned,selected.proof(),verify);
    require(selected.references().size()==selected.proof().candidates.size(),"incomplete selected Exchange reference map");
    for(const auto &candidate:selected.proof().candidates) {
        const auto found=selected.references().find(candidate.requested);
        require(found!=selected.references().end() && found->second==candidate.representative,"Exchange representative differs from selected proof");
    }
}
} // namespace cspark::physical
