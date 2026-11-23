#include "cspark/catalyst/plans/physical/partitioning.hpp"
#include "cspark/catalyst/expressions/named_expression.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <iostream>
#include <thread>
namespace {
namespace c=cspark::catalyst;namespace d=duckdb;
using Expr=c::Expression::Ptr;using Keys=c::Expression::Children;
void check(bool v,const char *s) {if (!v) throw std::runtime_error(s);}
template<class F>void rejects(F f,const std::string &s) {try {f();}catch (const std::exception &e) {if (std::string(e.what()).find(s)!=std::string::npos) return;throw;}throw std::runtime_error("expected: "+s);}
auto attr(const char *name) {return std::make_shared<c::AttributeReference>(name,d::LogicalType::INTEGER);}
auto asc(Expr e) {return std::make_shared<c::SortOrder>(std::move(e),c::SortDirection::ascending());}
class Mode final : public c::BroadcastMode {
public:
    explicit Mode(int value):value_(value) {}
    Ptr canonicalized() const override {return std::make_shared<Mode>(0);}
protected:bool same_parameters(const BroadcastMode &m) const override {return value_==static_cast<const Mode &>(m).value_;}
private:const int value_;
};
void distributions() {
    auto a=attr("a"),b=attr("b"),z=attr("z");c::UnspecifiedDistribution any;c::AllTuples all;
    check(c::UnknownPartitioning(-1).satisfies(any) && !c::UnknownPartitioning(-1).satisfies(all),"unknown -1 is unspecified, not a hidden SinglePartition");
    for (int count:{0,1,10}) {
        check(c::UnknownPartitioning(count).satisfies(any) && c::RoundRobinPartitioning(count).satisfies(any),"all ordinary partitionings satisfy unspecified");
        check(c::UnknownPartitioning(count).satisfies(all)==(count==1) && c::RoundRobinPartitioning(count).satisfies(all)==(count==1),"AllTuples has exact required partition count");
    }
    rejects([&] {any.create_partitioning(10);},"does not have default");rejects([&] {all.create_partitioning(10);},"only have 1");
    check(dynamic_cast<const c::SinglePartition *>(all.create_partitioning(1).get()),"AllTuples default is SinglePartition");
    rejects([&] {c::ClusteredDistribution empty({});},"nonempty");rejects([&] {c::OrderedDistribution empty({});},"nonempty");
    c::ClusteredDistribution clustered({a,b,z});c::ClusteredDistribution exact({a,b,z},true);c::OrderedDistribution ordered({asc(a),asc(b),asc(z)});
    auto single=c::SinglePartition::instance();check(single->satisfies(clustered) && single->satisfies(ordered),"Single satisfies clustering and ordered distribution");
    check(!single->satisfies(c::ClusteredDistribution({a},false,10)),"requiredNumPartitions is checked before subclass Single satisfies0");
    c::BroadcastDistribution broadcast(c::IdentityBroadcastMode::instance());check(!single->satisfies(broadcast),"single partition is not a broadcast");
    auto replicated=broadcast.create_partitioning(1);check(replicated->satisfies(any) && replicated->satisfies(broadcast) && !replicated->satisfies(all) && !replicated->satisfies(clustered),"BroadcastPartitioning special source contract, even though count is one");
    rejects([&] {broadcast.create_partitioning(2);},"only have 1");
    c::BroadcastPartitioning mode(std::make_shared<Mode>(1));check(mode.satisfies(c::BroadcastDistribution(std::make_shared<Mode>(1))) && !mode.satisfies(c::BroadcastDistribution(std::make_shared<Mode>(2))),"mode comparison is structural, not pointer identity");
    check(*c::IdentityBroadcastMode::instance()->canonicalized()==*c::IdentityBroadcastMode::instance(),"identity mode canonicalization");
    auto default_hash=std::dynamic_pointer_cast<const c::HashPartitioning>(clustered.create_partitioning(10));check(default_hash && default_hash->num_partitions()==10 && default_hash->expressions().size()==3,"clustered factory creates source HashPartitioning descriptor");
    rejects([&] {c::ClusteredDistribution({a},false,5).create_partitioning(10);},"count mismatch");
    check(dynamic_cast<const c::RangePartitioning *>(ordered.create_partitioning(10).get()),"ordered factory creates RangePartitioning");
    auto full=std::make_shared<c::HashPartitioning>(Keys{a,b,z},10),subset=std::make_shared<c::HashPartitioning>(Keys{b,z},10),reordered=std::make_shared<c::HashPartitioning>(Keys{b,a,z},10);
    check(full->satisfies(clustered) && subset->satisfies(clustered) && !full->satisfies(c::ClusteredDistribution({b,z})),"default Hash keys must be a subset of clustering keys");
    check(full->satisfies(exact) && !subset->satisfies(exact) && !reordered->satisfies(exact),"requireAllClusterKeys includes exact ordering");
    check(!full->satisfies(c::ClusteredDistribution({a,b,z},false,5)) && !c::HashPartitioning({a,b,z},1).satisfies(ordered),"count mismatch and no automatic Hash-to-Ordered proof");
    auto coalesced=std::make_shared<c::CoalescedHashPartitioning>(full,std::vector<c::CoalescedBoundary>{{0,4},{4,10}});
    check(coalesced->num_partitions()==2 && coalesced->satisfies(clustered) && !coalesced->satisfies(c::ClusteredDistribution({a,b,z},false,10)),"coalesced counts and original hash expressions remain separate");
    check(!full->nullable() && !full->foldable() && full->data_type()==d::LogicalType::INTEGER && dynamic_cast<const c::Unevaluable *>(full.get()),"Hash source Expression/Unevaluable family");
    rejects([&] {full->partition_id_expression();},"Native hash");rejects([&] {c::UnknownPartitioning(10).create_shuffle_spec(clustered);},"Unexpected partitioning");
}
void ranges_and_collections() {
    auto a=attr("a"),b=attr("b"),z=attr("z");auto ao=asc(a),bo=asc(b),zo=asc(z);
    auto range=std::make_shared<c::RangePartitioning>(c::SortOrder::Ordering{ao,bo},10);
    check(range->satisfies(c::OrderedDistribution({ao})) && range->satisfies(c::OrderedDistribution({ao,bo,zo})),"Range ordered satisfaction accepts either matching prefix length");
    auto descending=std::make_shared<c::SortOrder>(a,c::SortDirection::descending());
    auto nulls_last=std::make_shared<c::SortOrder>(a,c::SortDirection::ascending(),c::NullOrdering::nulls_last());
    check(!range->satisfies(c::OrderedDistribution({descending})) && !range->satisfies(c::OrderedDistribution({nulls_last})) && !range->satisfies(c::OrderedDistribution({bo})),"Range prefix compares exact SortOrder including direction and NULL order");
    check(range->satisfies(c::ClusteredDistribution({a,b,z})) && !range->satisfies(c::ClusteredDistribution({a,b,z},true)),"Range clustering uses sort children with independent all-keys policy");
    check(range->clone()->fast_equals(*range) && range->clone()->hash_code()==range->hash_code(),"Range expression cloning and hashing");
    rejects([&] {range->with_new_children({a,b});},"require SortOrder");
    auto hash=std::make_shared<c::HashPartitioning>(Keys{a},10);auto unknown=std::make_shared<c::UnknownPartitioning>(10);auto round=std::make_shared<c::RoundRobinPartitioning>(10);
    auto collection=std::make_shared<c::PartitioningCollection>(std::vector<c::PartitioningPtr>{unknown,hash,round,range});
    check(collection->children().size()==2 && collection->partitionings().size()==4 && collection->satisfies(c::ClusteredDistribution({a})),"collection traverses only Expression alternatives and satisfies through any member");
    auto copy=std::dynamic_pointer_cast<const c::PartitioningCollection>(collection->clone());
    check(copy && copy->fast_equals(*collection) && copy->partitionings()[0]==unknown && copy->partitionings()[2]==round,"clone preserves non-expression alternatives and their sequence positions");
    auto changed=std::dynamic_pointer_cast<const c::PartitioningCollection>(collection->with_new_children({std::make_shared<c::HashPartitioning>(Keys{b},10),range}));
    check(changed && changed->partitionings()[0]==unknown && changed->partitionings()[2]==round && !changed->fast_equals(*collection),"expression rewrite replaces the right field within mixed partitioning sequence");
    rejects([&] {collection->with_new_children({std::make_shared<c::Literal>(d::Value::INTEGER(1)),range});},"requires Partitioning");
    rejects([&] {c::PartitioningCollection empty({});},"same numPartitions");
    rejects([&] {c::PartitioningCollection mismatch({unknown,c::SinglePartition::instance()});},"same numPartitions");
    auto only_hash=collection->create_shuffle_spec(c::ClusteredDistribution({a}));auto specs=std::dynamic_pointer_cast<const c::ShuffleSpecCollection>(only_hash);
    check(specs && specs->specs().size()==1 && dynamic_cast<const c::HashShuffleSpec *>(specs->specs()[0].get()),"collection creates shuffle specs only for alternatives satisfying the requirement");
    auto cloned_hash=hash->clone();check(cloned_hash->fast_equals(*hash) && cloned_hash->hash_code()==hash->hash_code(),"hash key/count identity survives clone");
    auto coalesced=std::make_shared<c::CoalescedHashPartitioning>(hash,std::vector<c::CoalescedBoundary>{{0,10}});
    auto changed_coalesced=std::dynamic_pointer_cast<const c::CoalescedHashPartitioning>(coalesced->with_new_children({b}));
    check(changed_coalesced && changed_coalesced->from()->expressions()[0]==b && changed_coalesced->from()->num_partitions()==10 && changed_coalesced->num_partitions()==1,"coalesced expression rewrite updates from without losing original/reducer counts");
}
void shuffle_specs() {
    auto a=attr("a"),b=attr("b"),x=attr("x"),y=attr("y"),z=attr("z");
    auto hash=[](Keys keys,int count=10) {return std::make_shared<c::HashPartitioning>(std::move(keys),count);};
    auto left=std::make_shared<c::HashShuffleSpec>(hash({a,b}),c::ClusteredDistribution({a,b,b}));
    auto right=std::make_shared<c::HashShuffleSpec>(hash({x,z}),c::ClusteredDistribution({x,y,z}));
    check(left->hash_key_positions()==c::HashShuffleSpec::KeyPositions({{0},{1,2}}),"repeated clustering expressions retain all positions");
    check(left->is_compatible_with(*right) && right->is_compatible_with(*left),"overlapping positions allow different child ExprIds and duplicated cluster keys");
    c::HashShuffleSpec bad_order(hash({z,x}),c::ClusteredDistribution({x,y,z}));
    c::HashShuffleSpec bad_count(hash({x,z},5),c::ClusteredDistribution({x,y,z}));
    c::HashShuffleSpec bad_key_count(hash({x}),c::ClusteredDistribution({x,y,z}));
    check(!left->is_compatible_with(bad_order) && !left->is_compatible_with(bad_count) && !left->is_compatible_with(bad_key_count),"compatibility checks key positions, partition counts and hash-key counts separately");
    check(hash({a})->satisfies(c::ClusteredDistribution({a,b})) && hash({y})->satisfies(c::ClusteredDistribution({x,y})),"both inputs can satisfy their own clustered requirements");
    c::HashShuffleSpec first_key(hash({a}),c::ClusteredDistribution({a,b})),second_key(hash({y}),c::ClusteredDistribution({x,y}));
    check(!first_key.is_compatible_with(second_key),"single-input satisfaction does not imply co-partitioning");
    check(!first_key.can_create_partitioning() && c::HashShuffleSpec(hash({a}),c::ClusteredDistribution({a,b}),{false}).can_create_partitioning(),"co-partition all-keys default true and independent query snapshot");
    check(c::HashShuffleSpec(hash({a,b}),c::ClusteredDistribution({a,b})).can_create_partitioning(),"all hash keys match full clustering");
    auto created=std::dynamic_pointer_cast<const c::HashPartitioning>(left->create_partitioning({x,y,z}));
    check(created && created->expressions()==Keys({x,y}) && created->num_partitions()==10,"source createPartitioning picks first matching position without conflating canCreate policy");
    c::HashShuffleSpec repeated(hash({a,b,a}),c::ClusteredDistribution({a,b,b}));
    auto duplicated=std::dynamic_pointer_cast<const c::HashPartitioning>(repeated.create_partitioning({x,y,y}));check(duplicated && duplicated->expressions()==Keys({x,y,x}),"new partitioning preserves repeated hash keys and their order");
    c::HashShuffleSpec missing(hash({z}),c::ClusteredDistribution({a,b}));rejects([&] {missing.create_partitioning({x,y});},"no clustering position");
    auto single=c::SinglePartitionShuffleSpec::instance();check(!single->can_create_partitioning() && dynamic_cast<const c::SinglePartition *>(single->create_partitioning({}).get()),"Single spec canCreate=false but explicit factory still returns Single");
    c::RangeShuffleSpec range(10,c::ClusteredDistribution({a,b})),range_one(1,c::ClusteredDistribution({a,b}));
    check(!range.is_compatible_with(range) && !range.is_compatible_with(*single) && range_one.is_compatible_with(*single) && single->is_compatible_with(range_one),"independent range samples are not compatible, including identical metadata");
    rejects([&] {range.create_partitioning({a,b});},"unsupported");
    auto merged1=std::make_shared<c::CoalescedHashShuffleSpec>(left,std::vector<c::CoalescedBoundary>{{0,5},{5,10}});
    auto merged2=std::make_shared<c::CoalescedHashShuffleSpec>(right,std::vector<c::CoalescedBoundary>{{0,5},{5,10}});
    auto changed=std::make_shared<c::CoalescedHashShuffleSpec>(right,std::vector<c::CoalescedBoundary>{{0,4},{4,10}});
    check(merged1->is_compatible_with(*merged2) && !merged1->is_compatible_with(*changed) && !merged1->can_create_partitioning(),"coalesced compatibility needs identical boundaries and compatible parents");
    c::ShuffleSpecCollection collection({std::make_shared<c::RangeShuffleSpec>(10,c::ClusteredDistribution({a,b})),right});
    check(left->is_compatible_with(collection) && collection.is_compatible_with(*left) && !collection.can_create_partitioning(),"collection compatibility is any member while canCreate is every member");
    c::ShuffleSpecCollection create_first({left,std::make_shared<c::RangeShuffleSpec>(10,c::ClusteredDistribution({a,b}))});
    check(dynamic_cast<const c::HashPartitioning *>(create_first.create_partitioning({x,y,z}).get()),"source factory uses first candidate after count check, independent of all-members canCreate");
    c::ShuffleSpecCollection empty({});check(!empty.is_compatible_with(*left) && empty.can_create_partitioning(),"empty spec collection retains exists=false / forall=true semantics");
    rejects([&] {empty.num_partitions();},"non-empty");rejects([&] {empty.create_partitioning({a});},"same number");
    c::ShuffleSpecCollection mismatch({single,left});check(mismatch.num_partitions()==1,"spec collection numPartitions reads first, unlike its stricter factory");rejects([&] {mismatch.create_partitioning({a,b});},"same number");
    auto fresh=std::make_shared<c::HashShuffleSpec>(hash({a,b}),c::ClusteredDistribution({a,b,b}));
    std::vector<std::thread> readers;for (int i=0;i<4;++i) readers.emplace_back([&] {for (int j=0;j<100;++j) check(fresh->hash_key_positions()==c::HashShuffleSpec::KeyPositions({{0},{1,2}}),"lazy key positions concurrent publication");});for (auto &thread:readers) thread.join();
}
}
int main() {try {distributions();ranges_and_collections();shuffle_specs();std::cout<<"Distribution, Partitioning and batch ShuffleSpec contracts passed\n";return 0;}
catch (const std::exception &e) {std::cerr<<e.what()<<'\n';return 1;}}
