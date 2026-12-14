#include "gtest_runner.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "../../execution/tests/managed_physical_fixture.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/plans/physical/partitioning.hpp"
#include "lemo/catalyst/expressions/named_expression.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <iostream>
#include <future>
namespace {
namespace c=lemo::catalyst;namespace d=duckdb;
using lemo::test::planning_node;using lemo::test::planning_cast;
using Expr=c::Expression::Ptr;using Keys=c::Expression::Children;
void check(bool v,const char *s) {if (!v) throw std::runtime_error(s);}
template<class F>void rejects(F f,const std::string &s) {try {f();}catch (const std::exception &e) {if (std::string(e.what()).find(s)!=std::string::npos) return;throw;}throw std::runtime_error("expected: "+s);}
auto attr(const char *name) {return planning_node<c::AttributeReference>(name,d::LogicalType::INTEGER);}
auto asc(Expr e) {return planning_node<c::SortOrder>(std::move(e),c::SortDirection::ascending());}
class Mode final : public lemo::execution::PlanningHeapObject,public c::BroadcastMode {
    struct GCArgs{std::tuple<int> fields;};friend struct c::NodeFactory<Mode>;
    static GCArgs prepare(c::PlanningOwnerAccess &,int value){return {{value}};}
public:
    Mode(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    Ptr canonicalized() const override {return planning_node<Mode>(0);}
    void Trace(cppgc::Visitor *visitor)const override{PlanningHeapObject::Trace(visitor);BroadcastMode::Trace(visitor);fields_.Trace(visitor);}
protected:bool same_parameters(const BroadcastMode &m) const override {return fields_.get<0>()==static_cast<const Mode &>(m).fields_.get<0>();}
private:c::PlanningFields<int> fields_;
};
auto make_clustered(Keys keys,bool all=false,std::optional<int32_t> count={}){return planning_node<c::ClusteredDistribution>(std::move(keys),all,count);}
auto make_ordered(c::SortOrder::Ordering keys){return planning_node<c::OrderedDistribution>(std::move(keys));}
auto make_hash(Keys keys,int count){return planning_node<c::HashPartitioning>(std::move(keys),count);}
auto make_spec(c::PlanningBorrow<const c::HashPartitioning> hash,c::PlanningBorrow<const c::ClusteredDistribution> distribution,c::ShuffleSpecOptions options={}){return planning_node<c::HashShuffleSpec>(hash,distribution,options);}
auto make_collection(std::vector<c::ShuffleSpecPtr> specs){return planning_node<c::ShuffleSpecCollection>(std::move(specs));}
auto make_partitionings(std::vector<c::PartitioningPtr> values){return planning_node<c::PartitioningCollection>(std::move(values));}
void distributions() {
    auto a=attr("a"),b=attr("b"),z=attr("z");auto any=planning_node<c::UnspecifiedDistribution>();auto all=planning_node<c::AllTuples>();
    check(planning_node<c::UnknownPartitioning>(-1)->satisfies(*any) && !planning_node<c::UnknownPartitioning>(-1)->satisfies(*all),"unknown -1 is unspecified, not a hidden SinglePartition");
    for (int count:{0,1,10}) {
        check(planning_node<c::UnknownPartitioning>(count)->satisfies(*any) && planning_node<c::RoundRobinPartitioning>(count)->satisfies(*any),"all ordinary partitionings satisfy unspecified");
        check(planning_node<c::UnknownPartitioning>(count)->satisfies(*all)==(count==1) && planning_node<c::RoundRobinPartitioning>(count)->satisfies(*all)==(count==1),"AllTuples has exact required partition count");
    }
    rejects([&] {any->create_partitioning(10);},"does not have default");rejects([&] {all->create_partitioning(10);},"only have 1");
    check(dynamic_cast<const c::SinglePartition *>(all->create_partitioning(1).operator->()),"AllTuples default is SinglePartition");
    rejects([&] {make_clustered({});},"nonempty");rejects([&] {make_ordered({});},"nonempty");
    auto clustered=make_clustered({a,b,z});auto exact=make_clustered({a,b,z},true);auto ordered=make_ordered({asc(a),asc(b),asc(z)});
    auto single=c::SinglePartition::instance();check(single->satisfies(*clustered) && single->satisfies(*ordered),"Single satisfies clustering and ordered distribution");
    check(!single->satisfies(*make_clustered({a},false,10)),"requiredNumPartitions is checked before subclass Single satisfies0");
    auto broadcast=planning_node<c::BroadcastDistribution>(c::IdentityBroadcastMode::instance());check(!single->satisfies(*broadcast),"single partition is not a broadcast");
    auto replicated=broadcast->create_partitioning(1);check(replicated->satisfies(*any) && replicated->satisfies(*broadcast) && !replicated->satisfies(*all) && !replicated->satisfies(*clustered),"BroadcastPartitioning special source contract, even though count is one");
    rejects([&] {broadcast->create_partitioning(2);},"only have 1");
    auto mode=planning_node<c::BroadcastPartitioning>(planning_node<Mode>(1));check(mode->satisfies(*planning_node<c::BroadcastDistribution>(planning_node<Mode>(1))) && !mode->satisfies(*planning_node<c::BroadcastDistribution>(planning_node<Mode>(2))),"mode comparison is structural, not pointer identity");
    check(*c::IdentityBroadcastMode::instance()->canonicalized()==*c::IdentityBroadcastMode::instance(),"identity mode canonicalization");
    auto default_hash=planning_cast<const c::HashPartitioning>(clustered->create_partitioning(10));check(default_hash && default_hash->num_partitions()==10 && default_hash->expressions().size()==3,"clustered factory creates source HashPartitioning descriptor");
    rejects([&] {make_clustered({a},false,5)->create_partitioning(10);},"count mismatch");
    check(dynamic_cast<const c::RangePartitioning *>(ordered->create_partitioning(10).operator->()),"ordered factory creates RangePartitioning");
    auto full=planning_node<c::HashPartitioning>(Keys{a,b,z},10),subset=planning_node<c::HashPartitioning>(Keys{b,z},10),reordered=planning_node<c::HashPartitioning>(Keys{b,a,z},10);
    check(full->satisfies(*clustered) && subset->satisfies(*clustered) && !full->satisfies(*make_clustered({b,z})),"default Hash keys must be a subset of clustering keys");
    check(full->satisfies(*exact) && !subset->satisfies(*exact) && !reordered->satisfies(*exact),"requireAllClusterKeys includes exact ordering");
    check(!full->satisfies(*make_clustered({a,b,z},false,5)) && !make_hash({a,b,z},1)->satisfies(*ordered),"count mismatch and no automatic Hash-to-Ordered proof");
    auto coalesced=planning_node<c::CoalescedHashPartitioning>(full,std::vector<c::CoalescedBoundary>{{0,4},{4,10}});
    check(coalesced->num_partitions()==2 && coalesced->satisfies(*clustered) && !coalesced->satisfies(*make_clustered({a,b,z},false,10)),"coalesced counts and original hash expressions remain separate");
    check(!full->nullable() && !full->foldable() && full->data_type()==d::LogicalType::INTEGER && dynamic_cast<const c::Unevaluable *>(full.operator->()),"Hash source Expression/Unevaluable family");
    rejects([&] {full->partition_id_expression();},"Native hash");rejects([&] {planning_node<c::UnknownPartitioning>(10)->create_shuffle_spec(*clustered);},"Unexpected partitioning");
}
void ranges_and_collections() {
    auto a=attr("a"),b=attr("b"),z=attr("z");auto ao=asc(a),bo=asc(b),zo=asc(z);
    auto range=planning_node<c::RangePartitioning>(c::SortOrder::Ordering{ao,bo},10);
    check(range->satisfies(*make_ordered({ao})) && range->satisfies(*make_ordered({ao,bo,zo})),"Range ordered satisfaction accepts either matching prefix length");
    auto descending=planning_node<c::SortOrder>(a,c::SortDirection::descending());
    auto nulls_last=planning_node<c::SortOrder>(a,c::SortDirection::ascending(),c::NullOrdering::nulls_last());
    check(!range->satisfies(*make_ordered({descending})) && !range->satisfies(*make_ordered({nulls_last})) && !range->satisfies(*make_ordered({bo})),"Range prefix compares exact SortOrder including direction and NULL order");
    check(range->satisfies(*make_clustered({a,b,z})) && !range->satisfies(*make_clustered({a,b,z},true)),"Range clustering uses sort children with independent all-keys policy");
    check(range->clone()->fast_equals(*range) && range->clone()->hash_code()==range->hash_code(),"Range expression cloning and hashing");
    rejects([&] {range->with_new_children({a,b});},"require SortOrder");
    auto hash=planning_node<c::HashPartitioning>(Keys{a},10);auto unknown=planning_node<c::UnknownPartitioning>(10);auto round=planning_node<c::RoundRobinPartitioning>(10);
    auto collection=planning_node<c::PartitioningCollection>(std::vector<c::PartitioningPtr>{unknown,hash,round,range});
    check(collection->children().size()==2 && collection->partitionings().size()==4 && collection->satisfies(*make_clustered({a})),"collection traverses only Expression alternatives and satisfies through any member");
    auto copy=planning_cast<const c::PartitioningCollection>(collection->clone());
    check(copy && copy->fast_equals(*collection) && copy->partitionings()[0]==unknown && copy->partitionings()[2]==round,"clone preserves non-expression alternatives and their sequence positions");
    auto changed=planning_cast<const c::PartitioningCollection>(collection->with_new_children({planning_node<c::HashPartitioning>(Keys{b},10),range}));
    check(changed && changed->partitionings()[0]==unknown && changed->partitionings()[2]==round && !changed->fast_equals(*collection),"expression rewrite replaces the right field within mixed partitioning sequence");
    rejects([&] {collection->with_new_children({planning_node<c::Literal>(d::Value::INTEGER(1)),range});},"requires Partitioning");
    rejects([&] {make_partitionings({});},"same numPartitions");
    rejects([&] {make_partitionings({unknown,c::SinglePartition::instance()});},"same numPartitions");
    auto only_hash=collection->create_shuffle_spec(*make_clustered({a}));auto specs=planning_cast<const c::ShuffleSpecCollection>(only_hash);
    check(specs && specs->specs().size()==1 && dynamic_cast<const c::HashShuffleSpec *>(specs->specs()[0].operator->()),"collection creates shuffle specs only for alternatives satisfying the requirement");
    auto cloned_hash=hash->clone();check(cloned_hash->fast_equals(*hash) && cloned_hash->hash_code()==hash->hash_code(),"hash key/count identity survives clone");
    auto coalesced=planning_node<c::CoalescedHashPartitioning>(hash,std::vector<c::CoalescedBoundary>{{0,10}});
    auto changed_coalesced=planning_cast<const c::CoalescedHashPartitioning>(coalesced->with_new_children({b}));
    check(changed_coalesced && changed_coalesced->from()->expressions()[0]==b && changed_coalesced->from()->num_partitions()==10 && changed_coalesced->num_partitions()==1,"coalesced expression rewrite updates from without losing original/reducer counts");
}
void shuffle_specs() {
    auto a=attr("a"),b=attr("b"),x=attr("x"),y=attr("y"),z=attr("z");
    auto hash=[](Keys keys,int count=10) {return planning_node<c::HashPartitioning>(std::move(keys),count);};
    auto left=make_spec(hash({a,b}),make_clustered({a,b,b}));
    auto right=make_spec(hash({x,z}),make_clustered({x,y,z}));
    check(left->hash_key_positions()==c::HashShuffleSpec::KeyPositions({{0},{1,2}}),"repeated clustering expressions retain all positions");
    check(left->is_compatible_with(*right) && right->is_compatible_with(*left),"overlapping positions allow different child ExprIds and duplicated cluster keys");
    auto bad_order=make_spec(hash({z,x}),make_clustered({x,y,z}));
    auto bad_count=make_spec(hash({x,z},5),make_clustered({x,y,z}));
    auto bad_key_count=make_spec(hash({x}),make_clustered({x,y,z}));
    check(!left->is_compatible_with(*bad_order) && !left->is_compatible_with(*bad_count) && !left->is_compatible_with(*bad_key_count),"compatibility checks key positions, partition counts and hash-key counts separately");
    check(hash({a})->satisfies(*make_clustered({a,b})) && hash({y})->satisfies(*make_clustered({x,y})),"both inputs can satisfy their own clustered requirements");
    auto first_key=make_spec(hash({a}),make_clustered({a,b})),second_key=make_spec(hash({y}),make_clustered({x,y}));
    check(!first_key->is_compatible_with(*second_key),"single-input satisfaction does not imply co-partitioning");
    check(!first_key->can_create_partitioning() && make_spec(hash({a}),make_clustered({a,b}),{false})->can_create_partitioning(),"co-partition all-keys default true and independent query snapshot");
    check(make_spec(hash({a,b}),make_clustered({a,b}))->can_create_partitioning(),"all hash keys match full clustering");
    auto created=planning_cast<const c::HashPartitioning>(left->create_partitioning({x,y,z}));
    check(created && created->expressions()==Keys({x,y}) && created->num_partitions()==10,"source createPartitioning picks first matching position without conflating canCreate policy");
    auto repeated=make_spec(hash({a,b,a}),make_clustered({a,b,b}));
    auto duplicated=planning_cast<const c::HashPartitioning>(repeated->create_partitioning({x,y,y}));check(duplicated && duplicated->expressions()==Keys({x,y,x}),"new partitioning preserves repeated hash keys and their order");
    auto missing=make_spec(hash({z}),make_clustered({a,b}));rejects([&] {missing->create_partitioning({x,y});},"no clustering position");
    auto single=c::SinglePartitionShuffleSpec::instance();check(!single->can_create_partitioning() && dynamic_cast<const c::SinglePartition *>(single->create_partitioning({}).operator->()),"Single spec canCreate=false but explicit factory still returns Single");
    auto range=planning_node<c::RangeShuffleSpec>(10,make_clustered({a,b})),range_one=planning_node<c::RangeShuffleSpec>(1,make_clustered({a,b}));
    check(!range->is_compatible_with(*range) && !range->is_compatible_with(*single) && range_one->is_compatible_with(*single) && single->is_compatible_with(*range_one),"independent range samples are not compatible, including identical metadata");
    rejects([&] {range->create_partitioning({a,b});},"unsupported");
    auto merged1=planning_node<c::CoalescedHashShuffleSpec>(left,std::vector<c::CoalescedBoundary>{{0,5},{5,10}});
    auto merged2=planning_node<c::CoalescedHashShuffleSpec>(right,std::vector<c::CoalescedBoundary>{{0,5},{5,10}});
    auto changed=planning_node<c::CoalescedHashShuffleSpec>(right,std::vector<c::CoalescedBoundary>{{0,4},{4,10}});
    check(merged1->is_compatible_with(*merged2) && !merged1->is_compatible_with(*changed) && !merged1->can_create_partitioning(),"coalesced compatibility needs identical boundaries and compatible parents");
    auto collection=make_collection({planning_node<c::RangeShuffleSpec>(10,make_clustered({a,b})),right});
    check(left->is_compatible_with(*collection) && collection->is_compatible_with(*left) && !collection->can_create_partitioning(),"collection compatibility is any member while canCreate is every member");
    auto create_first=make_collection({left,planning_node<c::RangeShuffleSpec>(10,make_clustered({a,b}))});
    check(dynamic_cast<const c::HashPartitioning *>(create_first->create_partitioning({x,y,z}).operator->()),"source factory uses first candidate after count check, independent of all-members canCreate");
    auto empty=make_collection({});check(!empty->is_compatible_with(*left) && empty->can_create_partitioning(),"empty spec collection retains exists=false / forall=true semantics");
    rejects([&] {empty->num_partitions();},"non-empty");rejects([&] {empty->create_partitioning({a});},"same number");
    auto mismatch=make_collection({single,left});check(mismatch->num_partitions()==1,"spec collection numPartitions reads first, unlike its stricter factory");rejects([&] {mismatch->create_partitioning({a,b});},"same number");

}
void concurrent_positions(){
    lemo::execution::PlanningHeapHost host;
    lemo::execution::PlanningRoot<const c::HashShuffleSpec> fresh;
    host.invoke([&](c::PlanningOwnerAccess &access){auto a=attr("a"),b=attr("b");fresh=access.export_root(make_spec(make_hash({a,b},10),make_clustered({a,b,b})));});
    std::vector<std::future<void>> readers;
    readers.reserve(4);
    for(int i=0;i<4;++i)readers.push_back(std::async(std::launch::async,[&]{for(int j=0;j<100;++j)check(host.invoke([&](c::PlanningOwnerAccess &access){return access.borrow(fresh)->hash_key_positions()==c::HashShuffleSpec::KeyPositions({{0},{1,2}});}),"lazy key positions concurrent publication");}));
    for(auto &reader:readers)reader.get();
    fresh.reset();host.collect();host.close();
}

}

TEST(CatalystPartitioning, MissingConstructionInputsRejectBeforeMetadataPublication) {
    lemo::test::physical::owner_run([] {
        const auto a = attr("a");
        const auto hash = make_hash({a}, 2);
        const auto clustered = make_clustered({a});
        EXPECT_THROW(make_spec({}, clustered), std::invalid_argument);
        EXPECT_THROW(make_spec(hash, {}), std::invalid_argument);
        EXPECT_THROW(planning_node<c::CoalescedHashShuffleSpec>(c::ShuffleSpecPtr{},
                     std::vector<c::CoalescedBoundary>{}), std::invalid_argument);
        EXPECT_THROW(make_collection({c::ShuffleSpecPtr{}}), std::invalid_argument);
        EXPECT_THROW(make_partitionings({c::PartitioningPtr{}}), std::invalid_argument);
        EXPECT_THROW(make_hash({c::Expression::Ptr{}}, 2), std::invalid_argument);
        EXPECT_THROW(make_clustered({c::Expression::Ptr{}}), std::invalid_argument);
        EXPECT_THROW(planning_node<c::RangePartitioning>(c::SortOrder::Ordering{c::PlanningBorrow<const c::SortOrder>{}}, 2),
                     std::invalid_argument);
        EXPECT_EQ(make_spec(hash, clustered)->num_partitions(), 2);
        EXPECT_EQ(make_partitionings({hash})->num_partitions(), 2);
    });
}

TEST(CatalystPartitioning, Distributions) {
    lemo::test::physical::owner_run([] { distributions(); });
}

TEST(CatalystPartitioning, RangesAndCollections) {
    lemo::test::physical::owner_run([] { ranges_and_collections(); });
}

TEST(CatalystPartitioning, ShuffleSpecs) {
    lemo::test::physical::owner_run([] { shuffle_specs(); });
}

TEST(CatalystPartitioning, ConcurrentPositions) {
    concurrent_positions();
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
