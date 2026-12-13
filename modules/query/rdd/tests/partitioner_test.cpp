#include "gtest_runner.hpp"
#include "context_fixture.hpp"
#include "lemo/rdd/partitioner.hpp"
#include "lemo/rdd/range_partitioner.hpp"
#include "lemo/rdd/partition_pruning_rdd.hpp"
#include "lemo/rdd/rdd.hpp"
#include "lemo/rdd/shuffle_handle.hpp"
#include <iostream>
#include <limits>
#include <stdexcept>
#include <type_traits>

// Pinned Spark Partitioner.scala:42-45,138-140,163-166;
// RDD.scala:138-139; ShuffleHandle.scala:28.
// Direct tests derive from those implementations; inspected PartitioningSuite
// and ExchangeSuite have broader Hash/Range/Shuffle tests, not direct coverage
// of all these control-only classes. No JVM suites or native routing are run.
namespace {
namespace r = lemo::rdd;
void check(bool value,const char *message) { if (!value) throw std::runtime_error(message); }
class Context final : public lemo::test::RDDProvenanceContext {
public:
    int32_t new_rdd_id() override { return next_++; }
private:
    int32_t next_ = 0;
};
class DefaultRDD : public r::RDD<int> {
public:
    explicit DefaultRDD(std::shared_ptr<lemo::SparkContext> context) : RDD(std::move(context),{}) {}
    IteratorPtr compute(const r::Partition &,lemo::TaskContext &) const override {
        throw std::logic_error("metadata fixture has no data backend");
    }
protected:
    Partitions get_partitions() const override { return {}; }
};
class PartitionedRDD final : public DefaultRDD {
public:
    PartitionedRDD(std::shared_ptr<lemo::SparkContext> context,r::Partitioner::Ptr partitioner)
        : DefaultRDD(std::move(context)),partitioner_(std::move(partitioner)) {}
    r::Partitioner::Ptr partitioner() const override { return partitioner_; }
private:
    const r::Partitioner::Ptr partitioner_;
};
class SourceSplit final : public r::Partition {
public: explicit SourceSplit(int32_t i):index_(i) {} int32_t index() const override{return index_;}
private:int32_t index_;
};
class PruningSource final : public DefaultRDD {
public: using DefaultRDD::DefaultRDD;
protected: Partitions get_partitions() const override {
    return {std::make_shared<SourceSplit>(0),std::make_shared<SourceSplit>(1),std::make_shared<SourceSplit>(2)};
}
};
void partition_pruning() {
    auto source=std::make_shared<PruningSource>(std::make_shared<Context>());
    const auto original=source->partitions();
    auto selected=std::make_shared<r::PartitionPruningRDD<int>>(source,[](int32_t i){return i==2;});
    const auto parts=selected->partitions();
    auto split=std::dynamic_pointer_cast<const r::PartitionPruningRDDPartition>(parts->at(0));
    check(parts->size()==1 && split && split->index()==0 && split->parent_split()==original->at(2),
        "pruning preserves original parent split while numbering selected Tasks densely");
    auto dep=std::dynamic_pointer_cast<r::NarrowDependency<int>>(selected->dependencies()->front());
    check(dep && dep->get_parents(0)==std::vector<int32_t>{2},"pruning dependency maps to the original source index");
    auto sparse=std::make_shared<r::PartitionPruningRDD<int>>(source,[](int32_t i){return i!=1;});
    auto nested=std::make_shared<r::PartitionPruningRDD<int>>(sparse,[](int32_t i){return i==1;});
    const auto sparse_parts=sparse->partitions();
    const auto nested_parts=nested->partitions();
    const auto sparse_dep=std::dynamic_pointer_cast<r::NarrowDependency<int>>(sparse->dependencies()->front());
    const auto nested_dep=std::dynamic_pointer_cast<r::NarrowDependency<int>>(nested->dependencies()->front());
    const auto nested_split=std::dynamic_pointer_cast<const r::PartitionPruningRDDPartition>(nested_parts->at(0));
    check(nested_parts->size()==1 && nested_split && nested_split->index()==0 &&
        nested_split->parent_split()==sparse_parts->at(1) &&
        nested_dep && nested_dep->get_parents(0)==std::vector<int32_t>{1} &&
        sparse_dep && sparse_dep->get_parents(1)==std::vector<int32_t>{2},
        "each sparse pruning dependency maps to its immediate parent partition");
    r::PartitionPruningRDD<int> empty(source,[](int32_t){return false;});
    check(empty.partitions()->empty(),"empty pruning invented a Task");
}
class Handle final : public lemo::shuffle::ShuffleHandle {
public:
    explicit Handle(int32_t id) : ShuffleHandle(id) {}
};
class RangeInput final : public r::RangePartitionerInput<int> {
public:
    int32_t id = 17, partitions = 0, budget = 0;
    bool resampled = false;
    std::vector<Sketch> sketches;
    std::vector<int32_t> selected;
    std::vector<int> resampled_keys;
    double fraction = 0;
    int32_t rdd_id() const override { return id; }
    int32_t num_partitions() const override { return partitions; }
    std::vector<Sketch> sketch(int32_t count) override { budget = count; return sketches; }
    std::vector<int> resample(const std::vector<int32_t> &indices, double rate, int64_t) override {
        resampled = true; selected = indices; fraction = rate; return resampled_keys;
    }
};
void range_partitioner() {
    // Spark PartitioningSuite:119-125 gives the weighted-bound oracle.
    using DoubleRange = r::RangePartitioner<double>;
    check(DoubleRange::determine_bounds({{0.7,2},{0.1,1},{0.4,1},{0.3,1},{0.2,1},{0.5,1},{1.0,3}},3) ==
        std::vector<double>({0.4,0.7}), "Spark weighted Range boundary example");
    check(DoubleRange::determine_bounds({},10).empty(), "empty candidates have no boundaries");
    RangeInput empty;
    r::RangePartitioner<int> zero(0,empty), one(1,empty);
    check(zero.num_partitions()==1 && one.num_partitions()==1 && empty.budget==0,
        "zero/one requested partitions skip sampling and retain one actual partition");
    r::RangePartitioner<int> empty_many(22,empty);
    check(empty_many.num_partitions()==1 && empty.budget==std::numeric_limits<int32_t>::max(),
        "empty RDD sketch has no Tasks and produces one actual reducer");
    RangeInput small;small.partitions=1;small.sketches={{0,3,{1,2,3}}};
    r::RangePartitioner<int> fewer(22,small);
    check(fewer.num_partitions()==3 && fewer.range_bounds()==std::vector<int>({1,2}) && small.budget==1320,
        "Spark actual partition count shrinks when fewer keys than requested partitions");
    RangeInput duplicates;duplicates.partitions=1;duplicates.sketches={{0,6,{7,7,7,7,7,7}}};
    r::RangePartitioner<int> equal(6,duplicates), same(6,duplicates), descending(6,duplicates,false);
    check(equal.range_bounds()==std::vector<int>({7}) && equal.num_partitions()==2,
        "duplicate boundaries are skipped rather than padding requested buckets");
    check(equal.get_partition(6)==0 && equal.get_partition(7)==0 && equal.get_partition(8)==1 &&
        descending.get_partition(6)==1 && descending.get_partition(7)==1 && descending.get_partition(8)==0,
        "Range upper boundary is inclusive and descending reverses partition IDs");
    check(equal.equals(same) && equal.hash_code()==same.hash_code() && !equal.equals(descending),
        "Range identity uses boundaries and direction");
    RangeInput skew;skew.partitions=4;
    skew.sketches={{0,1,{0}},{1,1,{1}},{2,1,{2}},{3,10000,std::vector<int>(45,999)}};
    skew.resampled_keys={100,101,102,103};
    r::RangePartitioner<int> balanced(3,skew);
    check(skew.budget==45 && skew.resampled && skew.selected==std::vector<int32_t>({3}) &&
        std::abs(skew.fraction-60.0/10003)<1e-12 && balanced.range_bounds()==std::vector<int>({101,102}),
        "only imbalanced partitions are resampled; their original samples are discarded");
    for(const auto request : {int32_t(-1),int32_t(2)}) {
        bool rejected=false;
        try { r::RangePartitioner<int> invalid(request,small,true,request==2?0:20); }
        catch(const std::invalid_argument &) { rejected=true; }
        check(rejected,"invalid requested partitions or sample hint is rejected before actions");
    }
}
void run() {
    range_partitioner();
    partition_pruning();
    static_assert(std::is_abstract<r::Partitioner>::value,"source Partitioner stays abstract");
    static_assert(std::is_abstract<lemo::shuffle::ShuffleHandle>::value,"source ShuffleHandle stays abstract");
    r::PartitionIdPassthrough first(8),second(8),zero(0),negative(-3);
    const r::Partitioner &polymorphic = first;
    check(polymorphic.num_partitions()==8 && polymorphic.equals(first) && !polymorphic.equals(second),
        "same count does not turn source identity equality into structural equivalence");
    check(first.hash_code()==polymorphic.hash_code(),"identity hash is consistent for the same object");
    for (const auto id : {int32_t(0),int32_t(7),int32_t(8),int32_t(-1),std::numeric_limits<int32_t>::min(),std::numeric_limits<int32_t>::max()})
        check(first.get_partition(id)==id,"passthrough neither hashes/modulos nor clamps source partition IDs");
    check(zero.num_partitions()==0 && zero.get_partition(int32_t(9))==9 && negative.num_partitions()==-3,
        "source constructor does not invent a positive partition-count guard");
    check(first.get_partition({})==0 && first.get_partition(nullptr)==0,"Scala null-to-Int unboxing retains zero");
    for (const auto &key : {std::any(int64_t(3)),std::any(std::string("3")),std::any(double(3)),std::any(true)}) {
        bool rejected=false;
        try { first.get_partition(key); } catch (const std::bad_any_cast &) { rejected=true; }
        check(rejected,"passthrough requires boxed Int, never implicit numeric/string coercion");
    }
    r::ConstantPartitioner single,other_single;
    check(single.num_partitions()==1 && single.get_partition(std::string("ignored"))==0 && single.get_partition({})==0 &&
        !single.equals(other_single) && !single.equals(first),"explicit constant partitioner ignores key and keeps identity semantics");
    auto context=std::make_shared<Context>();auto plain=std::make_shared<DefaultRDD>(context);
    check(!plain->partitioner() && plain->get_num_partitions()==0,"default RDD has None, not an implicit one-way partitioner");
    auto descriptor=std::make_shared<r::PartitionIdPassthrough>(8);
    std::shared_ptr<r::RDDNode> partitioned=std::make_shared<PartitionedRDD>(context,descriptor);
    check(partitioned->partitioner()==descriptor && partitioned->get_num_partitions()==0,
        "erased RDD view preserves exact descriptor without fabricating computed partition objects");
    for (const auto id : {int32_t(0),int32_t(-1),std::numeric_limits<int32_t>::max()}) {
        std::shared_ptr<lemo::shuffle::ShuffleHandle> handle=std::make_shared<Handle>(id);
        check(handle->shuffle_id()==id,"opaque handle preserves source ID without allocating or registering output facts");
    }
}
} // namespace

TEST(RddPartitioner, PartitionerAndShuffleHandleIdentity) {
    run();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
