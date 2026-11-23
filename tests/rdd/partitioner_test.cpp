#include "context_fixture.hpp"
#include "cspark/rdd/partitioner.hpp"
#include "cspark/rdd/rdd.hpp"
#include "cspark/rdd/shuffle_handle.hpp"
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
namespace r = cspark::rdd;
void check(bool value,const char *message) { if (!value) throw std::runtime_error(message); }
class Context final : public cspark::test::RDDProvenanceContext {
public:
    int32_t new_rdd_id() override { return next_++; }
private:
    int32_t next_ = 0;
};
class DefaultRDD : public r::RDD<int> {
public:
    explicit DefaultRDD(std::shared_ptr<cspark::SparkContext> context) : RDD(std::move(context),{}) {}
    IteratorPtr compute(const r::Partition &,cspark::TaskContext &) const override {
        throw std::logic_error("metadata fixture has no data backend");
    }
protected:
    Partitions get_partitions() const override { return {}; }
};
class PartitionedRDD final : public DefaultRDD {
public:
    PartitionedRDD(std::shared_ptr<cspark::SparkContext> context,r::Partitioner::Ptr partitioner)
        : DefaultRDD(std::move(context)),partitioner_(std::move(partitioner)) {}
    r::Partitioner::Ptr partitioner() const override { return partitioner_; }
private:
    const r::Partitioner::Ptr partitioner_;
};
class Handle final : public cspark::shuffle::ShuffleHandle {
public:
    explicit Handle(int32_t id) : ShuffleHandle(id) {}
};
void run() {
    static_assert(std::is_abstract<r::Partitioner>::value,"source Partitioner stays abstract");
    static_assert(std::is_abstract<cspark::shuffle::ShuffleHandle>::value,"source ShuffleHandle stays abstract");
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
        std::shared_ptr<cspark::shuffle::ShuffleHandle> handle=std::make_shared<Handle>(id);
        check(handle->shuffle_id()==id,"opaque handle preserves source ID without allocating or registering output facts");
    }
}
} // namespace
int main() {
    try { run();std::cout<<"RDD Partitioner and ShuffleHandle source contracts passed\n";return 0; }
    catch (const std::exception &error) { std::cerr<<error.what()<<'\n';return 1; }
}
