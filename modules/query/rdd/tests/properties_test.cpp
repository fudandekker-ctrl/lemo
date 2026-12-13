#include "gtest_runner.hpp"
#include "context_fixture.hpp"
#include "lemo/rdd/rdd.hpp"
#include "lemo/rdd/shuffle_dependency.hpp"
#include <iostream>
#include <thread>
#include <atomic>
#include <condition_variable>
#include <functional>
namespace {
namespace r=lemo::rdd;
using Level=r::DeterministicLevel;
void check(bool value,const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void fails(F action,const std::string &text) {
    try { action(); } catch (const std::exception &e) { if (std::string(e.what()).find(text)!=std::string::npos) return;throw; }
    throw std::runtime_error("expected metadata failure");
}
class Context final : public lemo::test::RDDProvenanceContext {
public:
    int32_t new_rdd_id() override { return next.fetch_add(1); }
private:
    std::atomic<int32_t> next{0};
};
class Node : public r::RDD<int> {
public:
    Node(std::shared_ptr<Context> context,Dependencies deps={}) : RDD(std::move(context),std::move(deps)) {}
    IteratorPtr compute(const r::Partition &,lemo::TaskContext &) const override { throw std::logic_error("metadata-only fixture cannot compute values"); }
    r::Partitioner::Ptr partitioning;
    r::Partitioner::Ptr partitioner() const override { ++partitioner_reads;if (fail_partitioner) throw std::runtime_error("partitioner failure");return partitioning; }
    mutable int partitioner_reads=0;
    bool fail_partitioner=false,forced=false,barrier=false;
    Level forced_level=Level::DETERMINATE;
    mutable int level_reads=0,barrier_reads=0,fail_level=0,fail_barrier=0;
    std::function<void()> on_evaluate;
    void attach(std::shared_ptr<r::RDDCheckpointData<int>> checkpoint) { set_checkpoint_data(std::move(checkpoint)); }
protected:
    Partitions get_partitions() const override { return {}; }
    Level get_output_deterministic_level() const override {
        ++level_reads;if (fail_level>0) { --fail_level;throw std::runtime_error("level failure"); }
        if (on_evaluate) on_evaluate();
        return forced?forced_level:r::RDD<int>::get_output_deterministic_level();
    }
    bool get_is_barrier() const override {
        ++barrier_reads;if (fail_barrier>0) { --fail_barrier;throw std::runtime_error("barrier failure"); }
        if (on_evaluate) on_evaluate();
        return barrier || r::RDD<int>::get_is_barrier();
    }
};
class Recovery final : public r::CheckpointRDD<int> {
public:
    explicit Recovery(std::shared_ptr<Context> context) : CheckpointRDD(std::move(context)) {}
    IteratorPtr compute(const r::Partition &,lemo::TaskContext &) const override { throw std::logic_error("metadata checkpoint fixture has no data backend"); }
protected:
    Partitions get_partitions() const override { return {}; }
};
class Checkpoint final : public r::RDDCheckpointData<int> {
public:
    Checkpoint(const std::shared_ptr<Node> &node,std::shared_ptr<Recovery> result) : RDDCheckpointData(node),result_(std::move(result)) {}
protected:
    std::shared_ptr<r::CheckpointRDD<int>> do_checkpoint() override { return result_; }
private:
    const std::shared_ptr<Recovery> result_;
};
class ByValue final : public r::Partitioner {
public:
    explicit ByValue(int value) : value(value) {}
    int value;
    int32_t num_partitions() const override { return value; }
    int32_t get_partition(const Key &) const override { throw std::logic_error("metadata test does not route rows"); }
    bool equals(const r::Partitioner &other) const override { auto p=dynamic_cast<const ByValue *>(&other);return p && p->value==value; }
};
class Edge : public r::Dependency<int> {
public:
    explicit Edge(std::shared_ptr<Node> parent) : parent(std::move(parent)) {}
    std::shared_ptr<Node> parent;
    std::shared_ptr<r::RDD<int>> rdd() const override { return parent; }
};
// A read-side ShuffleDependencyNode control double. It never registers a
// shuffle or fabricates opaque Ordering/Aggregator/serializer objects or IO.
class Shuffle final : public Edge, public r::ShuffleDependencyNode {
public:
    Shuffle(std::shared_ptr<Node> parent,r::Partitioner::Ptr target,bool order=false,bool aggregate=false)
        : Edge(std::move(parent)),target(std::move(target)),order(order),aggregate(aggregate) {}
    r::Partitioner::Ptr target;
    bool order,aggregate,fail_target=false;
    mutable int target_reads=0,order_reads=0,aggregate_reads=0;
    MergerLocations locations;
    std::shared_ptr<r::RDDNode> shuffle_rdd() const override { return parent; }
    int32_t shuffle_id() const override { return 1; }
    r::Partitioner::Ptr partitioner() const override { ++target_reads;if (fail_target) throw std::runtime_error("target failure");return target; }
    bool has_key_ordering() const override { ++order_reads;return order; }
    bool has_aggregator() const override { ++aggregate_reads;return aggregate; }
    bool map_side_combine() const override { return false; }
    bool shuffle_merge_allowed() const override { return false; }
    bool shuffle_merge_finalized() const override { return true; }
    const MergerLocations &get_merger_locs() const override { return locations; }
    void set_merger_locs(MergerLocations value) override { locations=std::move(value); }
    std::shared_ptr<lemo::shuffle::ShuffleHandle> shuffle_handle() const override { throw std::logic_error("no registered shuffle in metadata fixture"); }
    std::shared_ptr<lemo::serializer::Serializer> serializer() const override { throw std::logic_error("no IO"); }
    std::shared_ptr<lemo::shuffle::ShuffleWriteProcessor> shuffle_writer_processor() const override { throw std::logic_error("no IO"); }
};
std::shared_ptr<Node> forced(const std::shared_ptr<Context> &context,Level level) {
    auto node=std::make_shared<Node>(context);node->forced=true;node->forced_level=level;return node;
}
void propagation() {
    auto context=std::make_shared<Context>();auto root=std::make_shared<Node>(context);
    check(root->output_deterministic_level()==Level::DETERMINATE && !root->is_barrier(),"source root defaults");
    for (const auto level:{Level::DETERMINATE,Level::UNORDERED,Level::INDETERMINATE}) {
        auto parent=forced(context,level);auto child=std::make_shared<Node>(context,r::RDDNode::Dependencies{std::make_shared<r::OneToOneDependency<int>>(parent)});
        check(child->output_deterministic_level()==level,"narrow edge preserves all three source levels");
        auto other=std::make_shared<Node>(context,r::RDDNode::Dependencies{std::make_shared<Edge>(parent)});
        check(other->output_deterministic_level()==level,"source default case also covers non-shuffle, non-NarrowDependency edges");
    }
    auto det=forced(context,Level::DETERMINATE),unord=forced(context,Level::UNORDERED),ind=forced(context,Level::INDETERMINATE);
    auto all=std::make_shared<Node>(context,r::RDDNode::Dependencies{std::make_shared<Edge>(det),std::make_shared<Edge>(ind),std::make_shared<Edge>(unord)});
    check(all->output_deterministic_level()==Level::INDETERMINATE,"dependency candidates choose greatest source enum ID");
    constexpr Level shuffle_oracle[3][4]={
        {Level::UNORDERED,Level::UNORDERED,Level::UNORDERED,Level::DETERMINATE},
        {Level::UNORDERED,Level::UNORDERED,Level::UNORDERED,Level::DETERMINATE},
        {Level::INDETERMINATE,Level::INDETERMINATE,Level::INDETERMINATE,Level::INDETERMINATE}
    };
    for (const auto input:{Level::DETERMINATE,Level::UNORDERED,Level::INDETERMINATE}) for (bool order:{false,true}) for (bool agg:{false,true}) {
        auto parent=forced(context,input);auto edge=std::make_shared<Shuffle>(parent,std::make_shared<ByValue>(4),order,agg);
        auto child=std::make_shared<Node>(context,r::RDDNode::Dependencies{edge});
        check(child->output_deterministic_level()==shuffle_oracle[int(input)][(order?2:0)+(agg?1:0)],"real-shuffle candidate follows source parent/order/aggregate rules");
        check(edge->target_reads==0,"parent partitioner None short-circuits unused target getter");
        if (input==Level::INDETERMINATE) check(edge->order_reads==0 && edge->aggregate_reads==0,"indeterminate input bypasses ordering/aggregate getters");
        else if (!order) check(edge->aggregate_reads==0,"ordering false short-circuits aggregator getter");
    }
    auto parent=forced(context,Level::UNORDERED);parent->partitioning=std::make_shared<ByValue>(4);
    auto edge=std::make_shared<Shuffle>(parent,std::make_shared<ByValue>(4),true,true);
    auto same=std::make_shared<Node>(context,r::RDDNode::Dependencies{edge});
    check(same->output_deterministic_level()==Level::UNORDERED && edge->order_reads==0 && edge->aggregate_reads==0,"equal partitioners by value elide shuffle candidate and preserve parent level");
    parent=forced(context,Level::DETERMINATE);parent->partitioning=std::make_shared<ByValue>(3);
    edge=std::make_shared<Shuffle>(parent,std::make_shared<ByValue>(4));
    auto changed=std::make_shared<Node>(context,r::RDDNode::Dependencies{edge});
    check(changed->output_deterministic_level()==Level::UNORDERED,"different partitioners retain shuffle unorderedness");
}
void barriers_and_laziness() {
    auto context=std::make_shared<Context>();auto root=std::make_shared<Node>(context);root->barrier=true;
    auto child=std::make_shared<Node>(context,r::RDDNode::Dependencies{std::make_shared<r::OneToOneDependency<int>>(root)});
    check(child->is_barrier(),"source barrier propagates through a narrow chain");
    auto wide=std::make_shared<Node>(context,r::RDDNode::Dependencies{std::make_shared<Edge>(root)});check(wide->is_barrier(),"all nonshuffle edges participate in source barrier propagation");
    root->partitioning=std::make_shared<ByValue>(4);auto edge=std::make_shared<Shuffle>(root,std::make_shared<ByValue>(4));
    auto shuffled=std::make_shared<Node>(context,r::RDDNode::Dependencies{edge});
    check(!shuffled->is_barrier() && edge->target_reads==0,"shuffle type cuts barrier even if its partitioner would match");
    auto lazy=std::make_shared<Node>(context);lazy->fail_level=1;lazy->fail_barrier=1;
    fails([&] { lazy->output_deterministic_level(); },"level failure");fails([&] { lazy->is_barrier(); },"barrier failure");
    check(lazy->output_deterministic_level()==Level::DETERMINATE && !lazy->is_barrier() && lazy->level_reads==2 && lazy->barrier_reads==2,"failed lazy evaluations retry and publish only successful results");
    lazy->forced=true;lazy->forced_level=Level::INDETERMINATE;lazy->barrier=true;
    check(lazy->output_deterministic_level()==Level::DETERMINATE && !lazy->is_barrier() && lazy->level_reads==2 && lazy->barrier_reads==2,"successful source lazy metadata remains cached including false/zero values");
    auto parallel=std::make_shared<Node>(context);std::vector<std::thread> threads;
    for (int i=0;i<12;++i) threads.emplace_back([parallel] { check(parallel->output_deterministic_level()==Level::DETERMINATE && !parallel->is_barrier(),"concurrent source metadata"); });
    for (auto &thread:threads) thread.join();check(parallel->level_reads==1 && parallel->barrier_reads==1,"one successful evaluation per lazy field under concurrent access");
}
void failures() {
    auto context=std::make_shared<Context>();auto parent=forced(context,Level::DETERMINATE);parent->partitioning=std::make_shared<ByValue>(1);parent->fail_partitioner=true;
    auto edge=std::make_shared<Shuffle>(parent,std::make_shared<ByValue>(2));auto child=std::make_shared<Node>(context,r::RDDNode::Dependencies{edge});
    fails([&] { child->output_deterministic_level(); },"partitioner failure");check(parent->level_reads==0,"source partitioner guard evaluated before parent level");
    parent->fail_partitioner=false;edge->fail_target=true;fails([&] { child->output_deterministic_level(); },"target failure");check(parent->level_reads==0,"target error also precedes level evaluation");
    edge->fail_target=false;check(child->output_deterministic_level()==Level::UNORDERED,"failed child classification did not cache a default level");
    auto ind=forced(context,Level::INDETERMINATE),failing=forced(context,Level::DETERMINATE);failing->fail_level=1;
    auto all=std::make_shared<Node>(context,r::RDDNode::Dependencies{std::make_shared<Edge>(ind),std::make_shared<Edge>(failing)});
    fails([&] { all->output_deterministic_level(); },"level failure");
    check(all->output_deterministic_level()==Level::INDETERMINATE && failing->level_reads==2,"source map evaluates later candidates even after indeterminate and does not hide failure");
}
void checkpoint_lock_order() {
    for (bool barrier:{false,true}) {
        auto context=std::make_shared<Context>();auto node=std::make_shared<Node>(context);
        auto data=std::make_shared<Checkpoint>(node,std::make_shared<Recovery>(context));node->attach(data);
        std::mutex gate;std::condition_variable changed;bool entered=false,release=false;
        node->on_evaluate=[&] {
            std::unique_lock<std::mutex> lock(gate);entered=true;changed.notify_all();changed.wait(lock,[&] { return release; });
        };
        std::exception_ptr error;bool observed=false;
        std::thread reader([&] {
            try { observed=barrier?!node->is_barrier():node->output_deterministic_level()==Level::DETERMINATE; }
            catch (...) { error=std::current_exception(); }
        });
        struct Join {
            std::mutex &gate;std::condition_variable &changed;bool &release;std::thread &reader;
            ~Join() { { std::lock_guard<std::mutex> lock(gate);release=true; }changed.notify_all();if (reader.joinable()) reader.join(); }
        } join{gate,changed,release,reader};
        { std::unique_lock<std::mutex> lock(gate);changed.wait(lock,[&] { return entered; }); }
        // Must finish while evaluation is deliberately paused. Reusing the
        // RDD state lock here deadlocks checkpoint publication; a separate lazy
        // monitor preserves the source Scala-lazy vs stateLock separation.
        data->checkpoint();check(data->is_checkpointed() && node->is_checkpointed_and_materialized(),"checkpoint publishes while lazy qualification is paused");
        { std::lock_guard<std::mutex> lock(gate);release=true; }changed.notify_all();reader.join();
        if (error) std::rethrow_exception(error);check(observed,"qualification resumes against the published checkpoint dependency");
    }
    auto context=std::make_shared<Context>();auto node=forced(context,Level::INDETERMINATE);
    check(node->output_deterministic_level()==Level::INDETERMINATE,"initial custom nonreliable checkpoint source");
    auto data=std::make_shared<Checkpoint>(node,std::make_shared<Recovery>(context));node->attach(data);data->checkpoint();
    check(node->output_deterministic_level()==Level::INDETERMINATE,"generic checkpoint metadata is not incorrectly promoted as ReliableRDDCheckpointData");
}
} // namespace

TEST(RddProperties, Propagation) {
    propagation();
}

TEST(RddProperties, BarriersAndLaziness) {
    barriers_and_laziness();
}

TEST(RddProperties, Failures) {
    failures();
}

TEST(RddProperties, CheckpointLockOrder) {
    checkpoint_lock_order();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
