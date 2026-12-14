#include "gtest_runner.hpp"
#include "context_fixture.hpp"
#include "lemo/rdd/rdd.hpp"
#include <atomic>
#include <condition_variable>
#include <functional>
#include <iostream>
#include <thread>

namespace {
namespace r = lemo::rdd;
void check(bool b, const char *m) { if (!b) throw std::runtime_error(m); }
template<class F> void rejects(F f, const char *expected) {
    try { f(); }
    catch (const std::exception &error) {
        check(std::string(error.what()).find(expected) != std::string::npos, "unexpected RDD error");
        return;
    }
    throw std::runtime_error("expected RDD failure");
}
template<class T> std::shared_ptr<T> require_ptr(std::shared_ptr<T> value) {
    check(static_cast<bool>(value), "expected RDD snapshot or metadata");
    return value;
}
template<class T> auto first(const std::shared_ptr<T> &snapshot) {
    return require_ptr(require_ptr(snapshot)->at(0));
}
class CheckedThread {
public:
    template<class F> explicit CheckedThread(F action)
        : thread_([this, action = std::move(action)]() mutable {
            try { action(); } catch (...) { failure_ = std::current_exception(); }
        }) {}
    ~CheckedThread() { if (thread_.joinable()) thread_.join(); }
    void join() {
        thread_.join();
        if (failure_) std::rethrow_exception(failure_);
    }
private:
    std::exception_ptr failure_;
    std::thread thread_;
};
class Context final : public lemo::test::RDDProvenanceContext {
public:
    int32_t new_rdd_id() override { return ids++; }
private: std::atomic<int32_t> ids{0};
};
class TaskContext final : public lemo::TaskContextImpl {
public:
    TaskContext() : TaskContextImpl(1,0,0,7,0,2,{},std::make_shared<LocalProperties>(),{},{},1) {}
    std::vector<std::shared_ptr<lemo::metrics::source::Source>> get_metrics_sources(const std::string &) const override { throw std::logic_error("not used"); }
    void register_accumulator(std::shared_ptr<lemo::util::AccumulatorV2Node>) override { throw std::logic_error("not used"); }
};
class Slice final : public r::Partition {
public:
    explicit Slice(int32_t i) : i_(i) {}
    int32_t index() const override { return i_; }
private: const int32_t i_;
};
r::RDDNode::Partitions slices(int count) { r::RDDNode::Partitions result; for (int i = 0; i < count; ++i) result.push_back(std::make_shared<Slice>(i)); return result; }
template<class T> class MetadataRDD final : public r::RDD<T> {
public:
    using Node = r::RDDNode;
    MetadataRDD(std::shared_ptr<Context> context, int count, Node::Dependencies deps = {}) : r::RDD<T>(std::move(context), std::move(deps)), count_(count) {}
    explicit MetadataRDD(std::shared_ptr<MetadataRDD<T>> parent) : r::RDD<T>(std::static_pointer_cast<r::RDD<T>>(std::move(parent))), count_(2) {}
    typename r::RDD<T>::IteratorPtr compute(const r::Partition &split, lemo::TaskContext &context) const override { ++computes;seen_split=&split;seen_context=&context;throw std::logic_error("metadata fixture cannot compute data"); }
    mutable int computes=0;
    mutable const r::Partition *seen_split=nullptr;
    mutable lemo::TaskContext *seen_context=nullptr;
    typename r::RDD<T>::IteratorPtr cached_probe(const r::Partition &split,lemo::TaskContext &context) const { return this->get_or_compute(split,context); }
    void attach(std::shared_ptr<r::RDDCheckpointData<T>> data) { this->set_checkpoint_data(std::move(data)); }
    mutable std::atomic<int> partition_reads{0}, dependency_reads{0}, clears{0}, fail_getter{0}, fail_dependencies{0};
    bool malformed = false;
protected:
    Node::Partitions get_partitions() const override {
        ++partition_reads;
        if (fail_getter.load() > 0) { --fail_getter; throw std::runtime_error("partition fixture failure"); }
        return malformed ? Node::Partitions{std::make_shared<Slice>(7)} : slices(count_);
    }
    Node::DependencySnapshot get_dependencies() const override { ++dependency_reads; if (fail_dependencies.load() > 0) { --fail_dependencies; throw std::runtime_error("dependency fixture failure"); } return r::RDD<T>::get_dependencies(); }
    std::vector<std::string> get_preferred_locations(const r::Partition &) const override { return {"original"}; }
    void clear_dependencies() const override { ++clears; r::RDD<T>::clear_dependencies(); }
private: const int count_;
};
template<class T> class RecoveryRDD final : public r::CheckpointRDD<T> {
public:
    explicit RecoveryRDD(std::shared_ptr<Context> context) : r::CheckpointRDD<T>(std::move(context)) {}
    typename r::RDD<T>::IteratorPtr compute(const r::Partition &split, lemo::TaskContext &context) const override { ++computes;seen_split=&split;seen_context=&context;throw std::logic_error("recovery metadata fixture cannot read data"); }
    mutable int computes=0;
    mutable const r::Partition *seen_split=nullptr;
    mutable lemo::TaskContext *seen_context=nullptr;
protected:
    r::RDDNode::Partitions get_partitions() const override { return slices(2); }
    std::vector<std::string> get_preferred_locations(const r::Partition &) const override { return {"checkpoint"}; }
};
template<class T> class Checkpoint final : public r::RDDCheckpointData<T> {
public:
    Checkpoint(std::shared_ptr<r::RDD<T>> original, std::shared_ptr<r::CheckpointRDD<T>> result)
        : r::RDDCheckpointData<T>(original), result_(std::move(result)) {}
    std::atomic<int> attempts{0};
    bool fail = false;
    std::function<void()> during;
protected:
    std::shared_ptr<r::CheckpointRDD<T>> do_checkpoint() override {
        ++attempts; if (during) during(); if (fail) throw std::runtime_error("checkpoint fixture failure"); return result_;
    }
private: const std::shared_ptr<r::CheckpointRDD<T>> result_;
};
class WideDependency final : public r::Dependency<int> {
public:
    explicit WideDependency(std::shared_ptr<r::RDD<int>> parent) : parent_(std::move(parent)) {}
    std::shared_ptr<r::RDD<int>> rdd() const override { return parent_; }
private: const std::shared_ptr<r::RDD<int>> parent_;
};
// A weak test backedge models the source cycle counterexample without a C++
// fixture ownership leak. Production narrow edges keep their ordinary parents.
class Backedge final : public r::NarrowDependency<int> {
public:
    explicit Backedge(std::shared_ptr<std::weak_ptr<r::RDD<int>>> link) : NarrowDependency({}), link_(std::move(link)) {}
    std::shared_ptr<r::RDD<int>> rdd() const override { return link_->lock(); }
    std::vector<int32_t> get_parents(int32_t index) const override { return {index}; }
private: const std::shared_ptr<std::weak_ptr<r::RDD<int>>> link_;
};
void run() {
    auto context = std::make_shared<Context>();
    auto root = std::make_shared<MetadataRDD<int>>(context, 0);
    check(root->id() == 0 && root->context() == context && &root->set_name("empty") == root.get() && root->name() == "empty", "context-owned RDD identity and name");
    check(root->get_num_partitions() == 0 && require_ptr(root->partitions()) == require_ptr(root->partitions()) && root->partition_reads == 1, "empty partition cache is initialized, never converted to one partition");
    root->set_name(std::nullopt); check(!root->name(), "unset name remains distinct from empty string");
    rejects([&] { std::make_shared<MetadataRDD<int>>(std::shared_ptr<Context>{}, 1); }, "RDD lacks SparkContext");
    auto child = std::make_shared<MetadataRDD<int>>(root);
    check(child->id() == 1 && child->parent<int>(0) == root && require_ptr(child->dependencies())->size() == 1, "source one-parent construction owns same context and real OneToOneDependency");
    check(std::dynamic_pointer_cast<r::OneToOneDependency<int>>(first(child->dependencies())) != nullptr && child->dependency_reads == 1, "typed dependency family remains visible through erased view");
    rejects([&] { child->parent<double>(0); }, "RDD parent element type mismatch");
    auto retried = std::make_shared<MetadataRDD<int>>(context, 2); retried->fail_getter = 1;
    rejects([&] { require_ptr(retried->partitions()); }, "partition fixture failure"); check(retried->get_num_partitions() == 2 && retried->partition_reads == 2, "getPartitions exceptions leave initialization retryable");
    auto dependency_retry = std::make_shared<MetadataRDD<int>>(context, 1); dependency_retry->fail_dependencies = 1;
    rejects([&] { require_ptr(dependency_retry->dependencies()); }, "dependency fixture failure");
    check(require_ptr(dependency_retry->dependencies())->empty() && dependency_retry->dependency_reads == 2, "dependency getter failure is retried and not cached as empty success");
    auto malformed = std::make_shared<MetadataRDD<int>>(context, 1); malformed->malformed = true;
    rejects([&] { require_ptr(malformed->partitions()); }, "RDD partition index differs from position"); check(first(malformed->partitions())->index() == 7 && malformed->partition_reads == 1, "preserve source assignment-before-index-validation behavior");
    auto concurrent = std::make_shared<MetadataRDD<int>>(context, 2); std::vector<std::unique_ptr<CheckedThread>> threads;
    for (int i = 0; i < 12; ++i) threads.push_back(std::make_unique<CheckedThread>([&] { require_ptr(concurrent->partitions()); require_ptr(concurrent->dependencies()); }));
    for (auto &thread : threads) thread->join();
    check(concurrent->partition_reads == 1 && concurrent->dependency_reads == 1, "concurrent metadata initialization shares stable snapshots");
    auto other_context = std::make_shared<Context>(); auto same_id = std::make_shared<MetadataRDD<int>>(other_context, 1);
    auto merge = std::make_shared<MetadataRDD<int>>(context, 2, r::RDDNode::Dependencies{std::make_shared<r::OneToOneDependency<int>>(root), std::make_shared<r::OneToOneDependency<int>>(same_id), std::make_shared<r::OneToOneDependency<int>>(root)});
    check(root->id() == same_id->id() && merge->get_narrow_ancestors().size() == 2, "narrow ancestry uses object identity, not context-local RDD id");
    auto wide = std::make_shared<MetadataRDD<int>>(context, 2, r::RDDNode::Dependencies{std::make_shared<WideDependency>(merge)});
    check(wide->get_narrow_ancestors().empty(), "non-narrow dependency stops narrow ancestry traversal");
    auto link = std::make_shared<std::weak_ptr<r::RDD<int>>>();
    auto cyclic = std::make_shared<MetadataRDD<int>>(context, 1, r::RDDNode::Dependencies{std::make_shared<Backedge>(link)}); *link = cyclic;
    check(cyclic->get_narrow_ancestors().empty(), "source cyclic lineage stops and excludes root itself");
    auto original_parent = std::make_shared<MetadataRDD<int>>(context, 2);
    auto original = std::make_shared<MetadataRDD<int>>(original_parent);
    auto before = require_ptr(original->partitions()); auto original_dependencies = require_ptr(original->dependencies());
    auto recovered = std::make_shared<RecoveryRDD<int>>(context);
    auto data = std::make_shared<Checkpoint<int>>(original, recovered); original->attach(data);
    TaskContext task_context;
    check(require_ptr(original->get_storage_level())->equals(*lemo::storage::StorageLevel::none()),"new RDD starts at source NONE, not an implicit native cache");
    rejects([&] { original->iterator(*first(before),task_context); }, "metadata fixture cannot compute data");
    check(original->computes==1 && recovered->computes==0 && original->seen_split==first(before).get() && original->seen_context==&task_context,"unmaterialized checkpoint selects original compute with exact split/context, propagating failure");
    rejects([&] { original->cached_probe(*first(before),task_context); }, "RDD cached execution requires native BlockManager");
    check(original->computes==1,"missing native cache refuses without bypassing storage into compute");
    check(!data->is_checkpointed() && !data->checkpoint_rdd() && require_ptr(data->get_partitions())->empty(), "unmaterialized checkpoint does not replace original metadata");
    check(original->preferred_locations(*first(before)) == std::vector<std::string>{"original"}, "ordinary locality before checkpoint");
    std::weak_ptr<r::RDD<int>> released = original_parent; original_parent.reset();
    data->checkpoint(); data->checkpoint();
    check(data->is_checkpointed() && data->attempts == 1 && original->is_checkpointed_and_materialized() && original->clears == 1, "successful checkpoint publishes once and invokes lineage truncation");
    check(require_ptr(original->partitions()) == require_ptr(recovered->partitions()) && require_ptr(original->partitions()) != before && original->get_num_partitions() == 2, "source checkpoint partition replacement and width preservation");
    auto after = require_ptr(original->dependencies()); check(after != require_ptr(original->dependencies()) && after->size() == 1 && first(after)->rdd_node() == recovered && std::dynamic_pointer_cast<r::OneToOneDependency<int>>(first(after)), "checkpoint dependencies are fresh singleton real OneToOneDependency");
    check(original->preferred_locations(*first(original->partitions())) == std::vector<std::string>{"checkpoint"}, "checkpoint locality delegates to checkpoint getter");
    check(original->get_narrow_ancestors() == std::vector<r::RDDNode::Ptr>{recovered}, "checkpoint ancestry owns ephemeral dependency snapshot while traversing");
    auto selected_split=require_ptr(require_ptr(original->partitions())->at(1));
    rejects([&] { original->iterator(*selected_split,task_context); }, "recovery metadata fixture cannot read data");
    check(original->computes==1 && recovered->computes==1 && recovered->seen_split==selected_split.get() && recovered->seen_context==&task_context,"materialized checkpoint selects first parent iterator and never recomputes original data");
    check(original->internal_dependencies() == original_dependencies && !released.expired(), "legacy dependency weak view observes retained external snapshot");
    original_dependencies.reset(); check(!original->internal_dependencies() && released.expired(), "truncated lineage releases original parents when consumers release snapshot");
    auto failed = std::make_shared<MetadataRDD<int>>(context, 2); auto failed_data = std::make_shared<Checkpoint<int>>(failed, recovered); failed_data->fail = true; failed->attach(failed_data);
    rejects([&] { failed_data->checkpoint(); }, "checkpoint fixture failure"); failed_data->fail = false; failed_data->checkpoint();
    check(failed_data->attempts == 1 && !failed_data->is_checkpointed() && failed->clears == 0 && failed->get_num_partitions() == 2, "source failed checkpoint remains in-progress without automatic retry or lineage replacement");
    auto parallel = std::make_shared<MetadataRDD<int>>(context, 2); auto parallel_data = std::make_shared<Checkpoint<int>>(parallel, recovered); parallel->attach(parallel_data);
    parallel_data->during = [&] {
        parallel_data->checkpoint();
        CheckedThread observer([&] { check(!parallel->is_checkpointed_and_materialized(), "provider executes outside global checkpoint lock"); });
        observer.join();
    };
    {
        std::vector<std::unique_ptr<CheckedThread>> checkpoint_threads;
        for (int i = 0; i < 8; ++i)
            checkpoint_threads.push_back(std::make_unique<CheckedThread>([&] { parallel_data->checkpoint(); }));
        for (auto &thread : checkpoint_threads) thread->join();
    }
    check(parallel_data->attempts == 1 && parallel_data->is_checkpointed(), "checkpoint gate prevents duplicate/reentrant materialization");
    std::weak_ptr<r::RDD<int>> weak_original = parallel; parallel.reset(); check(weak_original.expired(), "checkpoint metadata backreference does not create a C++ ownership cycle");
    auto expired_owner = std::make_shared<MetadataRDD<int>>(context, 1);
    auto orphan = std::make_shared<Checkpoint<int>>(expired_owner, recovered); expired_owner.reset();
    rejects([&] { orphan->checkpoint(); }, "checkpoint RDD owner expired"); check(orphan->attempts == 0, "expired C++ owner is rejected before materialization");
}
}

TEST(RddCore, MetadataDependencyAndCheckpointLifecycle) {
    run();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
