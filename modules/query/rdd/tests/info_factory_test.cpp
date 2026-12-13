#include "gtest_runner.hpp"
#include "context_fixture.hpp"
#include "lemo/rdd/rdd.hpp"
#include "lemo/rdd/rdd_info.hpp"
#include "lemo/rdd/dependency.hpp"
#include <iostream>
namespace {
namespace r = lemo::rdd;
using lemo::util::CallSite;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F f, const std::string &part) {
    try { f(); } catch (const std::exception &error) { if (std::string(error.what()).find(part) != std::string::npos) return;throw; }
    throw std::runtime_error("expected metadata refusal");
}
class Context final : public lemo::test::RDDProvenanceContext {
public:
    int32_t next = 0;mutable int env_reads = 0;
    int32_t new_rdd_id() override { return next++; }
    std::shared_ptr<lemo::SparkEnv> env() const override { ++env_reads;throw std::logic_error("fromRdd must use current global SparkEnv"); }
    std::shared_ptr<lemo::ContextCleaner> cleaner() const override { return {}; }
    void persist_rdd(const std::shared_ptr<r::RDDNode> &) override {}
};
class Slice final : public r::Partition {
public: explicit Slice(int32_t value) : value_(value) {} int32_t index() const override { return value_; }
private: int32_t value_;
};
class Input final : public r::RDD<int> {
public:
    Input(std::shared_ptr<Context> context, Dependencies deps = {}) : RDD(std::move(context), std::move(deps)) {}
    IteratorPtr compute(const r::Partition &, lemo::TaskContext &) const override { throw std::logic_error("metadata only"); }
    void attach_checkpoint(std::shared_ptr<r::CheckpointDataState> state) { install_checkpoint_data(std::move(state)); }
    bool barrier = false, fail_format = false;
    mutable int partition_reads = 0, format_reads = 0;
    std::exception_ptr partitions_error;
    std::string formatted_class_name() const override {
        ++format_reads;if (fail_format) throw std::logic_error("native class name unavailable");return "Input";
    }
protected:
    Partitions get_partitions() const override {
        ++partition_reads;if (partitions_error) std::rethrow_exception(partitions_error);
        return {std::make_shared<Slice>(0), std::make_shared<Slice>(1)};
    }
    bool get_is_barrier() const override { return barrier; }
    r::DeterministicLevel get_output_deterministic_level() const override { return r::DeterministicLevel::UNORDERED; }
};
class Env : public lemo::SparkEnv {
public:
    bool long_form = false;mutable int reads = 0;std::exception_ptr error;
    bool event_log_callsite_long_form() const override { ++reads;if (error) std::rethrow_exception(error);return long_form; }
    std::shared_ptr<lemo::serializer::Serializer> serializer() const override { throw std::logic_error("unused"); }
    std::shared_ptr<lemo::shuffle::ShuffleManager> shuffle_manager() const override { throw std::logic_error("unused"); }
    std::shared_ptr<lemo::shuffle::ShuffleWriteProcessor> new_shuffle_write_processor() const override { throw std::logic_error("unused"); }
};
void snapshots() {
    lemo::SparkEnv::set({});
    auto context = std::make_shared<Context>();context->set_call_site(CallSite{"created short", "created long"});
    auto parent = std::make_shared<Input>(context);
    auto input = std::make_shared<Input>(context, r::RDDNode::Dependencies{
        std::make_shared<r::OneToOneDependency<int>>(parent), std::make_shared<r::OneToOneDependency<int>>(parent)});
    input->barrier = true;
    context->set_call_site(CallSite{"later short", "later long"});
    check(input->creation_site() == CallSite{"created short", "created long"} && input->get_creation_site() == "created short" && !input->scope(), "source provenance captured during construction, not fromRdd time");
    const auto info = lemo::storage::RDDInfo::from_rdd(*input);
    check(info->id == input->id() && info->name == "Input" && info->num_partitions == 2 &&
        info->parent_ids == std::vector<int32_t>({parent->id(), parent->id()}) && info->is_barrier &&
        info->call_site == "created short" && !info->scope &&
        info->storage_level == lemo::storage::StorageLevel::none() &&
        info->output_deterministic_level == r::DeterministicLevel::UNORDERED,
        "fromRdd full source fields, duplicate parent IDs and absent-env short form");
    check(info->mem_size == 0 && info->disk_size == 0 && info->num_cached_partitions == 0 && !info->is_cached(), "fromRdd does not fabricate observed cache bytes");
    auto env = std::make_shared<Env>();env->long_form = true;lemo::SparkEnv::set(env);
    input->set_name("");input->fail_format = true;input->persist(lemo::storage::StorageLevel::memory_only());
    const auto current = lemo::storage::RDDInfo::from_rdd(*input);
    check(current->name.empty() && current->call_site == "created long" &&
        current->storage_level == lemo::storage::StorageLevel::memory_only() && input->format_reads == 1 && context->env_reads == 0,
        "factory observes current global config/name/storage; explicit empty name bypasses class formatter");
    env->long_form = false;
    check(lemo::storage::RDDInfo::from_rdd(*input)->call_site == "created short" && env->reads == 2,
        "configuration is read at factory invocation, independently of creation capture");
    check(info->name == "Input" && info->storage_level == lemo::storage::StorageLevel::none(), "earlier info keeps value snapshot");
    std::weak_ptr<lemo::SparkEnv> weak = env;env.reset();
    check(!weak.expired(), "source global environment strongly owns installed instance");
    lemo::SparkEnv::set({});check(weak.expired(), "clearing source slot releases only its ownership");
}
class Recovery final : public r::CheckpointRDD<int> {
public:
    explicit Recovery(std::shared_ptr<Context> context) : CheckpointRDD(std::move(context)) {}
    IteratorPtr compute(const r::Partition &, lemo::TaskContext &) const override { throw std::logic_error("metadata checkpoint only"); }
protected:
    Partitions get_partitions() const override {
        return {std::make_shared<Slice>(0), std::make_shared<Slice>(1), std::make_shared<Slice>(2)};
    }
};
class Checkpoint final : public r::CheckpointDataState {
public:
    Checkpoint(std::shared_ptr<Input> original, std::shared_ptr<Recovery> result)
        : CheckpointDataState(original), result_(std::move(result)) {}
protected:
    r::RDDNode::Ptr do_checkpoint_node() override { return result_; }
private:
    std::shared_ptr<Recovery> result_;
};
void checkpoint_factory() {
    auto context = std::make_shared<Context>();context->set_call_site(CallSite{"original site", "original details"});
    auto input = std::make_shared<Input>(context);input->set_name("checkpointed");
    context->set_call_site(CallSite{"checkpoint site", "checkpoint details"});
    auto recovery = std::make_shared<Recovery>(context);
    auto state = std::make_shared<Checkpoint>(input, recovery);input->attach_checkpoint(state);state->checkpoint();
    {
        auto first = input->dependencies(), second = input->dependencies();
        check(first != second && first->size() == 1 && first->at(0)->rdd_node() == recovery,
            "actual materialized checkpoint returns fresh owned dependency snapshots");
    }
    const auto info = lemo::storage::RDDInfo::from_rdd(*input);
    check(info->parent_ids == std::vector<int32_t>{recovery->id()} && info->num_partitions == 3 &&
        info->id == input->id() && info->call_site == "original site" && input->partition_reads == 0,
        "checkpoint factory safely traverses its fresh snapshot and observes redirected domain with original provenance");
}
void failure_boundaries() {
    auto context = std::make_shared<Context>();auto input = std::make_shared<Input>(context);
    input->set_name("named");auto env = std::make_shared<Env>();env->error = std::make_exception_ptr(std::runtime_error("config failure"));lemo::SparkEnv::set(env);
    std::exception_ptr caught;try { lemo::storage::RDDInfo::from_rdd(*input); } catch (...) { caught = std::current_exception(); }
    check(caught == env->error && input->partition_reads == 0, "config fails before partition access, without empty metadata fallback");
    env->error = {};input->partitions_error = std::make_exception_ptr(std::runtime_error("partitions failure"));
    try { lemo::storage::RDDInfo::from_rdd(*input); } catch (...) { caught = std::current_exception(); }
    check(caught == input->partitions_error, "partition error identity propagates");
    lemo::SparkEnv::set({});
    context->set_local_property(lemo::SparkContext::RDD_SCOPE_KEY, "");
    const auto before = context->next;
    rejects([&] { std::make_shared<Input>(context); }, "JSON mapping is not connected");
    check(context->next == before + 1, "present empty scope is parsed and rejected during construction after ID allocation");
    context->set_local_property(lemo::SparkContext::RDD_SCOPE_KEY, std::nullopt);context->clear_call_site();
    rejects([&] { std::make_shared<Input>(context); }, "native call-site capture is not connected");
}
}

static int run_contract() {
    const auto original = lemo::SparkEnv::get();
    try { snapshots();checkpoint_factory();failure_boundaries();lemo::SparkEnv::set(original);std::cout << "RDDInfo source factory contracts passed\n";return 0; }
    catch (const std::exception &error) { lemo::SparkEnv::set(original);std::cerr << error.what() << '\n';return 1; }
    return 0;
}

TEST(RddInfoFactory, RddInfoSnapshotsAndCheckpointFactory) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
