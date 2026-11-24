#include "cspark/execution/sql_execution_rdd.hpp"
#include "cspark/execution/sql_execution.hpp"
#include "cspark/task_backend/native_iterator.hpp"
#include "cspark/rdd/partitioner.hpp"
#include <duckdb/parser/parser.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/main/client_context.hpp>
#include <filesystem>
#include <unistd.h>
#include <iostream>
#include <thread>
namespace {
namespace d = duckdb;
namespace e = cspark::execution;
using cspark::sql::internal::SQLConf;
using RDD = e::SQLExecutionRDD::BatchRDD;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const char *text) {
    try { action(); } catch (const std::exception &error) { if (std::string(error.what()).find(text) != std::string::npos) return; throw; }
    throw std::runtime_error(std::string("missing rejection: ") + text);
}
struct Directory {
    std::filesystem::path path;
    Directory() { auto pattern = (std::filesystem::temp_directory_path()/"cspark-sql-rdd-XXXXXX").string(); auto *value = mkdtemp(pattern.data()); if (!value) throw std::runtime_error("private native fixture directory"); path = value; }
    ~Directory() { std::error_code error; std::filesystem::remove_all(path, error); }
};
class Context final : public cspark::SparkContext {
public:
    std::atomic<int32_t> next{0};
    std::shared_ptr<LocalProperties> properties = std::make_shared<LocalProperties>();
    int32_t new_rdd_id() override { return next++; }
    std::shared_ptr<LocalProperties> get_local_properties() const override { return properties; }
protected:
    cspark::util::CallSite capture_call_site() const override { return {"RDD contract fixture", "RDD contract fixture"}; }
};
class Part final : public cspark::rdd::Partition {
public: explicit Part(int32_t value) : value_(value) {} int32_t index() const override { return value_; }
private: int32_t value_;
};
std::shared_ptr<cspark::TaskContextImpl> task(int32_t partition = 0) {
    return std::make_shared<cspark::TaskContextImpl>(1, 0, partition, partition, 0, 2, nullptr,
        std::make_shared<cspark::LocalProperties>(), nullptr, nullptr, 1);
}
d::unique_ptr<d::LogicalOperator> bind_native_plan(d::Connection &connection, const std::string &sql) {
    // Task fixture only. Production provides a complete native Task tree.
    d::Parser parser(*connection.context); parser.ParseQuery(sql);
    d::unique_ptr<d::LogicalOperator> result;
    connection.context->RunFunctionInTransaction([&] { auto binder = d::Binder::CreateBinder(*connection.context); auto bound = binder->Bind(*parser.statements.at(0)); result = std::move(bound.plan); });
    return result;
}
class NativeParent final : public RDD {
public:
    NativeParent(std::shared_ptr<Context> context, std::shared_ptr<cspark::DuckDBExecutor> engine)
        : RDD(std::move(context), {}), engine_(std::move(engine)) {}
    mutable std::mutex mutex;
    mutable std::vector<SQLConf::Ptr> observed;
    mutable std::vector<std::string> values;
    mutable std::weak_ptr<cspark::task_backend::NativeTaskIterator> latest;
    std::exception_ptr failure;
    std::shared_ptr<const cspark::rdd::Partitioner> partitioning = std::make_shared<cspark::rdd::PartitionIdPassthrough>(2);
    std::shared_ptr<const cspark::rdd::Partitioner> partitioner() const override { return partitioning; }
    IteratorPtr compute(const cspark::rdd::Partition &split, cspark::TaskContext &context) const override {
        auto active = SQLConf::get();
        {
            std::lock_guard<std::mutex> lock(mutex);
            observed.push_back(active); values.push_back(active->get_conf_string("fixture.key").value());
            if (failure) std::rethrow_exception(failure); // Metadata failure probe, before native compute.
        }
        auto owned = context.weak_from_this().lock();
        const auto start = int64_t(split.index()) * 5000;
        cspark::DuckDBPlan plan{[start](d::Connection &connection) {
            return bind_native_plan(connection, "SELECT i::BIGINT FROM range(" + std::to_string(start) + "," + std::to_string(start + 5000) + ") t(i) ORDER BY i");
        }};
        auto result = cspark::task_backend::NativeTaskIterator::open(engine_, plan, owned);
        latest = result;
        return result;
    }
protected:
    Partitions get_partitions() const override { return {std::make_shared<Part>(0), std::make_shared<Part>(1)}; }
private:
    const std::shared_ptr<cspark::DuckDBExecutor> engine_;
};
// This exact test provider contains only the existing native parent and a
// scalar seal marker. It is not an arbitrary RDD-interface qualification.
struct FixtureCoreAttachment {
    std::shared_ptr<NativeParent> core;
    std::shared_ptr<std::atomic<unsigned>> seals;
};
} // namespace
namespace cspark::catalyst {
template<> struct NativeQualification<::FixtureCoreAttachment> {
    static ::FixtureCoreAttachment prepare(::FixtureCoreAttachment value) { return value; }
    static void validate(const ::FixtureCoreAttachment &value) {
        if (!value.core || !value.seals || value.core->failure)
            throw std::invalid_argument("invalid native fixture core");
    }
};
}
namespace {
class FixturePlanningRDD final : public e::PlanningRDD {
    friend struct cspark::catalyst::NodeFactory<FixturePlanningRDD>;
    using Core = cspark::catalyst::QualifiedNative<FixtureCoreAttachment>;
    using Inputs = std::vector<cppgc::Member<const e::PlanningRDD>>;
    using GCArgs = std::tuple<Core, Inputs>;
    struct Prepared { GCArgs args; };
    static Prepared prepare(e::PlanningOwnerAccess &, std::shared_ptr<NativeParent> core,
            std::shared_ptr<std::atomic<unsigned>> seals) {
        return {GCArgs{cspark::catalyst::qualify_native(FixtureCoreAttachment{std::move(core), std::move(seals)}), Inputs{}}};
    }
public:
    FixturePlanningRDD(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningRDD(access), fields_(std::move(args)) {}
    e::PlanningBorrow<const e::SparkPlan> region() const override { return {}; }
    BatchRDDPtr core() const override { return fields_.get<0>().get().core; }
    cspark::catalyst::PlanningChildrenView<const e::PlanningRDD> inputs() const override {
        return member_view(fields_.get<1>());
    }
    void Trace(cppgc::Visitor *visitor) const override { fields_.Trace(visitor); PlanningRDD::Trace(visitor); }
private:
    void seal_for_execution() const override {
        unsigned empty = 0;
        fields_.get<0>().get().seals->compare_exchange_strong(empty, 1);
    }
    const cspark::catalyst::PlanningFields<Core, Inputs> fields_;
};
void drain(const RDD::IteratorPtr &iterator, int32_t partition) {
    int64_t rows = 0; size_t batches = 0;
    while (iterator->has_next()) {
        auto batch = iterator->next(); ++batches;
        for (d::idx_t row = 0; row < batch->size(); ++row, ++rows)
            check(batch->GetValue(0, row).GetValue<int64_t>() == int64_t(partition) * 5000 + rows, "native batches preserve values and order");
    }
    check(rows == 5000 && batches > 1, "complete native Task produces multiple batches, without wrapper materialization");
}
void planning_view_and_native_export(const Directory &directory) {
    auto context = std::make_shared<Context>();
    auto engine = std::make_shared<cspark::DuckDBExecutor>((directory.path/"planning-view.db").string());
    auto parent = std::make_shared<NativeParent>(context, engine);
    auto seals = std::make_shared<std::atomic<unsigned>>(0);
    SQLConf conf; conf.set_conf_string("fixture.key", "sealed snapshot");
    e::PlanningHeapHost host;
    e::PlanningRoot<const e::PlanningRDD> retained;
    std::shared_ptr<e::SQLExecutionRDD> first, second;
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto input = cspark::catalyst::NodeFactory<FixturePlanningRDD>::make(access, parent, seals);
        auto view = cspark::catalyst::NodeFactory<e::SQLPlanningRDD>::make(access,
            access.cast<const e::PlanningRDD>(input), conf);
        check(*seals == 0 && context->next == 2, "planning views allocate no extra RDD identities or Task computation");
        check(view->inputs().size() == 1 && view->sql_rdd()->core() == parent,
            "planning parent Member corresponds to the original native dependency");
        retained = access.export_root(access.cast<const e::PlanningRDD>(view));
        first = e::export_execution_rdd(access.borrow(retained));
        second = e::export_execution_rdd(access.borrow(retained));
    });
    check(first == second && *seals == 1 && context->next == 2,
        "explicit export seals once and returns the identical SQLExecutionRDD core");
    check(first->sql_rdd == parent && first->first_parent<d::DataChunk>() == parent &&
        *first->partitions() == *parent->partitions(), "export retains actual parent partitions and one-to-one dependency");
    conf.set_conf_string("fixture.key", "later caller mutation");
    retained.reset();
    host.close();
    // Only the native wrapper/core/checked computation escape. A Task remains
    // usable after the entire planning heap has stopped.
    auto local = task();
    cspark::TaskContext::set_task_context(local.get());
    auto iterator = first->iterator(*first->partitions()->front(), *local);
    drain(iterator, 0);
    local->mark_task_completed();
    cspark::TaskContext::unset();
    check(parent->values.back() == "sealed snapshot", "native Task uses the original captured SQLConf after heap shutdown");
}
void native_and_metadata(const Directory &directory) {
    auto context = std::make_shared<Context>();
    auto engine = std::make_shared<cspark::DuckDBExecutor>((directory.path/"data.db").string());
    auto parent = std::make_shared<NativeParent>(context, engine);
    auto driver = std::make_shared<SQLConf>(); driver->set_conf_string("fixture.key", "captured");
    context->properties->set_property("native.job.origin", "constructing Context");
    const auto original_properties=context->properties;
    auto wrapper = std::make_shared<e::SQLExecutionRDD>(parent, *driver);
    const auto captured=wrapper->captured_local_properties();
    check(captured && captured.get()!=original_properties.get() &&
        captured->get_property("native.job.origin")=="constructing Context", "SQL RDD must deeply capture actual Context properties");
    original_properties->set_property("native.job.origin", "mutated original");
    context->properties=std::make_shared<cspark::LocalProperties>();
    context->properties->set_property("native.job.origin", "later caller");
    auto first_job=captured->clone();first_job->set_property("native.job.origin", "first Job mutation");
    const auto second_job=captured->clone();
    check(captured->get_property("native.job.origin")=="constructing Context" &&
        second_job->get_property("native.job.origin")=="constructing Context",
        "later Context/Job properties must not mutate the captured SQL RDD snapshot");
    driver->set_conf_string("fixture.key", "later driver value");
    auto original = parent->partitioning;
    parent->partitioning = std::make_shared<cspark::rdd::PartitionIdPassthrough>(2);
    check(wrapper->partitioner() == original && wrapper->context() == context, "source partitioner val and context identity");
    check(wrapper->dependencies()->size() == 1 && wrapper->first_parent<d::DataChunk>() == parent && wrapper->sql_rdd == parent, "real one-to-one RDD parent, not a new stage");
    auto parts = wrapper->partitions(), originals = parent->partitions();
    check(parts->size() == 2 && parts->at(0) == originals->at(0) && parts->at(1) == originals->at(1), "no gather or coalescing; original partition descriptors retained");
    std::weak_ptr<SQLConf> weak_driver = driver; driver.reset();
    check(weak_driver.expired(), "RDD captures config values, not driver SQLConf ownership");
    for (int mode = 0; mode < 3; ++mode) {
        auto current = task(mode % 2); cspark::TaskContext::set_task_context(current.get());
        current->get_local_properties()->set_property("fixture.key", "task");
        if (!mode) current->get_local_properties()->set_property(e::SQLExecution::EXECUTION_ROOT_ID_KEY, "root-only");
        if (mode) current->get_local_properties()->set_property(e::SQLExecution::EXECUTION_ID_KEY, mode == 1 ? "" : "77");
        auto iterator = wrapper->iterator(*parts->at(mode % 2), *current);
        check(iterator == parent->latest.lock(), "exact native parent iterator returned");
        check(parent->values.back() == (mode ? "task" : "captured"), "absent ID uses creation snapshot; empty and nonempty IDs are tracked");
        check(SQLConf::get()->get_conf_string("fixture.key") == "task", "captured config scope ends at iterator acquisition, before native iteration");
        drain(iterator, mode % 2);
        current->mark_task_completed(); cspark::TaskContext::unset();
    }
    auto current = task(); cspark::TaskContext::set_task_context(current.get());
    current->get_local_properties()->set_property("fixture.key", "task");
    auto outer = std::make_shared<SQLConf>(); outer->set_conf_string("fixture.key", "outer");
    SQLConf::with_existing_conf(outer, [&] {
        auto iterator = wrapper->compute(*parts->at(0), *current);
        check(parent->values.back() == "captured" && SQLConf::get() == outer, "untracked acquisition temporarily overrides and restores outer conf");
        drain(iterator, 0);
    });
    parent->failure = std::make_exception_ptr(std::runtime_error("native parent acquisition failed"));
    SQLConf::with_existing_conf(outer, [&] {
        for (int i = 0; i < 2; ++i) {
            std::exception_ptr error; try { wrapper->compute(*parts->at(0), *current); } catch (...) { error = std::current_exception(); }
            check(error == parent->failure && SQLConf::get() == outer, "parent acquisition failure retains exception identity and restores scope");
        }
        check(parent->observed.back() == parent->observed.front(), "successful executor config is initialized only once");
    });
    parent->failure = {}; auto iterator = wrapper->compute(*parts->at(0), *current);
    current->mark_interrupted("cancel SQL RDD");
    rejects([&] { iterator->has_next(); }, "cancel SQL RDD");
    current->mark_task_completed(); cspark::TaskContext::unset();
    // Avoid retaining task read-only observers after this fixture ends.
    parent->observed.clear();
}
void lazy_retry_and_concurrency(const Directory &directory) {
    auto context = std::make_shared<Context>();
    auto parent = std::make_shared<NativeParent>(context, std::make_shared<cspark::DuckDBExecutor>((directory.path/"retry.db").string()));
    SQLConf driver; driver.set_conf_string("fixture.key", "captured"); driver.set_conf_string("spark.sql.rdd.late-entry", "bad");
    auto wrapper = std::make_shared<e::SQLExecutionRDD>(parent, driver);
    auto entry = SQLConf::build_conf("spark.sql.rdd.late-entry")->int_conf().create_with_default(1);
    auto current = task(); cspark::TaskContext::set_task_context(current.get());
    current->get_local_properties()->set_property("fixture.key", "task");
    current->get_local_properties()->set_property(e::SQLExecution::EXECUTION_ID_KEY, "");
    auto tracked = wrapper->compute(*wrapper->partitions()->at(0), *current); drain(tracked, 0);
    check(parent->values.back() == "task", "tracked Task skips even invalid captured executor config");
    current->get_local_properties()->remove(e::SQLExecution::EXECUTION_ID_KEY);
    const auto before_failure = parent->observed.size();
    rejects([&] { wrapper->compute(*wrapper->partitions()->at(0), *current); }, "should be int");
    check(parent->observed.size() == before_failure && SQLConf::get()->get_conf_string("fixture.key") == "task", "failed lazy initialization reaches no parent and installs no scope");
    SQLConf::unregister(*entry);
    auto iterator = wrapper->compute(*wrapper->partitions()->at(0), *current); drain(iterator, 0);
    current->mark_task_completed(); cspark::TaskContext::unset();
    parent->observed.clear(); parent->values.clear();
    auto concurrent = std::make_shared<e::SQLExecutionRDD>(parent, driver);
    parent->failure = std::make_exception_ptr(std::runtime_error("metadata acquisition probe"));
    std::atomic<int> correct{0};
    std::vector<std::thread> threads;
    for (int i = 0; i < 8; ++i) threads.emplace_back([&] {
        auto local = task(); cspark::TaskContext::set_task_context(local.get());
        std::exception_ptr error;
        try { concurrent->compute(*concurrent->partitions()->at(0), *local); } catch (...) { error = std::current_exception(); }
        if (error == parent->failure && SQLConf::get()->get_all_confs().empty()) ++correct;
        cspark::TaskContext::unset();
    });
    for (auto &thread : threads) thread.join();
    check(correct == 8 && parent->observed.size() == 8, "concurrent metadata probes restore each Task scope");
    for (const auto &conf : parent->observed) check(conf == parent->observed[0], "one ordinary-lazy executor config published to all threads");
}
}
int main() {
    try { Directory directory; planning_view_and_native_export(directory); native_and_metadata(directory); lazy_retry_and_concurrency(directory); }
    catch (const std::exception &error) { cspark::TaskContext::unset(); std::cerr << error.what() << '\n'; return 1; }
    return 0;
}
