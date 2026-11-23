#include "../rdd/context_fixture.hpp"
#include "cspark/spark_task/native_rdd.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/protocol/task.hpp"
#include "cspark/native_planning/fragment.hpp"
#include "cspark/spark_task/range.hpp"
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb.hpp>
#include <atomic>
#include <filesystem>
#include <iostream>
#include <limits>
#include <unistd.h>
namespace {
using namespace cspark;
namespace c=catalyst;
namespace e=execution;
namespace d=duckdb;
void check(bool value,const char *message) { if(!value)throw std::runtime_error(message); }
template<class F> void rejects(F action,const std::string &text) {
    try { action(); } catch(const std::exception &error) {
        check(std::string(error.what()).find(text)!=std::string::npos,"unexpected Range rejection");return;
    }
    throw std::runtime_error("missing Range rejection: "+text);
}
class Host final : public test::RDDProvenanceContext {
public: int32_t new_rdd_id() override { return next_++; }
private: std::atomic<int32_t> next_{0};
};
class Compile final : public NativeRDDCompileSession {
public:
    Compile() : database_(nullptr),connection_(database_) {}
    d::Connection &connection() override { return connection_; }
private: d::DuckDB database_;d::Connection connection_;
};
class Services final : public NativeRDDTaskServices {
public:
    explicit Services(std::filesystem::path root) : root_(std::move(root)),context_(std::make_shared<Host>()) {}
    std::shared_ptr<SparkContext> spark_context() const override { return context_; }
    std::unique_ptr<NativeRDDCompileSession> open_compile_session() const override { return std::make_unique<Compile>(); }
    std::unique_ptr<DuckDBExecutor> create_executor(TaskContext &) const override {
        ++executors;return std::make_unique<DuckDBExecutor>((root_/std::to_string(executors)).string());
    }
    std::unique_ptr<NativeRDDInputLease> open_input_lease(const std::vector<std::string> &,
        std::shared_ptr<DuckDBExecutor>) const override {
        ++leases;throw std::runtime_error("Range attempted a file lease");
    }
    mutable int executors=0,leases=0;
private: const std::filesystem::path root_;const std::shared_ptr<Host> context_;
};
class Context final : public TaskContextImpl {
public:
    explicit Context(int32_t partition=0) : TaskContextImpl(1,0,partition,1,0,1,{},std::make_shared<LocalProperties>(),{},{},1) {}
    std::vector<std::shared_ptr<metrics::source::Source>> get_metrics_sources(const std::string &) const override {
        throw std::logic_error("fixture has no metrics service");
    }
    void register_accumulator(std::shared_ptr<util::AccumulatorV2Node>) override { throw std::logic_error("fixture has no accumulators"); }
};
std::shared_ptr<NativeRangeRDD> make_range(const std::shared_ptr<Services> &services,int64_t start,int64_t end,int64_t step,
        std::optional<int32_t> slices=1,bool streaming=false) {
    auto plan=std::make_shared<e::RangeExec>(std::make_shared<c::Range>(start,end,step,slices,c::Range::get_output_attrs(),streaming),1);
    plan->bind_rdd_backend(std::make_shared<NativeSparkPlanRDDBackend>(services));
    return std::dynamic_pointer_cast<NativeRangeRDD>(plan->execute());
}
void run(const std::shared_ptr<Services> &services,int64_t start,int64_t end,int64_t step,const std::vector<int64_t> &expected) {
    auto rdd=make_range(services,start,end,step);
    check(bool(rdd) && rdd->dependencies()->empty() && rdd->task_inputs().empty(),"Range owns no external RDD inputs");
    const auto parts=rdd->partitions();
    check(parts->size()==1 && std::dynamic_pointer_cast<const NativeRangeRDDPartition>(parts->front()),"Range has its actual single slice");
    check(rdd->range()->output_partitioning()->num_partitions()==1 && !rdd->range()->output_ordering().empty(),"Range retains PP partition/order metadata");
    auto compilation=services->open_compile_session();
    auto native=compile_native_range(compilation->connection(),*rdd->range(),0,
        {d::TableIndex(900),d::TableIndex(901),d::TableIndex(902)});
    auto &get=native->children.at(0)->Cast<d::LogicalGet>();
    check(native_generator_output_nonnull(get,0),"fixed exclusive Range identity did not prove native output");
    get.function.in_out_function=nullptr;
    check(!native_generator_output_nonnull(get,0),"Range name alone supplied a native output proof");
    NativeLogicalPlan forged;forged.root=std::move(native);
    rejects([&]{(void)serialize_native_fragment(compilation->connection(),forged);},"registered source proxies or builtin generator");
    auto checked=compile_native_rdd_region(*rdd);
    check(checked.ports.empty() && checked.source_port==0 && checked.computation->fragment().sources.empty() &&
        checked.computation->fragment().generators,"Range seals an actual inputless generator");
    auto context=std::make_shared<Context>();auto iterator=rdd->iterator(*parts->front(),*context);
    std::vector<int64_t> actual;
    while(iterator->has_next()) {
        auto chunk=iterator->next();
        for(d::idx_t row=0;row<chunk->size();++row)actual.push_back(chunk->GetValue(0,row).GetValue<int64_t>());
    }
    check(actual==expected,"Range native values/order differ");context->mark_task_completed();iterator.reset();
    auto wrong=std::make_shared<Context>(1);
    rejects([&]{rdd->compute(*parts->front(),*wrong);},"foreign partition/TaskContext");wrong->mark_task_completed();
    auto foreign=std::make_shared<Context>();NativeRangeRDDPartition unowned;
    rejects([&]{rdd->compute(unowned,*foreign);},"foreign partition/TaskContext");foreign->mark_task_completed();
    auto cancelled=std::make_shared<Context>();cancelled->mark_interrupted("Range fixture cancellation");
    const int before=services->executors;
    rejects([&]{rdd->compute(*parts->front(),*cancelled);},"Range fixture cancellation");
    check(before==services->executors,"pre-cancelled Range opened an executor");cancelled->mark_task_completed();
}
}
int main() {
    auto pattern=(std::filesystem::temp_directory_path()/"cspark-native-range-rdd-XXXXXX").string();
    if(!mkdtemp(pattern.data()))return 1;
    try {
        auto services=std::make_shared<Services>(pattern);
        run(services,-3,-8,-2,{-3,-5,-7});run(services,-8,-4,2,{-8,-6});
        const auto low=std::numeric_limits<int64_t>::min(),high=std::numeric_limits<int64_t>::max();
        run(services,high-2,high,3,{high-2});run(services,low+2,low,-3,{low+2});
        run(services,low,high,high,{low,-1,high-1});run(services,high,low,low,{high,-1});
        rejects([&]{make_range(services,0,3,1,2);},"explicit numSlices=1");
        rejects([&]{make_range(services,0,3,1,std::nullopt);},"explicit numSlices=1");
        rejects([&]{make_range(services,0,0,1);},"empty/zero-partition");
        rejects([&]{make_range(services,0,3,1,1,true);},"batch leaf");
        rejects([&]{make_range(services,0,3,1,0);},"explicit numSlices=1");
        check(services->leases==0,"Range requested a file lease");
        services.reset();std::filesystem::remove_all(pattern);return 0;
    } catch(const std::exception &error) {
        std::cerr<<error.what()<<"; fixture retained: "<<pattern<<'\n';return 1;
    }
}
