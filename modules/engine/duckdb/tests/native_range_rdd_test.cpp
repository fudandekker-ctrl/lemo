#include "gtest_runner.hpp"
#include "native_rdd_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/rdd/native_spark_context.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/protocol/task.hpp"
#include "lemo/execution/limit.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/native_planning/fragment_compilation.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include "lemo/catalyst/expressions/arithmetic.hpp"
#include "lemo/spark_task/range.hpp"
#include "lemo/spark_task/native_rdd_compute.hpp"
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb.hpp>
#include <atomic>
#include <filesystem>
#include <iostream>
#include <limits>
#include <unistd.h>
namespace {
using namespace lemo;
namespace c=catalyst;
namespace e=execution;
namespace d=duckdb;
void check(bool value,const char *message) { if(!value)throw std::runtime_error(message); }
template<class F> void rejects(F action,const std::string &text) {
    try { action(); } catch(const std::exception &error) {
        if (std::string(error.what()).find(text) == std::string::npos)
            throw std::runtime_error("expected Range rejection '" + text + "', got: " + error.what());
        return;
    }
    throw std::runtime_error("missing Range rejection: "+text);
}
class Compile final : public NativeRDDCompileSession {
public:
    Compile() : database_(nullptr),connection_(database_) {}
    d::Connection &connection() override { return connection_; }
private: d::DuckDB database_;d::Connection connection_;
};
class Services final : public NativeRDDTaskServices {
public:
    static std::shared_ptr<Services> create(std::filesystem::path root) {
        auto value = std::shared_ptr<Services>(new Services(std::move(root))); value->owner_ = value; return value;
    }
    static void validate(const std::shared_ptr<Services> &value) {
        if (!value) throw std::invalid_argument("missing Range services");
        auto owner = value->owner_.lock();
        if (!owner || owner.get()!=value.get() || owner.owner_before(value) || value.owner_before(owner))
            throw std::invalid_argument("foreign Range services control block");
    }
    std::shared_ptr<SparkContext> spark_context() const override { return context_; }
    std::unique_ptr<NativeRDDCompileSession> open_compile_session() const override { ++compilations; compilation_thread=std::this_thread::get_id(); return std::make_unique<Compile>(); }
    std::unique_ptr<DuckDBExecutor> create_executor(TaskContext &) const override {
        ++executors;return std::make_unique<DuckDBExecutor>((root_/std::to_string(executors)).string());
    }
    std::unique_ptr<NativeRDDInputLease> open_input_lease(const std::vector<std::string> &,
        std::shared_ptr<DuckDBExecutor>) const override {
        ++leases;throw std::runtime_error("Range attempted a file lease");
    }
    mutable int executors=0,leases=0,compilations=0;
    mutable std::thread::id compilation_thread;
private:
    explicit Services(std::filesystem::path root)
        : root_(std::move(root)), context_(NativeSparkContext::create_native_safe(
            [] { return util::CallSite{"native Range test", "Range fixture"}; },
            NativeShuffleHostOptions(false, NoExternalDriverRegistration{}, {}))) {}
    const std::filesystem::path root_;
    const std::shared_ptr<NativeSparkContext> context_;
    std::weak_ptr<Services> owner_;
};
} // namespace
namespace lemo::catalyst {
template<> struct NativeQualification<std::shared_ptr<::Services>> {
    static std::shared_ptr<::Services> prepare(std::shared_ptr<::Services> value) { validate(value); return value; }
    static void validate(const std::shared_ptr<::Services> &value) { ::Services::validate(value); }
};
}
namespace {
class Context final : public TaskContextImpl {
public:
    explicit Context(int32_t partition=0) : TaskContextImpl(1,0,partition,1,0,1,{},std::make_shared<LocalProperties>(),{},{},1) {}
    std::vector<std::shared_ptr<metrics::source::Source>> get_metrics_sources(const std::string &) const override {
        throw std::logic_error("fixture has no metrics service");
    }
    void register_accumulator(std::shared_ptr<util::AccumulatorV2Node>) override { throw std::logic_error("fixture has no accumulators"); }
};
e::PlanningBorrow<const NativeRangePlanningRDD> make_range(const std::shared_ptr<Services> &services,int64_t start,int64_t end,int64_t step,
        std::optional<int32_t> slices=1,bool streaming=false,int32_t fallback=1) {
    auto plan=test::native_rdd::make<e::RangeExec>(test::native_rdd::make<c::Range>(start,end,step,slices,c::Range::get_output_attrs(),streaming),fallback);
    plan->bind_rdd_backend(test::native_rdd::backend(services));
    return test::native_rdd::cast<NativeRangePlanningRDD>(plan->execute());
}
void run(e::PlanningHeapHost &heap,const std::shared_ptr<Services> &services,int64_t start,int64_t end,int64_t step,const std::vector<int64_t> &expected) {
    std::shared_ptr<NativeRangeRDD> core;
    heap.invoke([&](e::PlanningOwnerAccess &) {
        auto thread_root=util::ThreadContext::bind_root();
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
        const auto before=services->compilations;
        core=test::native_rdd::export_core<NativeRangeRDD>(rdd);
        check(services->compilations==before+1 && services->compilation_thread==std::this_thread::get_id(),
            "Range direct computation is sealed once on owner");
        test::native_rdd::export_core<NativeRangeRDD>(rdd);
        check(services->compilations==before+1,"repeated Range export recompiled its direct computation");
    });
    heap.collect();
    const auto compiled_count=services->compilations;
    const auto parts=core->partitions();
    auto context=std::make_shared<Context>();auto iterator=core->iterator(*parts->front(),*context);
    std::vector<int64_t> actual;
    while(iterator->has_next()) {
        auto chunk=iterator->next();
        for(d::idx_t row=0;row<chunk->size();++row)actual.push_back(chunk->GetValue(0,row).GetValue<int64_t>());
    }
    check(actual==expected,"Range native values/order differ");context->mark_task_completed();iterator.reset();
    auto wrong=std::make_shared<Context>(1);
    rejects([&]{core->compute(*parts->front(),*wrong);},"foreign partition/TaskContext");wrong->mark_task_completed();
    auto foreign=std::make_shared<Context>();NativeRangeRDDPartition unowned;
    rejects([&]{core->compute(unowned,*foreign);},"foreign partition/TaskContext");foreign->mark_task_completed();
    auto cancelled=std::make_shared<Context>();cancelled->mark_interrupted("Range fixture cancellation");
    const int before=services->executors;
    rejects([&]{core->compute(*parts->front(),*cancelled);},"Range fixture cancellation");
    check(before==services->executors,"pre-cancelled Range opened an executor");cancelled->mark_task_completed();
    check(services->compilations==compiled_count,"Range Task entered planning compilation");
}
void run_partitions(e::PlanningHeapHost &heap,const std::shared_ptr<Services> &services,
        int64_t start,int64_t end,int64_t step,std::optional<int32_t> slices,int32_t fallback,
        const std::vector<std::vector<int64_t>> &expected) {
    std::shared_ptr<NativeRangeRDD> core;
    heap.invoke([&](e::PlanningOwnerAccess &) {
        auto thread_root=util::ThreadContext::bind_root();
        auto rdd=make_range(services,start,end,step,slices,false,fallback);
        check(rdd->get_num_partitions()==int32_t(expected.size()),"Range dropped empty slices or invented empty-range Tasks");
        check(rdd->range()->num_slices()==slices.value_or(fallback),"Range lost query-owned default parallelism");
        check(rdd->range()->output_partitioning()->num_partitions()==int32_t(expected.size()),"Range PP partition count differs");
        if(expected.size()>1) {
            auto compiled=compile_native_rdd_region(*rdd);
            check(compiled.computation->fragment().range_input && native_task_validation_class(compiled.computation->fragment())==85,
                "Range lost shared parameters or Task capability");
            auto session=services->open_compile_session();
            const auto fragment=compiled.computation->fragment();
            rejects([&]{restore_native_task(session->connection(),fragment,{});},"missing or foreign Partition");
            rejects([&]{restore_native_task(session->connection(),fragment,{},{},{},{},uint32_t(expected.size()));},"missing or foreign Partition");
            auto forged = fragment;
            // Preserve direction and nonempty bounds so the payload check is reached.
            forged.range_input->step += step > 0 ? (step == 1 ? 1 : -1) : (step == -1 ? -1 : 1);
            rejects([&]{restore_native_task_plan(session->connection(),forged);},"native parameters");
        }
        core=test::native_rdd::export_core<NativeRangeRDD>(rdd);
    });
    heap.collect();
    const auto compilations=services->compilations;
    const auto parts=core->partitions();
    for(size_t i=0;i<parts->size();++i) {
        check(parts->at(i)->index()==int32_t(i),"Range changed real Partition indices");
        for(int attempt=0;attempt<2;++attempt) {
            auto task=std::make_shared<Context>(int32_t(i));
            auto stream=core->iterator(*parts->at(i),*task);
            std::vector<int64_t> values;
            while(stream->has_next()) {
                auto chunk=stream->next();
                for(d::idx_t row=0;row<chunk->size();++row)values.push_back(chunk->GetValue(0,row).GetValue<int64_t>());
            }
            check(values==expected[i],"Range per-partition values/order or retry differ from Spark");
            task->mark_task_completed();
        }
        auto wrong=std::make_shared<Context>(int32_t((i+1)%parts->size()));
        if(parts->size()>1)rejects([&]{core->compute(*parts->at(i),*wrong);},"TaskContext");
        wrong->mark_task_completed();
    }
    check(services->compilations==compilations && services->leases==0,"Range entered planning or opened a dummy file");
}

void run_region_recipe(e::PlanningHeapHost &heap, const std::shared_ptr<Services> &services) {
    // Spark 4.0.1 RDD.iterator(split, context) / computeOrReadCheckpoint pass
    // the actual split unchanged. RangeExec supplies six original slices,
    // including two empty ones; a fused Region must select that same recipe.
    std::shared_ptr<const TaskComputationBase> checked;
    std::shared_ptr<const NativeRDDSealedCompute> sealed;
    heap.invoke([&](e::PlanningOwnerAccess &) {
        auto thread_root=util::ThreadContext::bind_root();
        auto range=make_range(services,0,4,1,6);
        auto seed=compile_native_rdd_region(*range).computation;
        NativeTaskRegion region;
        region.nodes={{1,seed->fragment(),{},false,0,107}};
        region.outputs={{0,1}};
        checked=make_native_region_base(std::move(region),{}, {seed});
        sealed=NativeRDDSealedCompute::prepare(checked,NativeRDDSealedCompute::Input::None,0,
            checked->fragment().output_schema,6);
        check(sealed->region_recipe_partitions()==6 && sealed->computation()==checked &&
            checked->region()->version==4 && checked->validation_class()==99,
            "direct Region did not retain its shared checked source recipe");
        rejects([&] { NativeRDDSealedCompute::prepare(checked,NativeRDDSealedCompute::Input::None,0,
            checked->fragment().output_schema,5); },"matching source recipe");
        rejects([&] { NativeRDDSealedCompute::prepare(checked,NativeRDDSealedCompute::Input::None,0,
            checked->fragment().output_schema); },"explicit partition-domain attestation");
        rejects([&] { NativeRDDSealedCompute::prepare(seed,NativeRDDSealedCompute::Input::None,0,
            seed->fragment().output_schema,6); },"explicit partition-domain attestation");
        auto multiple=*checked->region();multiple.nodes[0].shared=true;
        multiple.nodes.push_back({2,seed->fragment(),{},false,0,108});
        multiple.outputs={{0,1},{1,2}};
        auto two=make_native_region_base(std::move(multiple),{}, {seed,seed});
        rejects([&] { qualify_native_region_recipe(*two,6,0); },"bounded source recipe domain");
    });
    heap.collect();
    const auto payload=checked->fragment().payload;
    const auto *graph=checked->region().get();
    const std::vector<std::vector<int64_t>> expected{{},{0},{1},{},{2},{3}};
    const auto compilations=services->compilations;
    for (int attempt=0;attempt<2;++attempt) for (uint32_t partition=0;partition<6;++partition) {
        auto task=std::make_shared<Context>(int32_t(partition));
        auto stream=sealed->execute(*task,services,{},{},{},{},partition);
        std::vector<int64_t> actual;
        while (stream->has_next()) {
            auto chunk=stream->next();
            for (d::idx_t row=0;row<chunk->size();++row)actual.push_back(chunk->GetValue(0,row).GetValue<int64_t>());
        }
        check(actual==expected[partition],"direct Region selected another source split on execution/retry");
        task->mark_task_completed();
    }
    check(checked->region().get()==graph && checked->fragment().payload==payload &&
        checked->region()->nodes[0].partition_id==0 && services->compilations==compilations && services->leases==0,
        "direct Region copied/mutated its source recipe or entered planning/file IO");
    auto context=std::make_shared<Context>(0);
    const auto executors=services->executors;
    rejects([&] { sealed->execute(*context,services); },"missing or foreign source Partition");
    rejects([&] { sealed->execute(*context,services,{},{},{},{},6); },"actual TaskContext/domain");
    rejects([&] { sealed->execute(*context,services,{},{},{},{},1); },"actual TaskContext/domain");
    rejects([&] { sealed->execute(*context,services,{},0,{},{},0); },"actual TaskContext/domain");
    check(services->executors==executors,"invalid direct Region selection opened an executor");
    context->mark_task_completed();
    d::DuckDB database(nullptr);d::Connection target(database);
    const auto selection=qualify_native_region_recipe(*checked,6,2);
    auto foreign=selection;++foreign.computation_identity;
    rejects([&] { restore_native_task(target,checked->fragment(),{}, {},checked,{},{},{},foreign); },
        "foreign computation identity");
    auto wrong_count=selection;wrong_count.partitions=5;
    rejects([&] { restore_native_task(target,checked->fragment(),{}, {},checked,{},{},{},wrong_count); },
        "matching source recipe");
    auto outside=selection;outside.partition=6;
    rejects([&] { restore_native_task(target,checked->fragment(),{}, {},checked,{},{},{},outside); },
        "bounded source recipe domain");
    rejects([&] { restore_native_task(target,checked->fragment(),{}, {},checked,{},0,{},selection); },
        "checked inputless computation");
    rejects([&] { restore_native_task(target,checked->fragment(),{}, {},{}, {},{},{},selection); },
        "checked inputless computation");
    rejects([&] { restore_native_task(target,checked->fragment(),{}, {},checked,{},0); },
        "missing or foreign Partition");
}

}

static int run_contract() {
    auto pattern=(std::filesystem::temp_directory_path()/"lemo-native-range-rdd-XXXXXX").string();
    if(!mkdtemp(pattern.data()))return 1;
    try {
        lemo::test::initialize_planner_conf();
        auto services=Services::create(pattern);
        e::PlanningHeapHost heap;
        run_region_recipe(heap,services);
        run(heap,services,-3,-8,-2,{-3,-5,-7});run(heap,services,-8,-4,2,{-8,-6});
        const auto low=std::numeric_limits<int64_t>::min(),high=std::numeric_limits<int64_t>::max();
        run(heap,services,high-2,high,3,{high-2});run(heap,services,low+2,low,-3,{low+2});
        run(heap,services,low,high,high,{low,-1,high-1});run(heap,services,high,low,low,{high,-1});
        run_partitions(heap,services,0,10,1,3,1,{{0,1,2},{3,4,5},{6,7,8,9}});
        run_partitions(heap,services,0,4,1,6,1,{{},{0},{1},{},{2},{3}});
        run_partitions(heap,services,1,-2,-2,6,1,{{},{},{1},{},{},{-1}});
        run_partitions(heap,services,0,10,3,std::nullopt,3,{{0},{3},{6,9}});
        run_partitions(heap,services,5,5,1,3,1,{});
        run_partitions(heap,services,0,5,-1,3,1,{});
        run_partitions(heap,services,low,high,high,3,1,{{low},{-1},{high-1}});
        run_partitions(heap,services,high,low,low,3,1,{{},{high},{-1}});
        // Spark BaseLimitExec.doExecute takes N from each original partition.
        for(int bound:{0,2,20}) {
            std::shared_ptr<NativeBatchRDD> limited_core;
            heap.invoke([&](e::PlanningOwnerAccess &) {
                auto thread_root=util::ThreadContext::bind_root();auto input=make_range(services,0,10,1,3);
                auto backend=test::native_rdd::backend(services);
                auto projected=test::native_rdd::cast<NativeBatchPlanningRDD>(backend->project(
                    test::native_rdd::make<e::ProjectExec>(c::Project::ProjectList{input->region()->output()[0]},input->region()),input));
                auto limited=test::native_rdd::cast<NativeBatchPlanningRDD>(backend->limit(
                    test::native_rdd::make<e::LocalLimitExec>(bound,projected->region()),projected));
                check(*limited->partitions()==*input->partitions(),"Range LocalLimit changed its parent partitions");
                auto fragment=compile_native_rdd_region(*limited).computation->fragment();
                check(fragment.format_version==75 && native_task_validation_class(fragment)==89,"Range Limit lost its Worker capability");
                auto old=fragment;old.format_version=71;auto verify=services->open_compile_session();
                rejects([&]{restore_native_task_plan(verify->connection(),old);},"actual native ordering");
                limited_core=test::native_rdd::export_core<NativeBatchRDD>(limited);
            });
            heap.collect();
            const std::vector<std::vector<int64_t>> expected=bound==0?std::vector<std::vector<int64_t>>(3):
                bound==2?std::vector<std::vector<int64_t>>{{0,1},{3,4},{6,7}}:
                std::vector<std::vector<int64_t>>{{0,1,2},{3,4,5},{6,7,8,9}};
            for(size_t i=0;i<expected.size();++i)for(int attempt=0;attempt<2;++attempt) {
                auto task=std::make_shared<Context>(int32_t(i));auto stream=limited_core->iterator(*limited_core->partitions()->at(i),*task);
                std::vector<int64_t> actual;
                while(stream->has_next()) {auto chunk=stream->next();for(d::idx_t row=0;row<chunk->size();++row)actual.push_back(chunk->GetValue(0,row).GetValue<int64_t>());}
                check(actual==expected[i],"Range LocalLimit crossed partition bounds or changed retry output");task->mark_task_completed();
            }
        }
        std::shared_ptr<NativeBatchRDD> global_core;
        heap.invoke([&](e::PlanningOwnerAccess &) {
            auto thread_root=util::ThreadContext::bind_root();auto backend=test::native_rdd::backend(services);
            auto multi=make_range(services,0,10,1,3);
            rejects([&]{backend->limit(test::native_rdd::make<e::GlobalLimitExec>(4,multi->region(),1),multi);},
                "unmet physical requirements");
            auto hash=test::native_rdd::make<e::exchange::ShuffleExchangeExec>(
                test::native_rdd::make<c::HashPartitioning>(c::Expression::Children{multi->region()->output()[0]},3),multi->region());
            const auto shuffled = test::native_rdd::cast<NativeShuffledPlanningRDD>(
                backend->shuffle_exchange(hash, multi));
            check(shuffled && shuffled->parent() == multi && shuffled->hash_binding() &&
                  shuffled->get_num_partitions() == 3,
                "Hash Shuffle retains the complete Range parent and declared bucket count");
            const auto other = make_range(services, 1, 11, 1, 3);
            hash->bind_rdd_backend(backend);
            rejects([&]{backend->shuffle_exchange(hash, other);}, "foreign RDD or changed output");
            auto single=make_range(services,0,10,1,1);
            auto global=test::native_rdd::cast<NativeBatchPlanningRDD>(backend->limit(
                test::native_rdd::make<e::GlobalLimitExec>(4,single->region(),1),single));
            auto binding_session = services->open_compile_session();
            CatalystExpressionCompiler compiler(binding_session->connection(), c::AttributeSeq(global->region()->output()));
            const auto predicate = compiler.bind_comparison(test::native_rdd::make<c::GreaterThan>(
                global->region()->output()[0], test::native_rdd::make<c::Literal>(d::Value::BIGINT(1))));
            auto filtered = test::native_rdd::cast<NativeBatchPlanningRDD>(backend->filter(
                test::native_rdd::make<e::FilterExec>(predicate, global->region()), global));
            check(*filtered->partitions()==*single->partitions(),"Single GlobalLimit/Filter changed actual narrow partitions");
            check(compile_native_rdd_region(*filtered).computation->fragment().sources.empty(),"Single GlobalLimit fabricated a Task boundary");
            global_core=test::native_rdd::export_core<NativeBatchRDD>(filtered);
        });
        heap.collect();
        for(int attempt=0;attempt<2;++attempt) {
            auto task=std::make_shared<Context>();auto stream=global_core->iterator(*global_core->partitions()->front(),*task);
            std::vector<int64_t> values;
            while(stream->has_next()) {auto chunk=stream->next();for(d::idx_t row=0;row<chunk->size();++row)values.push_back(chunk->GetValue(0,row).GetValue<int64_t>());}
            check(values==std::vector<int64_t>{2,3},"Single GlobalLimit moved its upper Filter before offset/limit");task->mark_task_completed();
        }
        std::shared_ptr<NativeBatchRDD> topk_core;
        heap.invoke([&](e::PlanningOwnerAccess &) {
            auto thread_root=util::ThreadContext::bind_root();auto backend=test::native_rdd::backend(services);
            for(bool empty:{false,true}) {
                auto source=make_range(services,5,empty?5:9,1,3);
                const auto unordered = test::native_rdd::make<e::TakeOrderedAndProjectExec>(
                    2, c::SortOrder::Ordering{},
                    e::TakeOrderedAndProjectExec::NamedList{source->region()->output()[0]}, source->region());
                const auto unordered_result = backend->take_ordered(unordered, source);
                if (empty) {
                    check(bool(test::native_rdd::cast<NativeEmptyPlanningRDD>(unordered_result)),
                        "unordered TakeOrdered over empty Range keeps the empty result path");
                } else {
                    const auto final = test::native_rdd::cast<NativeTakeOrderedPlanningRDD>(unordered_result);
                    check(final && final->get_num_partitions() == 1 && final->region()->output_ordering().empty(),
                        "unordered TakeOrdered preserves a single output partition without promising ordering");
                }
                auto expression=test::native_rdd::make<c::Add>(source->region()->output()[0],test::native_rdd::make<c::Literal>(d::Value::BIGINT(1)));
                auto unsupported=test::native_rdd::make<c::SortOrder>(expression,c::SortDirection::ascending());
                rejects([&]{backend->take_ordered(test::native_rdd::make<e::TakeOrderedAndProjectExec>(2,c::SortOrder::Ordering{unsupported},
                    e::TakeOrderedAndProjectExec::NamedList{source->region()->output()[0]},source->region()),source);},"direct AttributeReference keys");
            }
            auto input=make_range(services,0,4,1,6);
            auto order=test::native_rdd::make<c::SortOrder>(input->region()->output()[0],c::SortDirection::descending());
            auto final=test::native_rdd::cast<NativeTakeOrderedPlanningRDD>(backend->take_ordered(
                test::native_rdd::make<e::TakeOrderedAndProjectExec>(2,c::SortOrder::Ordering{order},
                    e::TakeOrderedAndProjectExec::NamedList{input->region()->output()[0]},input->region(),1),input));
            auto gather=test::native_rdd::cast<NativeShuffledPlanningRDD>(final->parent());
            auto candidate=test::native_rdd::cast<NativeTakeOrderedPlanningRDD>(gather->parent());
            auto fragment=compile_native_rdd_region(*candidate).computation->fragment();
            check(fragment.format_version==79 && native_task_validation_class(fragment)==91 && *candidate->partitions()==*input->partitions(),
                "Range TopK lost its real empty slices or Worker gate");
            auto old=fragment;old.format_version=75;auto verify=services->open_compile_session();
            rejects([&]{restore_native_task_plan(verify->connection(),old);},"actual native ordering");
            topk_core=test::native_rdd::export_core<NativeBatchRDD>(candidate);
        });
        heap.collect();
        const std::vector<std::vector<int64_t>> topk_expected{{},{0},{1},{},{2},{3}};
        for(size_t i=0;i<topk_expected.size();++i)for(int attempt=0;attempt<2;++attempt) {
            auto task=std::make_shared<Context>(int32_t(i));auto stream=topk_core->iterator(*topk_core->partitions()->at(i),*task);
            std::vector<int64_t> values;while(stream->has_next()) {auto chunk=stream->next();for(d::idx_t row=0;row<chunk->size();++row)values.push_back(chunk->GetValue(0,row).GetValue<int64_t>());}
            check(values==topk_expected[i],"Range local TopK applied final offset or changed empty slices");task->mark_task_completed();
        }
        std::shared_ptr<NativeBatchRDD> sorted_core;
        std::vector<std::shared_ptr<NativeBatchRDD>> global_sorted_cores;
        heap.invoke([&](e::PlanningOwnerAccess &) {
            auto thread_root=util::ThreadContext::bind_root();auto backend=test::native_rdd::backend(services);
            auto input=make_range(services,0,10,1,3);
            auto projected=test::native_rdd::cast<NativeBatchPlanningRDD>(backend->project(
                test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{input->region()->output()[0]},input->region()),input));
            auto order=test::native_rdd::make<c::SortOrder>(projected->region()->output()[0],c::SortDirection::descending());
            auto sorted=test::native_rdd::cast<NativeBatchPlanningRDD>(backend->sort(
                test::native_rdd::make<e::SortExec>(c::SortOrder::Ordering{order},false,projected->region()),projected));
            check(*sorted->partitions()==*input->partitions() && sorted->dependencies()->size()==1,
                "Range local Sort changed its real narrow partition domain");
            auto fragment=compile_native_rdd_region(*sorted).computation->fragment();
            check(fragment.format_version==81 && native_task_validation_class(fragment)==92,"Range local Sort lost its Worker gate");
            auto old=fragment;old.format_version=75;auto verify=services->open_compile_session();
            rejects([&]{restore_native_task_plan(verify->connection(),old);},"ordering differs from its step");
            auto missing=compile_native_rdd_region(*input).computation->fragment();missing.format_version=81;
            rejects([&]{restore_native_task_plan(verify->connection(),missing);},"missing its explicit local Order");
            auto forged=restore_native_task_plan(verify->connection(),fragment);
            auto *order_node = forged.root.get();
            while (order_node->type != d::LogicalOrder::TYPE && order_node->children.size() == 1)
                order_node = order_node->children.front().get();
            check(order_node->type == d::LogicalOrder::TYPE,
                "Range local Sort fragment must retain its explicit Order node");
            order_node->Cast<d::LogicalOrder>().orders.at(0).expression =
                d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1));
            rejects([&]{serialize_native_range_input_fragment(verify->connection(),forged,*fragment.range_input,false,false,false,true);},
                "direct input ordering slot");
            for(int32_t slices:{1,3}) {
                auto source=make_range(services,0,10,1,slices);
                auto key=test::native_rdd::make<c::SortOrder>(source->region()->output()[0],c::SortDirection::descending());
                if(slices>1) rejects([&]{backend->sort(test::native_rdd::make<e::SortExec>(c::SortOrder::Ordering{key},true,source->region()),source);},
                    "OrderedDistribution");
                else check(bool(backend->sort(test::native_rdd::make<e::SortExec>(c::SortOrder::Ordering{key},true,source->region()),source)),
                    "SinglePartition satisfies global Sort independently of direction");
                const auto ascending = source->region()->output_ordering();
                auto global=test::native_rdd::cast<NativeBatchPlanningRDD>(backend->sort(
                    test::native_rdd::make<e::SortExec>(ascending,true,source->region()),source));
                check(*global->partitions()==*source->partitions() && global->dependencies()->size()==1,
                    "prepared global Sort must retain its actual narrow input partition objects");
                global_sorted_cores.push_back(test::native_rdd::export_core<NativeBatchRDD>(global));
            }
            sorted_core=test::native_rdd::export_core<NativeBatchRDD>(sorted);
        });
        heap.collect();
        const std::vector<std::vector<int64_t>> sort_expected{{2,1,0},{5,4,3},{9,8,7,6}};
        for(size_t i=0;i<sort_expected.size();++i)for(int attempt=0;attempt<2;++attempt) {
            auto task=std::make_shared<Context>(int32_t(i));auto stream=sorted_core->iterator(*sorted_core->partitions()->at(i),*task);
            std::vector<int64_t> values;while(stream->has_next()) {auto chunk=stream->next();for(d::idx_t row=0;row<chunk->size();++row)values.push_back(chunk->GetValue(0,row).GetValue<int64_t>());}
            check(values==sort_expected[i],"Range Sort mixed partition domains or did not sort on retry");task->mark_task_completed();
        }
        for(const auto &core:global_sorted_cores)for(int attempt=0;attempt<2;++attempt) {
            std::vector<int64_t> all;
            for(const auto &partition:*core->partitions()) {
                auto task=std::make_shared<Context>(partition->index());auto stream=core->iterator(*partition,*task);
                while(stream->has_next()) {auto chunk=stream->next();for(d::idx_t row=0;row<chunk->size();++row)all.push_back(chunk->GetValue(0,row).GetValue<int64_t>());}
                task->mark_task_completed();
            }
            check(all==std::vector<int64_t>({0,1,2,3,4,5,6,7,8,9}),
                "Spark global Sort over already ordered Range must survive without redundant-Sort elimination");
        }
        std::shared_ptr<NativeBatchRDD> empty_filtered;
        heap.invoke([&](e::PlanningOwnerAccess &) {
            auto thread_root=util::ThreadContext::bind_root();
            auto input=make_range(services,0,4,1,6);
            auto backend=test::native_rdd::backend(services);
            auto filtered=test::native_rdd::cast<NativeBatchPlanningRDD>(backend->filter(
                test::native_rdd::make<e::FilterExec>(test::native_rdd::make<c::Literal>(d::Value::BOOLEAN(false)),input->region()),input));
            auto compiled=compile_native_rdd_region(*filtered);
            check(compiled.computation->fragment().format_version==71 && native_task_validation_class(compiled.computation->fragment())==87,
                "Range P/F did not retain its checked partition evaluator capability");
            check(*filtered->partitions()==*input->partitions() && filtered->get_num_partitions()==6,"Range Filter discarded real partitions");
            auto old=compiled.computation->fragment();old.format_version=69;
            auto verify=services->open_compile_session();
            rejects([&]{restore_native_task_plan(verify->connection(),old);},"actual native ordering");
            empty_filtered=test::native_rdd::export_core<NativeBatchRDD>(filtered);
        });
        heap.collect();
        for(int32_t i=0;i<6;++i) {
            auto task=std::make_shared<Context>(i);auto stream=empty_filtered->iterator(*empty_filtered->partitions()->at(size_t(i)),*task);
            check(!stream->has_next(),"Range Filter false emitted rows or used a synthetic input");task->mark_task_completed();
        }
        heap.invoke([&](e::PlanningOwnerAccess &) {
            auto thread_root=util::ThreadContext::bind_root();
            rejects([&]{make_range(services,0,3,1,1,true);},"batch leaf");
            rejects([&]{make_range(services,0,3,1,0);},"positive numSlices");
            check(services->leases==0,"Range requested a file lease");
        });
        heap.collect(); heap.close();
        services.reset();std::filesystem::remove_all(pattern);return 0;
    } catch(const std::exception &error) {
        ADD_FAILURE() <<error.what()<<"; fixture retained: "<<pattern<<'\n';return 1;
    }
    return 0;
}

TEST(NativeRangeRdd, SourceRangeLifecycleAndNativeTaskConsumption) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
