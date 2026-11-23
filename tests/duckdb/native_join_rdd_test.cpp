#include "cspark/spark_task/native_rdd.hpp"
#include "cspark/rdd/native_spark_context.hpp"
#include "cspark/rdd/coalesced_partitioner.hpp"
#include "cspark/rdd/dynamic_variable.hpp"
#include "cspark/execution/basic_physical_operators.hpp"
#include "cspark/execution/datasources/v2/batch_scan_exec.hpp"
#include "cspark/execution/datasources/v2/v2_scan_relation_push_down.hpp"
#include "cspark/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/table/parquet.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/native_planning/fragment.hpp"
#include "cspark/native_planning/task.hpp"
#include "cspark/native_planning/hash_contract.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <duckdb.hpp>
#include <unistd.h>
#include <atomic>
#include <iostream>
namespace {
using namespace cspark;
namespace c = catalyst;
namespace e = execution;
namespace d = duckdb;
namespace fs = std::filesystem;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &text) {
    try { action(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(text) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected rejection: " + text);
}
class Compile final : public NativeRDDCompileSession {
public:
    Compile() : database_(nullptr), connection_(database_) {}
    d::Connection &connection() override { return connection_; }
private: d::DuckDB database_; d::Connection connection_;
};
class Services final : public NativeRDDPlanningServices {
public:
    explicit Services(std::shared_ptr<SparkContext> context) : context_(std::move(context)) {}
    std::shared_ptr<SparkContext> spark_context() const override { return context_; }
    std::unique_ptr<NativeRDDCompileSession> open_compile_session() const override {
        ++compilations; return std::make_unique<Compile>();
    }
    mutable int compilations = 0;
private: const std::shared_ptr<SparkContext> context_;
};
class Context final : public TaskContextImpl {
public:
    Context() : TaskContextImpl(1,0,0,700,0,1,{},std::make_shared<LocalProperties>(),{},{},1) {}
    std::vector<std::shared_ptr<metrics::source::Source>> get_metrics_sources(const std::string &) const override {
        throw std::logic_error("no metrics provider in metadata fixture");
    }
    void register_accumulator(std::shared_ptr<util::AccumulatorV2Node>) override {
        throw std::logic_error("no accumulator provider in metadata fixture");
    }
};
std::shared_ptr<e::datasources::v2::BatchScanExec> physical_scan(const TableDefinition &fixed,
        const std::shared_ptr<std::atomic<int>> &splits) {
    BoundRelation relation{9,"orders","o",fixed};
    relation.definition.files.clear(); relation.definition.object_uris.clear();
    relation.definition.file_statistics.clear(); relation.definition.file_row_groups.clear();
    auto table = std::make_shared<NativeQueryTable>(relation,make_native_fixed_read_builder({{"orders",fixed}},
        [splits](physical::SourcePartitionDomain domain) {
            ++*splits; return physical::fixed_source_domain_partitions(domain);
        }));
    auto logical = c::DataSourceV2Relation::create(table);
    auto optimized = e::datasources::v2::V2ScanRelationPushDown().apply(logical);
    auto scan = std::dynamic_pointer_cast<const c::DataSourceV2ScanRelation>(optimized);
    check(bool(scan), "actual V2 builder did not produce ScanRelation");
    return std::make_shared<e::datasources::v2::BatchScanExec>(scan->output(),scan->scan(),
        e::SparkPlan::Expressions{},std::optional<c::SortOrder::Ordering>{},table);
}
void exercise(const TableDefinition &fixed) {
    auto host=std::make_shared<NativeSparkContext>([] { return util::CallSite{"native Join test","actual zip lineage"}; },
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    auto services=std::make_shared<Services>(host);
    auto backend=std::make_shared<NativeSparkPlanRDDBackend>(services);
    auto splits=std::make_shared<std::atomic<int>>(0);
    auto left_scan=physical_scan(fixed,splits),right_scan=physical_scan(fixed,splits);
    auto left_source=std::dynamic_pointer_cast<NativeBatchRDD>(backend->data_source(left_scan));
    auto right_source=std::dynamic_pointer_cast<NativeBatchRDD>(backend->data_source(right_scan));
    auto left_plan=std::make_shared<e::exchange::ShuffleExchangeExec>(
        std::make_shared<c::HashPartitioning>(c::Expression::Children{left_scan->output()[0]},2),left_scan);
    auto right_plan=std::make_shared<e::exchange::ShuffleExchangeExec>(
        std::make_shared<c::HashPartitioning>(c::Expression::Children{right_scan->output()[0]},2),right_scan);
    auto left=std::dynamic_pointer_cast<NativeShuffledRDD>(backend->shuffle_exchange(left_plan,left_source));
    auto right=std::dynamic_pointer_cast<NativeShuffledRDD>(backend->shuffle_exchange(right_plan,right_source));
    auto plan=std::make_shared<e::joins::ShuffledHashJoinExec>(e::SparkPlan::Expressions{left_plan->output()[0]},
        e::SparkPlan::Expressions{right_plan->output()[0]},std::make_shared<c::Inner>(),c::BuildRight,std::nullopt,left_plan,right_plan);
    auto join=std::dynamic_pointer_cast<NativeJoinRDD>(backend->shuffled_hash_join(plan,left,right));
    check(join && join->left()==left && join->right()==right && join->dependencies()->size()==2,
        "native Join did not retain two actual RDD parents");
    for(unsigned i=0;i<2;++i) {
        auto dep=std::dynamic_pointer_cast<rdd::OneToOneDependency<d::DataChunk>>(join->dependencies()->at(i));
        check(dep && dep->rdd()==(i==0?left:right) && dep->get_parents(1)==std::vector<int32_t>{1},
            "native Join lost true zip OneToOneDependency");
    }
    auto parts=join->partitions();check(parts->size()==2,"Join partition count differs from both reducers");
    for(unsigned i=0;i<2;++i) {
        auto part=std::dynamic_pointer_cast<const NativeJoinRDDPartition>(parts->at(i));
        check(part && part->index()==int32_t(i) && part->left()==left->partitions()->at(i) &&
            part->right()==right->partitions()->at(i),"Join zipped partition lost actual parent partition identity");
    }
    auto leaves=join->task_inputs();
    check(leaves.size()==2 && leaves[0].owner==left && leaves[1].owner==right &&
        leaves[0].boundary==join->region()->children()[0] && leaves[1].boundary==join->region()->children()[1],
        "Join metadata cutoffs do not match detached physical leaf occurrences");
    rejects([&]{join->input_boundary();},"singular");rejects([&]{join->boundary_rdd();},"singular");
    rejects([&]{join->source_rdd();},"singular");rejects([&]{join->scan_boundary();},"singular");
    auto compiled=compile_native_rdd_region(*join);
    check(compiled.computation && compiled.source_port==0 && compiled.ports.size()==2 &&
        compiled.ports[0].physical_port==0 && compiled.ports[0].native_port==1 &&
        compiled.ports[1].physical_port==1 && compiled.ports[1].native_port==2 &&
        compiled.computation->fragment().sources.size()==2 &&
        compiled.computation->fragment().partitioning.scope==NativePartitionScope::HashJoin &&
        compiled.computation->fragment().partitioning.keys.size()==2 && *splits==2,
        "Join compilation did not preserve two fresh Task ports or resplit input");
    auto projected=std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{
        std::make_shared<c::Alias>(plan->output()[0],"duplicate"),std::make_shared<c::Alias>(plan->output()[1],"duplicate")},plan);
    auto narrow=std::dynamic_pointer_cast<NativeNarrowRDD>(backend->project(projected,join));
    check(narrow && narrow->task_inputs().size()==2 && narrow->partitions()->at(0)==parts->at(0),
        "narrow above Join lost real two-input lineage");
    const auto join_schema=native_rdd_task_output_schema(*join);
    NativeRDDRegionSelection local{narrow,{{narrow->region()->children()[0],join,join_schema}}};
    auto local_fragment=compile_native_rdd_region(local);
    check(local_fragment.computation->fragment().sources.size()==1 && local_fragment.ports.size()==1 &&
        local_fragment.computation->fragment().sources[0].schema==join_schema,
        "Local cutoff recompiled/duplicated Join instead of binding the actual Join output");
    auto whole=compile_native_rdd_region(*narrow);
    check(whole.computation->fragment().sources.size()==2 && whole.computation->fragment().output_schema.size()==2,
        "whole Join/Project native region lost input or output ordinals");
    auto foreign=std::dynamic_pointer_cast<NativeBatchRDD>(backend->data_source(physical_scan(fixed,splits)));
    NativeRDDRegionSelection foreign_source{left_source,{{left_source->region(),foreign,{}}}};
    rejects([&]{compile_native_rdd_region(foreign_source);},"actual owner/physical child");
    auto fake=local;fake.inputs[0].owner=foreign;
    const auto prior=services->compilations;
    rejects([&]{compile_native_rdd_region(fake);},"actual owner/physical child");
    fake=local;fake.inputs[0].boundary=join->region();
    rejects([&]{compile_native_rdd_region(fake);},"actual owner/physical child");
    fake=local;fake.inputs[0].storage_schema->pop_back();
    rejects([&]{compile_native_rdd_region(fake);},"width");
    check(services->compilations==prior,"foreign metadata cutoff opened a compile session");
    NativeRDDRegionSelection bad_shuffle{join,{{leaves[0].boundary,left,join_schema},{leaves[1].boundary,right,{}}}};
    rejects([&]{compile_native_rdd_region(bad_shuffle);},"sealed schema");
    rejects([&]{backend->shuffled_hash_join(plan,right,left);},"physical children");
    auto outer=std::make_shared<e::joins::ShuffledHashJoinExec>(plan->left_keys(),plan->right_keys(),
        std::make_shared<c::LeftOuter>(),c::BuildRight,std::nullopt,left_plan,right_plan);
    rejects([&]{backend->shuffled_hash_join(outer,left,right);},"ordinary Inner");
    auto context=std::make_shared<Context>();
    rejects([&]{join->compute(*parts->front(),*context);},"actual local Shuffle IO");
    auto execution=plan->clone();execution->bind_rdd_backend(backend);
    check(bool(std::dynamic_pointer_cast<NativeJoinRDD>(execution->execute())),"SHJ doExecute did not delegate to actual zip RDD backend");
    std::weak_ptr<NativeJoinRDD> weak_join=join;
    std::weak_ptr<NativeNarrowRDD> weak_narrow=narrow;
    local={};fake={};bad_shuffle={};narrow.reset();join.reset();
    check(weak_join.expired() && weak_narrow.expired(),"typed region selection/compiled bytes introduced an RDD ownership cycle");
}

}
int main() {
    fs::path directory;
    try {
        auto binding = cspark::util::ThreadContext::bind_root();
        auto pattern = (fs::temp_directory_path()/"cspark-native-join-rdd-XXXXXX").string();
        if (!mkdtemp(pattern.data())) throw std::runtime_error("fixture directory"); directory = pattern;
        DuckDBExecutor writer((directory/"writer").string());
        auto a = directory/"a.parquet", b = directory/"b.parquet";
        writer.query("COPY (SELECT 1::BIGINT key, NULL::VARCHAR value) TO " + sql_string(a.string()) + " (FORMAT PARQUET)");
        writer.query("COPY (SELECT 2::BIGINT key, 'b'::VARCHAR value) TO " + sql_string(b.string()) + " (FORMAT PARQUET)");
        exercise(discover_parquet_table({a,b}));
        fs::remove_all(directory);
        std::cout << "native Join zip RDD and typed native region cutoff contracts passed\n"; return 0;
    } catch (const std::exception &error) {
        std::cerr << error.what() << " fixture retained: " << directory << '\n'; return 1;
    }
}
