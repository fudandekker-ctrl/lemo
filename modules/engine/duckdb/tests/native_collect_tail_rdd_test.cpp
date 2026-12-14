#include <optional>
#include "gtest_runner.hpp"
#include "native_rdd_fixture.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/execution/limit.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/fixed_input.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/executor/native_plan.hpp"
#include "lemo/storage/storage.hpp"
#include "lemo/rdd/native_spark_context.hpp"
#include "lemo/rdd/dynamic_variable.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/execution/datasources/v2/batch_scan_exec.hpp"
#include "lemo/execution/datasources/v2/v2_scan_relation_push_down.hpp"
#include "lemo/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include "lemo/table/parquet.hpp"
#include <atomic>
#include <filesystem>
#include <iostream>
#include <unistd.h>
namespace {
using namespace lemo;namespace c=catalyst;namespace e=execution;namespace d=duckdb;namespace fs=std::filesystem;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const std::string &text){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(text)!=std::string::npos)return;throw;}throw std::runtime_error("missing Limit refusal: "+text);}
class Compile final : public NativeRDDCompileSession {
public:
    explicit Compile(bool nocase=false) : database_(nullptr), connection_(database_) {
        if(nocase) {
            auto result=connection_.Query("SET default_collation = 'nocase'");
            if(result->HasError())result->ThrowError();
        }
    }
    d::Connection &connection() override { return connection_; }
private: d::DuckDB database_; d::Connection connection_;
};
class Services final : public NativeRDDPlanningServices {
public:
    static std::shared_ptr<Services> create(std::shared_ptr<NativeSparkContext> context) {
        if(!NativeSparkContext::is_native_safe(context))throw std::invalid_argument("uncertified native phase Context");
        auto value=std::shared_ptr<Services>(new Services(std::move(context)));value->owner_=value;return value;
    }
    static void validate(const std::shared_ptr<Services> &value) {
        if(!value)throw std::invalid_argument("missing native phase services");
        auto owner=value->owner_.lock();
        if(!owner || owner.get()!=value.get() || owner.owner_before(value) || value.owner_before(owner) || !NativeSparkContext::is_native_safe(value->context_))
            throw std::invalid_argument("foreign native phase services backing");
    }
    std::shared_ptr<SparkContext> spark_context() const override { return context_; }
    std::unique_ptr<NativeRDDCompileSession> open_compile_session() const override {
        ++compilations; return std::make_unique<Compile>(nocase);
    }
    mutable int compilations = 0;
    bool nocase=false;
private: explicit Services(std::shared_ptr<NativeSparkContext> context):context_(std::move(context)){}
    std::weak_ptr<Services> owner_;const std::shared_ptr<NativeSparkContext> context_;
};
} // namespace
namespace lemo::catalyst {
template<> struct NativeQualification<std::shared_ptr<::Services>> {
    static std::shared_ptr<::Services> prepare(std::shared_ptr<::Services> value){validate(value);return value;}
    static void validate(const std::shared_ptr<::Services> &value){::Services::validate(value);}
};
}
namespace {
using Counter=test::native_rdd::Counter;
e::PlanningBorrow<const e::datasources::v2::BatchScanExec> physical_scan(const TableDefinition &fixed,
        Counter splits) {
    BoundRelation relation{9,"orders","o",fixed};
    relation.definition.files.clear(); relation.definition.object_uris.clear();
    relation.definition.file_statistics.clear(); relation.definition.file_row_groups.clear();
    auto access=e::CurrentAccess::get();
    using Capture=std::tuple<c::QualifiedNative<Counter>>;
    auto split=NativeFixedSplitProvider::make(access,Capture{c::qualify_native(splits)},
        [](e::PlanningOwnerAccess &,const Capture &capture,physical::SourcePartitionDomain domain){
            std::get<0>(capture).get().increment();return physical::fixed_source_domain_partitions(domain);
        });
    auto table=test::native_rdd::make<NativeQueryTable>(relation,make_native_fixed_read_builder(access,{{"orders",fixed}},split));
    auto logical = c::DataSourceV2Relation::create(access,table);
    auto optimized = test::native_rdd::make<e::datasources::v2::V2ScanRelationPushDown>()->apply(logical);
    auto scan = test::native_rdd::cast<c::DataSourceV2ScanRelation>(optimized);
    check(bool(scan), "actual V2 builder did not produce ScanRelation");
    return test::native_rdd::make<e::datasources::v2::BatchScanExec>(scan->output(),scan->scan(),
        e::SparkPlan::Expressions{},std::optional<c::SortOrder::Ordering>{},table);
}

// Spark 4.0.1 29434ea: CollectTailExec.takeRight retains the final N rows,
// then iterates those retained rows in their original input order.
void exercise(const TableDefinition &fixed, const fs::path &directory) {
    e::PlanningHeapHost heap;
    heap.invoke([&](e::PlanningOwnerAccess &) {
        auto thread_root=util::ThreadContext::bind_root();
        auto host=NativeSparkContext::create_native_safe([] { return util::CallSite{"Tail fixture", "actual Candidate/Gather/Final"}; },
            NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
        auto services=Services::create(host); auto backend=test::native_rdd::backend(services);
        auto splits=Counter::create(); auto scan=physical_scan(fixed,splits); scan->bind_rdd_backend(backend);
        auto node=test::native_rdd::make<e::CollectTailExec>(3,scan); node->bind_rdd_backend(backend);
        auto final=test::native_rdd::cast<NativeCollectTailPlanningRDD>(node->execute());
        check(bool(final), "Tail has no Final RDD");
        auto shuffle=test::native_rdd::cast<NativeShuffledPlanningRDD>(final->parent());
        auto candidate=shuffle?test::native_rdd::cast<NativeCollectTailPlanningRDD>(shuffle->parent()):e::PlanningBorrow<const NativeCollectTailPlanningRDD>{};
        check(shuffle && candidate && candidate->get_num_partitions()==2 && final->get_num_partitions()==1,
            "Tail did not preserve Candidate/Single/Final partition domains");
        check(candidate->phase_binding()->scope()==NativeCollectTailScope::Candidate &&
            final->phase_binding()->scope()==NativeCollectTailScope::Final && shuffle->tail_origin()->fast_equals(*node),
            "Tail immutable phases or Gather origin differ");
        auto local=compile_native_rdd_region(*candidate); auto global=compile_native_rdd_region(*final);
        check(is_native_tail(local.computation->fragment()) && is_native_tail(global.computation->fragment()) &&
            local.computation->required_protocol()==98 && global.computation->required_protocol()==98,
            "Tail did not require its dedicated Worker capability");
        auto encoded=encode_native_task_fragment(local.computation->fragment());
        check(same_native_task_fragment(decode_native_task_fragment(encoded),local.computation->fragment()), "Tail codec changed its recipe");
        auto mixed=local.computation->fragment(); mixed.topn=NativeTopNContract{};
        rejects([&] { validate_native_task_fragment(mixed); }, "Tail envelope");
        auto wrong=local.computation->fragment(); wrong.output_schema.front().name="wrong";
        rejects([&] { validate_native_task_fragment(wrong); }, "Tail envelope");
        auto execute=[&](const NativeRDDCompiledRegion &compiled,const std::vector<std::string> &files) {
            auto engine=std::make_shared<DuckDBExecutor>((directory/"native").string());
            engine->query("SET preserve_insertion_order=false");
            auto checked=compiled.computation;
            NativeFileInput input;input.port=1;input.locations=files;
            DuckDBPlan plan{[checked,input](d::Connection &worker) { return restore_native_task(worker,checked->fragment(),{input},{},checked); }};
            plan.preserve_input_order=native_fragment_requires_input_order(checked->fragment());
            auto stream=NativeQueryStream::open(engine,plan);std::vector<std::pair<int64_t,std::optional<int64_t>>> values;
            while(auto batch=stream->fetch())for(d::idx_t i=0;i<batch->size();++i) {
                const auto value=batch->GetValue(0,i).GetValue<int64_t>();
                const auto payload = batch->GetValue(1,i);
                values.emplace_back(value, payload.IsNull() ? std::optional<int64_t>{} : std::optional<int64_t>{payload.GetValue<int64_t>()});
            }
            stream->close();return values;
        };
        DuckDBExecutor writer((directory/"storage").string());
        auto input=directory/"input.parquet", retained=directory/"retained.parquet", suffix=directory/"suffix.parquet", empty=directory/"empty.parquet";
        writer.query("COPY (SELECT (19-i)::BIGINT __native_rdd_slot_1,i::BIGINT __native_rdd_slot_2 FROM range(20)t(i)) TO "+sql_string(input.string())+" (FORMAT PARQUET)");
        writer.query("COPY (SELECT i::BIGINT __native_rdd_slot_1,i::BIGINT __native_rdd_slot_2 FROM (VALUES (2),(1),(0))t(i)) TO "+sql_string(retained.string())+" (FORMAT PARQUET)");
        writer.query("COPY (SELECT i::BIGINT __native_rdd_slot_1,NULL::BIGINT __native_rdd_slot_2 FROM (VALUES (7),(7))t(i)) TO "+sql_string(suffix.string())+" (FORMAT PARQUET)");
        writer.query("COPY (SELECT NULL::BIGINT __native_rdd_slot_1,NULL::BIGINT __native_rdd_slot_2 WHERE false) TO "+sql_string(empty.string())+" (FORMAT PARQUET)");
        check(execute(local,{input.string()})==std::vector<std::pair<int64_t,std::optional<int64_t>>>({{2,17},{1,18},{0,19}}), "Tail selected by payload values or reversed retained order");
        check(execute(global,{retained.string(),suffix.string()})==std::vector<std::pair<int64_t,std::optional<int64_t>>>({{0,0},{7,std::nullopt},{7,std::nullopt}}), "Tail Final lost map sequence or input order");
        check(execute(global,{empty.string()}).empty(), "Tail empty input gained rows");
        auto source=candidate->parent();
        for (const bool hash : {false, true}) {
            auto partitioning = hash ? c::PartitioningPtr(test::native_rdd::make<c::HashPartitioning>(
                c::Expression::Children{scan->output()[0]},1)) : c::PartitioningPtr(test::native_rdd::make<c::SinglePartition>());
            auto exchange = test::native_rdd::make<e::exchange::ShuffleExchangeExec>(partitioning,scan);
            auto parent = test::native_rdd::cast<NativeShuffledPlanningRDD>(backend->shuffle_exchange(exchange,source));
            auto after = test::native_rdd::make<e::CollectTailExec>(3,exchange);
            auto direct = test::native_rdd::cast<NativeCollectTailPlanningRDD>(backend->collect_tail(after,parent));
            check(direct && direct->parent()==parent && direct->phase_binding()->scope()==NativeCollectTailScope::Final &&
                !parent->tail_origin() && compile_native_rdd_region(*direct).computation,
                "Tail rejected an ordinary Single or one-bucket Hash actual child");
            direct->phase_binding()->validate(*after,*parent);
        }
        auto collect_node=test::native_rdd::make<e::CollectLimitExec>(3,scan);
        auto collected=test::native_rdd::cast<NativeCollectLimitPlanningRDD>(backend->collect_limit(collect_node,source));
        auto collect_gather=test::native_rdd::cast<NativeShuffledPlanningRDD>(collected->parent());
        check(collect_gather && collect_gather->collect_origin(), "cross-origin fixture lost its real Collect Candidate Gather");
        auto order=test::native_rdd::make<c::SortOrder>(scan->output()[0],c::SortDirection::ascending());
        auto topk_node=test::native_rdd::make<e::TakeOrderedAndProjectExec>(3,c::SortOrder::Ordering{order},
            e::TakeOrderedAndProjectExec::NamedList{scan->output()[0],scan->output()[1]},scan);
        auto ordered=test::native_rdd::cast<NativeTakeOrderedPlanningRDD>(backend->take_ordered(topk_node,source));
        auto topk_gather=test::native_rdd::cast<NativeShuffledPlanningRDD>(ordered->parent());
        check(topk_gather && topk_gather->take_ordered_origin(), "cross-origin fixture lost its real TopK Candidate Gather");
        for (const auto &foreign : {collect_gather,topk_gather})
            rejects([&] { backend->collect_tail(test::native_rdd::make<e::CollectTailExec>(3,foreign->region()),foreign); },
                "ordinary actual child cannot be an internal Gather");
        auto forged_origin=test::native_rdd::make<e::CollectTailExec>(2,scan);
        rejects([&] { test::native_rdd::make<NativeCollectTailBinding>(forged_origin,NativeCollectTailScope::Final,shuffle); },
            "actual Candidate Gather");
        auto zero=test::native_rdd::cast<NativeEmptyPlanningRDD>(backend->collect_tail(test::native_rdd::make<e::CollectTailExec>(0,scan),source));
        check(zero && zero->get_num_partitions()==1 && compile_native_rdd_region(*zero).computation,
            "Tail zero bound did not retain its typed one-partition empty result");
        auto single_scan=physical_scan(discover_parquet_table({fixed.files.front()}),splits);
        auto single_source=test::native_rdd::cast<NativeDataSourcePlanningRDD>(backend->data_source(single_scan));
        auto single=test::native_rdd::cast<NativeCollectTailPlanningRDD>(backend->collect_tail(test::native_rdd::make<e::CollectTailExec>(99,single_scan),single_source));
        check(single && single->parent()==single_source && single->phase_binding()->scope()==NativeCollectTailScope::Final,
            "single-partition Tail inserted a Candidate or Gather");
    });
}
} // namespace

TEST(NativeCollectTailRdd, CollectTailFromFixedParquetPartitions) {
    const auto directory=fs::temp_directory_path()/("lemo-tail-"+std::to_string(getpid()));
    fs::create_directories(directory);
        struct Cleanup {
            fs::path path;
            ~Cleanup() { std::error_code error; fs::remove_all(path,error); if(error) ADD_FAILURE() << "fixture cleanup: " << error.message(); }
        } cleanup{directory};

    DuckDBExecutor writer((directory/"writer").string());
    auto first=directory/"a.parquet", second=directory/"b.parquet";
    writer.query("COPY (SELECT i::BIGINT k,i::BIGINT v FROM range(17)t(i)) TO "+sql_string(first.string())+" (FORMAT PARQUET)");
    writer.query("COPY (SELECT i::BIGINT k,NULL::BIGINT v FROM range(4)t(i)) TO "+sql_string(second.string())+" (FORMAT PARQUET)");
    exercise(discover_parquet_table({first,second}),directory);

}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
