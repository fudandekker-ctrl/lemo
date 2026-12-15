#include "gtest_runner.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "native_rdd_fixture.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/rdd/native_spark_context.hpp"
#include "lemo/rdd/coalesced_partitioner.hpp"
#include "lemo/rdd/dynamic_variable.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/datasources/v2/batch_scan_exec.hpp"
#include "lemo/execution/datasources/v2/v2_scan_relation_push_down.hpp"
#include "lemo/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/table/parquet.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/native_planning/fragment_compilation.hpp"
#include "lemo/plan/physical_nodes.hpp"
#include "lemo/native_planning/hash_contract.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/execution/range_exec.hpp"
#include "lemo/execution/local_table_scan_exec.hpp"
#include <duckdb.hpp>
#include <unistd.h>
#include <atomic>
#include <cstdlib>
#include <exception>
#include <iostream>
namespace {
using namespace lemo;
namespace c = catalyst;
namespace e = execution;
namespace d = duckdb;
namespace fs = std::filesystem;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &text) {
    try { action(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(text) != std::string::npos) return;
        throw std::runtime_error("expected rejection '" + text + "', got: " + error.what());
    }
    throw std::runtime_error("expected rejection: " + text);
}
struct Directory {
    fs::path path;
    Directory() {
        auto pattern=(fs::temp_directory_path()/"lemo-native-gather-XXXXXX").string();
        std::vector<char> name(pattern.begin(),pattern.end());name.push_back('\0');
        const auto *created=::mkdtemp(name.data());
        if(!created)throw std::runtime_error("fixture directory");
        path=created;
    }
    ~Directory() {
        if(std::uncaught_exceptions() || ::testing::Test::HasFailure()) {
            std::cerr<<"retained Shuffle metadata fixture: "<<path<<'\n';return;
        }
        std::error_code error;fs::remove_all(path,error);
        if(error)ADD_FAILURE()<<"cannot remove Shuffle metadata fixture "<<path<<": "<<error.message();
    }
};
class Compile final : public NativeRDDCompileSession {
public:
    Compile() : database_(nullptr), connection_(database_) {}
    d::Connection &connection() override { return connection_; }
private: d::DuckDB database_; d::Connection connection_;
};
class Services final : public NativeRDDPlanningServices {
public:
    static std::shared_ptr<Services> create(std::shared_ptr<NativeSparkContext> context) {
        if(!NativeSparkContext::is_native_safe(context))throw std::invalid_argument("uncertified native ordering Context");
        auto value=std::shared_ptr<Services>(new Services(std::move(context)));value->owner_=value;return value;
    }
    static void validate(const std::shared_ptr<Services> &value) {
        if(!value)throw std::invalid_argument("missing native ordering services");
        auto owner=value->owner_.lock();
        if(!owner || owner.get()!=value.get() || owner.owner_before(value) || value.owner_before(owner) || !NativeSparkContext::is_native_safe(value->context_))
            throw std::invalid_argument("foreign native ordering services backing");
    }
    std::shared_ptr<SparkContext> spark_context() const override { return context_; }
    std::unique_ptr<NativeRDDCompileSession> open_compile_session() const override {
        ++compilations; return std::make_unique<Compile>();
    }
    mutable int compilations = 0;
private: explicit Services(std::shared_ptr<NativeSparkContext> context):context_(std::move(context)){}
    std::weak_ptr<Services> owner_;const std::shared_ptr<NativeSparkContext> context_;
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
class UnknownSpec final : public e::ShufflePartitionSpec {};
void exercise_hash(const TableDefinition &fixed) {
    e::PlanningHeapHost heap;
    heap.invoke([&](e::PlanningOwnerAccess &) {
        auto thread_root=util::ThreadContext::bind_root();
        auto host=NativeSparkContext::create_native_safe([] { return util::CallSite{"native Hash test","actual Shuffle lineage"}; },
            NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
        auto services=Services::create(host);auto backend=test::native_rdd::backend(services);
        auto splits=Counter::create();auto scan=physical_scan(fixed,splits);
        auto source=test::native_rdd::cast<NativeDataSourcePlanningRDD>(backend->data_source(scan));
        const auto attrs=scan->output();check(attrs.size()==2 && attrs[1]->nullable(),"Hash fixture preserves nullable producer schema");
        auto hash=test::native_rdd::make<c::HashPartitioning>(c::Expression::Children{attrs[0],attrs[1],attrs[0]},4);
        auto plan=test::native_rdd::make<e::exchange::ShuffleExchangeExec>(hash,scan);
        auto wide=test::native_rdd::cast<NativeShuffledPlanningRDD>(backend->shuffle_exchange(plan,source));
        check(wide && wide->dependency() && wide->handle(),"Hash has actual dependency and handle");
        const auto binding=wide->hash_binding();
        check(binding && binding->input_ordinals()==std::vector<uint32_t>{0,1,0} &&
            binding->key_expr_ids()==std::vector<c::ExprId>{attrs[0]->expr_id(),attrs[1]->expr_id(),attrs[0]->expr_id()},
            "Hash binding lost actual occurrence, key order or repetitions");
        binding->validate(*hash,attrs,wide->input_schema());
        check(binding->hash().physical_contract().engine_version==d::DuckDB::LibraryVersion() && binding->hash().physical_contract().algorithm=="duckdb_hash" &&
            binding->hash().physical_contract().bucket_mapping=="unsigned_hash_modulo" && binding->hash().physical_contract().key_types.size()==3 &&
            binding->hash().physical_contract().key_types[1].EqualsIncludingCollation(attrs[1]->data_type()),"Hash family/type facts differ from actual native producer");
        check(wide->dependency()->rdd()==source->core() && wide->dependencies()->size()==1 &&
            wide->dependencies()->at(0).get()==wide->dependency().get() &&
            dynamic_cast<const rdd::PartitionIdPassthrough *>(wide->dependency()->partitioner().get()) &&
            wide->handle()->num_partitions()==4,"Hash wide dependency was replaced or invented a key row carrier");
        wide->handle()->validate(wide->dependency());
        auto coalesced=std::dynamic_pointer_cast<const rdd::CoalescedPartitioner>(wide->partitioner());
        check(coalesced && coalesced->parent()==wide->dependency()->partitioner() &&
            coalesced->partition_start_indices()==std::vector<int32_t>{0,1,2,3},"Hash ordinary partitioner lost reducer identities");
        const auto parts=wide->partitions();check(parts->size()==4,"Hash reducer domain differs");
        for(int32_t i=0;i<4;++i) {
            auto part=std::dynamic_pointer_cast<const NativeShuffledRDDPartition>(parts->at(size_t(i)));
            check(bool(part),"Hash retains typed reader partition");
            auto spec=std::dynamic_pointer_cast<const e::CoalescedPartitionSpec>(part->spec());
            check(spec && part->index()==i && spec->start_reducer_index==i && spec->end_reducer_index==i+1 &&
                coalesced->get_partition(std::any(i))==i,"Hash reader is not the original ordinary reducer spec");
        }
        // Original FinishAnalysis may leave a removed SubqueryAlias qualifier on
        // references. Binding must retain identity/type/metadata, not qualifier text.
        auto qualified=test::native_rdd::make<c::HashPartitioning>(c::Expression::Children{attrs[0]->with_qualifier({"removed_alias"}),attrs[1],attrs[0]},4);
        binding->validate(*qualified,attrs,wide->input_schema());
        check(binding->matches_key(0,*test::native_rdd::cast<c::AttributeReference>(qualified->expressions()[0])),
            "legal removed qualifier changed the sealed key occurrence");
        auto conservative=test::native_rdd::make<c::HashPartitioning>(c::Expression::Children{attrs[0]->with_nullability(true),attrs[1],attrs[0]},4);
        binding->validate(*conservative,attrs,wide->input_schema());
        auto changed_schema=wide->input_schema();changed_schema[1].nullable=false;
        rejects([&] { binding->validate(*hash,attrs,changed_schema); },"schema/partition count");
        auto other_attrs=attrs;other_attrs[0]=attrs[0]->with_expr_id(c::ExprId::new_expr_id());
        rejects([&] { binding->validate(*hash,other_attrs,wide->input_schema()); },"input occurrence");
        auto reordered=test::native_rdd::make<c::HashPartitioning>(c::Expression::Children{attrs[1],attrs[0],attrs[0]},4);
        rejects([&] { binding->validate(*reordered,attrs,wide->input_schema()); },"keys/family");
        auto count=test::native_rdd::make<c::HashPartitioning>(c::Expression::Children{attrs[0],attrs[1],attrs[0]},5);
        rejects([&] { binding->validate(*count,attrs,wide->input_schema()); },"schema/partition count");
        for(unsigned change=0;change<4;++change) {
            auto family=binding->hash().physical_contract();
            if(change==0) family.engine_version="another-version";
            if(change==1) family.algorithm="another-hash";
            if(change==2) family.bucket_mapping="signed-modulo";
            if(change==3) family.comparisons.at(0).collation="another-collation";
            check(!physical::same_hash_contract(binding->hash().physical_contract(),family),"Hash family mismatch accepted by shared proof");
        }
        auto bad_key=attrs[0]->with_expr_id(c::ExprId::new_expr_id());
        auto foreign=test::native_rdd::make<e::exchange::ShuffleExchangeExec>(test::native_rdd::make<c::HashPartitioning>(c::Expression::Children{bad_key},4),scan);
        rejects([&] { backend->shuffle_exchange(foreign,source); },"actual input occurrence");
        auto literal=test::native_rdd::make<e::exchange::ShuffleExchangeExec>(test::native_rdd::make<c::HashPartitioning>(
            c::Expression::Children{test::native_rdd::make<c::Literal>(d::Value::BIGINT(1))},4),scan);
        rejects([&] { backend->shuffle_exchange(literal,source); },"native Shuffle requires Single, Hash, completed Range or unkeyed RoundRobin");
        auto zero=test::native_rdd::make<e::exchange::ShuffleExchangeExec>(test::native_rdd::make<c::HashPartitioning>(c::Expression::Children{attrs[0]},0),scan);
        rejects([&] { backend->shuffle_exchange(zero,source); },"native Shuffle requires Single, Hash, completed Range or unkeyed RoundRobin");
        rejects([] { NativeShuffledRDDPartition bad(-1,std::make_shared<e::CoalescedPartitionSpec>(0,1)); },"valid index and specification");
        check(services->compilations==0 && splits.value()==1,"Hash qualification executed or resplit producer");
        auto compiled=compile_native_rdd_region(*wide);
        check(compiled.computation && services->compilations==1,"Hash boundary did not use actual closed native input compiler");
    });
    heap.collect();heap.close();
}
// Spark ShuffleExchangeExec.prepareShuffleDependency preserves the actual map
// domain and constructs an independent, complete reducer domain for Hash.
void exercise_partition_hash() {
    e::PlanningHeapHost heap;
    heap.invoke([&](e::PlanningOwnerAccess &) {
        auto thread_root=util::ThreadContext::bind_root();
        auto host=NativeSparkContext::create_native_safe([] { return util::CallSite{"partition Hash test","actual map/reducer domains"}; },
            NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
        auto services=Services::create(host);auto backend=test::native_rdd::backend(services);
        std::vector<NativeBatchPlanningRDD::Ptr> sources;
        for(const auto end:std::vector<int64_t>{0,9}) {
            auto plan=test::native_rdd::make<e::RangeExec>(test::native_rdd::make<c::Range>(
                0,end,1,std::optional<int32_t>{3},c::Range::get_output_attrs(),false),3);
            sources.push_back(test::native_rdd::cast<NativeBatchPlanningRDD>(backend->range(plan)));
        }
        d::DuckDB database(nullptr);
        auto connection=NativePlanningConnection::create(std::make_unique<d::Connection>(database));
        for(const auto query:std::vector<std::string>{"SELECT 1::BIGINT k WHERE false","SELECT * FROM (VALUES (1::BIGINT),(NULL),(1),(2)) t(k)"}) {
            auto result=connection.get()->Query(query);if(result->HasError())result->ThrowError();
            std::vector<d::unique_ptr<d::DataChunk>> chunks;
            while(auto chunk=result->Fetch())chunks.push_back(std::move(chunk));
            std::vector<std::reference_wrapper<d::DataChunk>> refs;
            for(auto &chunk:chunks)refs.emplace_back(*chunk);
            auto data=catalyst_local_relation_data(std::make_shared<NativeLocalRelationData>(connection,result->GetTypes(),refs));
            e::SparkPlan::Attributes attrs{test::native_rdd::make<c::AttributeReference>("k",d::LogicalType::BIGINT,true)};
            auto plan=test::native_rdd::make<e::LocalTableScanExec>(attrs,data,e::PlanningBorrow<const c::SparkDataStream>{},3);
            sources.push_back(test::native_rdd::cast<NativeBatchPlanningRDD>(backend->local_table_scan(plan)));
        }
        for(const auto &source:sources) {
            auto project=test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{
                test::native_rdd::make<c::Alias>(source->region()->output()[0],"renamed")},source->region());
            auto projected=test::native_rdd::cast<NativeBatchPlanningRDD>(backend->project(project,source));
            for(const auto &parent:std::vector<NativeBatchPlanningRDD::Ptr>{source,projected}) {
                const auto key=parent->region()->output()[0];
                auto hash=test::native_rdd::make<c::HashPartitioning>(c::Expression::Children{key,key},4);
                auto plan=test::native_rdd::make<e::exchange::ShuffleExchangeExec>(hash,parent->region());
                auto shuffled=test::native_rdd::cast<NativeShuffledPlanningRDD>(backend->shuffle_exchange(plan,parent));
                check(shuffled && shuffled->parent()==parent && shuffled->get_num_partitions()==4 &&
                    shuffled->dependency()->rdd()==parent->native_core(),"partition Hash changed actual map domain or reducer width");
                check(shuffled->hash_binding()->input_ordinals()==std::vector<uint32_t>{0,0},
                    "partition Hash lost actual repeated key occurrences");
                shuffled->hash_binding()->validate(*hash,parent->region()->output(),shuffled->input_schema());
                auto producer=compile_native_rdd_region(*parent);
                auto reader=compile_native_rdd_region(*shuffled);
                check(producer.computation && reader.computation && reader.ports.size()==1 &&
                    reader.output_layout->storage_schema()==producer.output_layout->storage_schema(),
                    "partition Hash failed to retain independently compiled producer/reader layouts");
            }
        }
    });
    heap.collect();heap.close();
}
void exercise(const TableDefinition &fixed) {
    e::PlanningHeapHost heap;
    std::vector<std::function<void()>> native_actions;
    e::PlanningRoot<const NativeRDDOutputLayout> output_root,narrow_root;
    std::weak_ptr<const NativeShuffleHandle> weak_handle;
    std::shared_ptr<const NativeShuffleHandle> retained_handle;
    std::weak_ptr<NativeShuffledRDD> weak_wide;
    heap.invoke([&](e::PlanningOwnerAccess &) {
        auto thread_root=util::ThreadContext::bind_root();
        auto host = NativeSparkContext::create_native_safe([] { return util::CallSite{"native Gather test","actual Shuffle lineage"}; },
            NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
        auto services = Services::create(host);
        auto backend = test::native_rdd::backend(services);
        auto splits = Counter::create();
        auto scan = physical_scan(fixed,splits);
        auto source = test::native_rdd::cast<NativeDataSourcePlanningRDD>(backend->data_source(scan));
        check(source && splits.value() == 1 && source->get_num_partitions() == 2,"actual Source split domain differs");
        auto wide_plan = test::native_rdd::make<e::exchange::ShuffleExchangeExec>(test::native_rdd::make<c::SinglePartition>(),scan);
        auto wide = test::native_rdd::cast<NativeShuffledPlanningRDD>(backend->shuffle_exchange(wide_plan,source));
        check(wide && !wide->hash_binding() && wide->parent() == source && wide->boundary_rdd() == wide,"real wide boundary differs");
        check(wide->dependency() && wide->handle(),"Gather has actual dependency and handle");
        check(wide->dependencies()->size() == 1 && wide->dependencies()->at(0).get() == wide->dependency().get(),
            "wide dependency was replaced with narrow metadata");
        check(wide->dependency()->rdd() == source->core() && !wide->dependency()->map_side_combine() &&
            !wide->dependency()->serializer() && !wide->dependency()->shuffle_writer_processor(),"native declaration invented Shuffle IO");
        wide->handle()->validate(wide->dependency());
        check(wide->handle()->num_partitions() == 1 && wide->handle()->dependency() == wide->dependency(),"registered handle mismatch");
        auto partitions = wide->partitions();
        check(partitions->size() == 1 && partitions->at(0)->index() == 0,"Gather partition domain differs");
        auto partition = std::dynamic_pointer_cast<const NativeShuffledRDDPartition>(partitions->at(0));
        check(bool(partition),"Gather lost typed reducer partition");
        e::require_single_coalesced_spec(*partition->spec());
        auto coalesced = std::dynamic_pointer_cast<const rdd::CoalescedPartitioner>(wide->partitioner());
        check(coalesced && coalesced->parent() == wide->dependency()->partitioner() &&
            coalesced->num_partitions() == 1 && coalesced->get_partition(std::any{}) == 0,"coalesced parent partitioner differs");
        check(wide->input_schema() == native_rdd_task_output_schema(*source),"sealed producer schema drifted");
        rejects([&] { wide->source_rdd(); },"no fixed source");
        rejects([&] { wide->scan_boundary(); },"no Scan");
        auto projected = test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{
            test::native_rdd::make<c::Alias>(wide_plan->output()[0],"duplicate"),
            test::native_rdd::make<c::Alias>(wide_plan->output()[0],"duplicate")},wide_plan);
        auto narrow = test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->project(projected,wide));
        check(narrow && narrow->parent() == wide && narrow->boundary_rdd() == wide &&
            narrow->partitions()->at(0) == partitions->at(0),"narrow-over-wide lineage differs");
        auto one = std::dynamic_pointer_cast<rdd::OneToOneDependency<d::DataChunk>>(narrow->dependencies()->at(0));
        check(one && one->rdd() == wide->core(),"narrow above Gather lost actual one-to-one dependency");
        auto checked = compile_native_rdd_region(*wide);
        check(checked.computation && checked.source_port == 1,"bare Exchange did not compile through its real boundary proxy");
        auto checked_narrow = compile_native_rdd_region(*narrow);
        check(checked_narrow.computation && services->compilations == 2 && splits.value() == 1,
            "whole-region compilation resplit or did not compile once per call");
        auto wide_core=test::native_rdd::export_core<NativeShuffledRDD>(wide);
        auto narrow_core=test::native_rdd::export_core<NativeNarrowRDD>(narrow);
        check(services->compilations==2,"Shuffle export compiled a new direct-compute domain");
        native_actions.push_back([wide_core,narrow_core,services] {
            const auto partitions=wide_core->partitions();
            check(partitions && partitions->size()==1 && partitions->at(0),"exported Gather has its one reducer partition");
            auto partition=partitions->at(0);
            const auto compiled_count=services->compilations;
            auto context=std::make_shared<Context>();
            rejects([&]{wide_core->compute(*partition,*context);},"actual local Shuffle IO");
            rejects([&]{narrow_core->compute(*partition,*context);},"actual local Shuffle IO");
            check(services->compilations==compiled_count,"missing Shuffle IO opened a compile session");
    });
    e::CoalescedPartitionSpec descriptive(-2,-2,99);
    check(descriptive.data_size == std::optional<int64_t>(99) &&
        e::CoalescedPartitionSpec(0,1) != e::CoalescedPartitionSpec(0,1,0) &&
        e::CoalescedPartitionSpec(0,1,9) == e::CoalescedPartitionSpec(0,1,9),"Coalesced Product metadata lost dataSize identity");
    rejects([&] { e::require_single_coalesced_spec(descriptive); },"ordinary CoalescedPartitionSpec");
    rdd::CoalescedPartitioner empty_description(wide->dependency()->partitioner(),{});
    check(empty_description.num_partitions() == 0,"coalesced descriptor constructor added a domain restriction");
    rejects([&] { e::require_single_coalesced_spec(UnknownSpec{}); },"ordinary CoalescedPartitionSpec");
    rejects([&] { e::require_single_coalesced_spec(e::CoalescedPartitionSpec(0,2)); },"ordinary CoalescedPartitionSpec");
    auto other = test::native_rdd::make<e::exchange::ShuffleExchangeExec>(test::native_rdd::make<c::RoundRobinPartitioning>(1),scan);
    rejects([&] { backend->shuffle_exchange(other,source); },"native Shuffle requires Single, Hash, completed Range or unkeyed RoundRobin");
    auto foreign = physical_scan(fixed,splits);
    auto foreign_source = backend->data_source(foreign);
    // Same schema does not identify an occurrence; use an ExprId-distinct alias child.
    auto alias = test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{
        test::native_rdd::make<c::Alias>(scan->output()[0],"other")},scan);
    auto wrong = test::native_rdd::make<e::exchange::ShuffleExchangeExec>(test::native_rdd::make<c::SinglePartition>(),alias);
    wrong->bind_rdd_backend(backend);
    rejects([&] { backend->shuffle_exchange(wrong,foreign_source); },"foreign RDD or changed output");
    // Execute uses the original physical callback, not a caller-constructed RDD graph.
    auto executable = wide_plan->clone(); executable->bind_rdd_backend(backend);
    check(bool(test::native_rdd::cast<NativeShuffledPlanningRDD>(executable->execute())),"ShuffleExchange doExecute did not delegate");
    weak_handle=wide->handle();retained_handle=wide->handle();weak_wide=wide->typed_core();
    auto access=e::CurrentAccess::get();
    output_root=access.export_root(checked.output_layout);
    narrow_root=access.export_root(checked_narrow.output_layout);
    });
    for(auto &action:native_actions)action();
    native_actions.clear();
    heap.collect();
    check(!weak_wide.expired() && retained_handle->dependency(),
        "compiled output layouts did not retain their actual RDD owner");
    output_root={};narrow_root={};heap.collect();
    check(weak_wide.expired() && !retained_handle->dependency(),"handle retained its dependency/parent cycle");
    retained_handle.reset();check(weak_handle.expired(),"unowned handle leaked");
    heap.close();
}
}

static void run_contract(int scenario) {
    auto binding=lemo::util::ThreadContext::bind_root();
    if(scenario==2){exercise_partition_hash();return;}
    Directory directory;
    DuckDBExecutor writer((directory.path/"writer").string());
    const auto a=directory.path/"a.parquet",b=directory.path/"b.parquet";
    writer.query("COPY (SELECT 1::BIGINT key, NULL::VARCHAR value) TO " + sql_string(a.string()) + " (FORMAT PARQUET)");
    writer.query("COPY (SELECT 2::BIGINT key, 'b'::VARCHAR value) TO " + sql_string(b.string()) + " (FORMAT PARQUET)");
    const auto fixed=discover_parquet_table({a,b});
    if(scenario==0)exercise(fixed);
    else if(scenario==1)exercise_hash(fixed);
    else throw std::invalid_argument("unknown Shuffle metadata scenario");
}

TEST(NativeShuffledRdd, GatherAndHashPartitionLineage) {
    EXPECT_NO_THROW(run_contract(0));
}

TEST(NativeShuffledRdd, HashBindingAndReducerIdentity) {
    EXPECT_NO_THROW(run_contract(1));
}

TEST(NativeShuffledRdd, PartitionHashMapAndReducerDomains) {
    EXPECT_NO_THROW(run_contract(2));
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
