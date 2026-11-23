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
#include "cspark/plan/physical_nodes.hpp"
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
class UnknownSpec final : public e::ShufflePartitionSpec {};
void exercise_hash(const TableDefinition &fixed) {
    auto host=std::make_shared<NativeSparkContext>([] { return util::CallSite{"native Hash test","actual Shuffle lineage"}; },
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    auto services=std::make_shared<Services>(host);auto backend=std::make_shared<NativeSparkPlanRDDBackend>(services);
    auto splits=std::make_shared<std::atomic<int>>(0);auto scan=physical_scan(fixed,splits);
    auto source=std::dynamic_pointer_cast<NativeDataSourceRDD>(backend->data_source(scan));
    const auto attrs=scan->output();check(attrs.size()==2 && attrs[1]->nullable(),"Hash fixture preserves nullable producer schema");
    auto hash=std::make_shared<c::HashPartitioning>(c::Expression::Children{attrs[0],attrs[1],attrs[0]},4);
    auto plan=std::make_shared<e::exchange::ShuffleExchangeExec>(hash,scan);
    auto wide=std::dynamic_pointer_cast<NativeShuffledRDD>(backend->shuffle_exchange(plan,source));
    const auto binding=wide->hash_binding();
    check(binding && binding->input_ordinals()==std::vector<uint32_t>{0,1,0} &&
        binding->key_expr_ids()==std::vector<c::ExprId>{attrs[0]->expr_id(),attrs[1]->expr_id(),attrs[0]->expr_id()},
        "Hash binding lost actual occurrence, key order or repetitions");
    binding->validate(*hash,attrs,wide->input_schema());
    check(binding->hash().physical_contract().engine_version==d::DuckDB::LibraryVersion() && binding->hash().physical_contract().algorithm=="duckdb_hash" &&
        binding->hash().physical_contract().bucket_mapping=="unsigned_hash_modulo" && binding->hash().physical_contract().key_types.size()==3 &&
        binding->hash().physical_contract().key_types[1].EqualsIncludingCollation(attrs[1]->data_type()),"Hash family/type facts differ from actual native producer");
    check(wide->dependency()->rdd()==source && wide->dependencies()->size()==1 &&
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
        auto spec=std::dynamic_pointer_cast<const e::CoalescedPartitionSpec>(part->spec());
        check(part->index()==i && spec->start_reducer_index==i && spec->end_reducer_index==i+1 &&
            coalesced->get_partition(std::any(i))==i,"Hash reader is not the original ordinary reducer spec");
    }
    // Original FinishAnalysis may leave a removed SubqueryAlias qualifier on
    // references. Binding must retain identity/type/metadata, not qualifier text.
    c::HashPartitioning qualified({attrs[0]->with_qualifier({"removed_alias"}),attrs[1],attrs[0]},4);
    binding->validate(qualified,attrs,wide->input_schema());
    check(binding->matches_key(0,*std::dynamic_pointer_cast<const c::AttributeReference>(qualified.expressions()[0])),
        "legal removed qualifier changed the sealed key occurrence");
    c::HashPartitioning conservative({attrs[0]->with_nullability(true),attrs[1],attrs[0]},4);
    binding->validate(conservative,attrs,wide->input_schema());
    auto changed_schema=wide->input_schema();changed_schema[1].nullable=false;
    rejects([&] { binding->validate(*hash,attrs,changed_schema); },"schema/partition count");
    auto other_attrs=attrs;other_attrs[0]=attrs[0]->with_expr_id(c::ExprId::new_expr_id());
    rejects([&] { binding->validate(*hash,other_attrs,wide->input_schema()); },"input occurrence");
    c::HashPartitioning reordered({attrs[1],attrs[0],attrs[0]},4);
    rejects([&] { binding->validate(reordered,attrs,wide->input_schema()); },"keys/family");
    c::HashPartitioning count({attrs[0],attrs[1],attrs[0]},5);
    rejects([&] { binding->validate(count,attrs,wide->input_schema()); },"schema/partition count");
    for(unsigned change=0;change<4;++change) {
        auto family=binding->hash().physical_contract();
        if(change==0) family.engine_version="another-version";
        if(change==1) family.algorithm="another-hash";
        if(change==2) family.bucket_mapping="signed-modulo";
        if(change==3) family.comparisons[0].collation="another-collation";
        check(!physical::same_hash_contract(binding->hash().physical_contract(),family),"Hash family mismatch accepted by shared proof");
    }
    auto bad_key=attrs[0]->with_expr_id(c::ExprId::new_expr_id());
    auto foreign=std::make_shared<e::exchange::ShuffleExchangeExec>(std::make_shared<c::HashPartitioning>(c::Expression::Children{bad_key},4),scan);
    rejects([&] { backend->shuffle_exchange(foreign,source); },"actual input occurrence");
    auto literal=std::make_shared<e::exchange::ShuffleExchangeExec>(std::make_shared<c::HashPartitioning>(
        c::Expression::Children{std::make_shared<c::Literal>(d::Value::BIGINT(1))},4),scan);
    rejects([&] { backend->shuffle_exchange(literal,source); },"AttributeReference");
    auto zero=std::make_shared<e::exchange::ShuffleExchangeExec>(std::make_shared<c::HashPartitioning>(c::Expression::Children{attrs[0]},0),scan);
    rejects([&] { backend->shuffle_exchange(zero,source); },"bucket count");
    rejects([] { NativeShuffledRDDPartition bad(1,std::make_shared<e::CoalescedPartitionSpec>(0,1)); },"ordinary CoalescedPartitionSpec");
    check(services->compilations==0 && *splits==1,"Hash qualification executed or resplit producer");
    auto compiled=compile_native_rdd_region(*wide);
    check(compiled.computation && services->compilations==1,"Hash boundary did not use actual closed native input compiler");
}
void exercise(const TableDefinition &fixed) {
    auto host = std::make_shared<NativeSparkContext>([] { return util::CallSite{"native Gather test","actual Shuffle lineage"}; },
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    auto services = std::make_shared<Services>(host);
    auto backend = std::make_shared<NativeSparkPlanRDDBackend>(services);
    auto splits = std::make_shared<std::atomic<int>>(0);
    auto scan = physical_scan(fixed,splits);
    auto source = std::dynamic_pointer_cast<NativeDataSourceRDD>(backend->data_source(scan));
    check(source && *splits == 1 && source->get_num_partitions() == 2,"actual Source split domain differs");
    auto wide_plan = std::make_shared<e::exchange::ShuffleExchangeExec>(std::make_shared<c::SinglePartition>(),scan);
    auto wide = std::dynamic_pointer_cast<NativeShuffledRDD>(backend->shuffle_exchange(wide_plan,source));
    check(wide && !wide->hash_binding() && wide->parent() == source && &wide->boundary_rdd() == wide.get(),"real wide boundary differs");
    check(wide->dependencies()->size() == 1 && wide->dependencies()->at(0).get() == wide->dependency().get(),
        "wide dependency was replaced with narrow metadata");
    check(wide->dependency()->rdd() == source && !wide->dependency()->map_side_combine() &&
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
    auto projected = std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{
        std::make_shared<c::Alias>(wide_plan->output()[0],"duplicate"),
        std::make_shared<c::Alias>(wide_plan->output()[0],"duplicate")},wide_plan);
    auto narrow = std::dynamic_pointer_cast<NativeNarrowRDD>(backend->project(projected,wide));
    check(narrow && narrow->parent() == wide && &narrow->boundary_rdd() == wide.get() &&
        narrow->partitions()->at(0) == partitions->at(0),"narrow-over-wide lineage differs");
    auto one = std::dynamic_pointer_cast<rdd::OneToOneDependency<d::DataChunk>>(narrow->dependencies()->at(0));
    check(one && one->rdd() == wide,"narrow above Gather lost actual one-to-one dependency");
    auto checked = compile_native_rdd_region(*wide);
    check(checked.computation && checked.source_port == 1,"bare Exchange did not compile through its real boundary proxy");
    auto checked_narrow = compile_native_rdd_region(*narrow);
    check(checked_narrow.computation && services->compilations == 2 && *splits == 1,
        "whole-region compilation resplit or did not compile once per call");
    auto context = std::make_shared<Context>();
    rejects([&] { wide->compute(*partition,*context); },"actual local Shuffle IO");
    rejects([&] { narrow->compute(*partition,*context); },"actual local Shuffle IO");
    check(services->compilations == 2,"missing Shuffle IO opened a compile session");
    e::CoalescedPartitionSpec descriptive(-2,-2,99);
    check(descriptive.data_size == std::optional<int64_t>(99) &&
        e::CoalescedPartitionSpec(0,1) != e::CoalescedPartitionSpec(0,1,0) &&
        e::CoalescedPartitionSpec(0,1,9) == e::CoalescedPartitionSpec(0,1,9),"Coalesced Product metadata lost dataSize identity");
    rejects([&] { e::require_single_coalesced_spec(descriptive); },"ordinary CoalescedPartitionSpec");
    rdd::CoalescedPartitioner empty_description(wide->dependency()->partitioner(),{});
    check(empty_description.num_partitions() == 0,"coalesced descriptor constructor added a domain restriction");
    rejects([&] { e::require_single_coalesced_spec(UnknownSpec{}); },"ordinary CoalescedPartitionSpec");
    rejects([&] { e::require_single_coalesced_spec(e::CoalescedPartitionSpec(0,2)); },"ordinary CoalescedPartitionSpec");
    auto other = std::make_shared<e::exchange::ShuffleExchangeExec>(std::make_shared<c::RoundRobinPartitioning>(1),scan);
    rejects([&] { backend->shuffle_exchange(other,source); },"SinglePartition");
    auto foreign = physical_scan(fixed,splits);
    auto foreign_source = backend->data_source(foreign);
    // Same schema does not identify an occurrence; use an ExprId-distinct alias child.
    auto alias = std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{
        std::make_shared<c::Alias>(scan->output()[0],"other")},scan);
    auto wrong = std::make_shared<e::exchange::ShuffleExchangeExec>(std::make_shared<c::SinglePartition>(),alias);
    rejects([&] { backend->shuffle_exchange(wrong,foreign_source); },"physical input");
    // Execute uses the original physical callback, not a caller-constructed RDD graph.
    auto executable = wide_plan->clone(); executable->bind_rdd_backend(backend);
    check(bool(std::dynamic_pointer_cast<NativeShuffledRDD>(executable->execute())),"ShuffleExchange doExecute did not delegate");
    auto weak_handle = std::weak_ptr<const NativeShuffleHandle>(wide->handle());
    auto retained_handle = wide->handle();
    const std::weak_ptr<NativeShuffledRDD> weak_wide=wide;
    one.reset(); narrow.reset(); wide.reset();
    check(!weak_wide.expired() && retained_handle->dependency(),
        "compiled output layouts did not retain their actual RDD owner");
    checked.output_layout.reset();checked_narrow.output_layout.reset();
    check(weak_wide.expired() && !retained_handle->dependency(),"handle retained its dependency/parent cycle");
    retained_handle.reset(); check(weak_handle.expired(),"unowned handle leaked");
}
}
int main() {
    fs::path directory;
    try {
        auto binding = cspark::util::ThreadContext::bind_root();
        auto pattern = (fs::temp_directory_path()/"cspark-native-gather-XXXXXX").string();
        if (!mkdtemp(pattern.data())) throw std::runtime_error("fixture directory"); directory = pattern;
        DuckDBExecutor writer((directory/"writer").string());
        auto a = directory/"a.parquet", b = directory/"b.parquet";
        writer.query("COPY (SELECT 1::BIGINT key, NULL::VARCHAR value) TO " + sql_string(a.string()) + " (FORMAT PARQUET)");
        writer.query("COPY (SELECT 2::BIGINT key, 'b'::VARCHAR value) TO " + sql_string(b.string()) + " (FORMAT PARQUET)");
        exercise(discover_parquet_table({a,b}));
        exercise_hash(discover_parquet_table({a,b}));
        fs::remove_all(directory);
        std::cout << "native Gather RDD metadata and boundary contracts passed\n"; return 0;
    } catch (const std::exception &error) {
        std::cerr << error.what() << " fixture retained: " << directory << '\n'; return 1;
    }
}
