#include "cspark/spark_task/native_window_rdd.hpp"
#include "cspark/native_planning/catalyst_ranking_window.hpp"
#include "cspark/native_planning/fixed_input.hpp"
#include "cspark/native_planning/task.hpp"
#include "cspark/execution/sort_exec.hpp"
#include "cspark/execution/basic_physical_operators.hpp"
#include "cspark/execution/limit.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/random_expressions.hpp"
#include "cspark/execution/datasources/v2/batch_scan_exec.hpp"
#include "cspark/execution/datasources/v2/v2_scan_relation_push_down.hpp"
#include "cspark/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/named_expression.hpp"
#include "cspark/rdd/native_spark_context.hpp"
#include "cspark/rdd/dependency.hpp"
#include "cspark/rdd/dynamic_variable.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/executor/native_plan.hpp"
#include "cspark/executor/output_writer.hpp"
#include "cspark/table/parquet.hpp"
#include <duckdb/planner/operator/logical_window.hpp>
#include <duckdb/planner/operator/logical_order.hpp>
#include <unistd.h>
#include <atomic>
#include <algorithm>
#include <iostream>

namespace {
using namespace cspark;
namespace c=catalyst;
namespace e=execution;
namespace d=duckdb;
namespace fs=std::filesystem;
void check(bool value,const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action,const std::string &text) {
    try { action(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(text)!=std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected native Window rejection: "+text);
}
class Compile final : public NativeRDDCompileSession {
public:
    Compile() : database_(nullptr),connection_(database_) {}
    d::Connection &connection() override { return connection_; }
private:
    d::DuckDB database_;
    d::Connection connection_;
};
class Services final : public NativeRDDPlanningServices {
public:
    explicit Services(std::shared_ptr<SparkContext> context) : context_(std::move(context)) {}
    std::shared_ptr<SparkContext> spark_context() const override { return context_; }
    std::unique_ptr<NativeRDDCompileSession> open_compile_session() const override {
        ++compilations;return std::make_unique<Compile>();
    }
    mutable int compilations=0;
private:
    const std::shared_ptr<SparkContext> context_;
};
class Context final : public TaskContextImpl {
public:
    explicit Context(int32_t partition=0,int32_t partitions=1) : TaskContextImpl(1,0,partition,701,0,partitions,{},std::make_shared<LocalProperties>(),{},{},1) {}
    std::vector<std::shared_ptr<metrics::source::Source>> get_metrics_sources(const std::string &) const override {
        throw std::logic_error("no metric provider in Window metadata fixture");
    }
    void register_accumulator(std::shared_ptr<util::AccumulatorV2Node>) override {
        throw std::logic_error("no accumulator provider in Window metadata fixture");
    }
};
std::shared_ptr<e::datasources::v2::BatchScanExec> scan(const TableDefinition &fixed,
        const std::shared_ptr<std::atomic<int>> &splits) {
    BoundRelation relation{13,"window_source","w",fixed};
    relation.definition.files.clear();relation.definition.object_uris.clear();
    relation.definition.file_statistics.clear();relation.definition.file_row_groups.clear();
    auto table=std::make_shared<NativeQueryTable>(relation,make_native_fixed_read_builder({{"window_source",fixed}},
        [splits](physical::SourcePartitionDomain domain) { ++*splits;return physical::fixed_source_domain_partitions(domain); }));
    const auto logical=c::DataSourceV2Relation::create(table);
    const auto prepared=e::datasources::v2::V2ScanRelationPushDown().apply(logical);
    const auto source=std::dynamic_pointer_cast<const c::DataSourceV2ScanRelation>(prepared);
    check(bool(source),"Window fixture did not obtain an actual fixed Scan");
    return std::make_shared<e::datasources::v2::BatchScanExec>(source->output(),source->scan(),
        e::SparkPlan::Expressions{},std::optional<c::SortOrder::Ordering>{},table);
}
// A public metadata-shaped definition is not the private native provider's
// signature/snapshot proof. The compiler must independently reject this one.
class ForeignRankingDefinition final : public c::NativeRankingWindowDefinition {
public:
    c::RankingWindowKind kind() const override { return c::RankingWindowKind::RowNumber; }
    const d::LogicalType &result_type() const override { return type_; }
    bool deterministic() const override { return true; }
    bool throwable() const override { return false; }
    bool equals(const c::NativeRankingWindowDefinition &other) const override { return this==&other; }
    size_t hash_code() const override { return 17; }
private:
    const d::LogicalType type_=d::LogicalType::BIGINT;
};
struct Built {
    std::shared_ptr<e::window::WindowExec> plan;
    std::shared_ptr<NativeWindowRDD> rdd;
    std::shared_ptr<std::atomic<int>> splits;
};
Built build(const TableDefinition &fixed,const std::shared_ptr<Services> &services,
        c::RankingWindowKind kind,bool descending=false,bool nulls_first=true,bool removed_qualifier=false) {
    auto splits=std::make_shared<std::atomic<int>>(0);
    auto source=scan(fixed,splits);
    auto connection=services->open_compile_session();
    CatalystExpressionCompiler compiler(connection->connection(),c::AttributeSeq(source->output()));
    auto primary=compiler.bind_order(std::make_shared<c::SortOrder>(removed_qualifier?source->output()[0]->with_qualifier({"removed_alias"}):source->output()[0],
        descending?c::SortDirection::descending():c::SortDirection::ascending(),
        nulls_first?c::NullOrdering::nulls_first():c::NullOrdering::nulls_last()));
    auto secondary=compiler.bind_order(std::make_shared<c::SortOrder>(removed_qualifier?source->output()[1]->with_qualifier({"removed_alias"}):source->output()[1],
        c::SortDirection::ascending(),c::NullOrdering::nulls_last()));
    c::SortOrder::Ordering full{primary,secondary};
    const auto orders=kind==c::RankingWindowKind::RowNumber?full:c::SortOrder::Ordering{primary};
    c::Expression::Children internal;
    for (const auto &order : orders) internal.push_back(order->child());
    std::shared_ptr<const c::RankingWindowFunction> raw;
    if (kind==c::RankingWindowKind::RowNumber) raw=std::make_shared<c::RowNumber>();
    else if (kind==c::RankingWindowKind::Rank) raw=std::make_shared<c::Rank>(internal);
    else raw=std::make_shared<c::DenseRank>(internal);
    auto function=bind_native_ranking_window(connection->connection(),raw);
    auto specification=std::make_shared<c::WindowSpecDefinition>(c::Expression::Children{},orders,
        std::make_shared<c::SpecifiedWindowFrame>(c::RowFrame,std::make_shared<c::UnboundedPreceding>(),std::make_shared<c::CurrentRow>()));
    auto expression=std::make_shared<c::WindowExpression>(function,specification);
    auto named=std::make_shared<c::Alias>(expression,"ranking");
    auto exchange=std::make_shared<e::exchange::ShuffleExchangeExec>(c::SinglePartition::instance(),source);
    auto sorted=std::make_shared<e::SortExec>(full,false,exchange);
    auto plan=std::make_shared<e::window::WindowExec>(e::window::WindowExec::NamedList{named},
        e::SparkPlan::Expressions{},orders,sorted);
    plan->bind_rdd_backend(std::make_shared<NativeSparkPlanRDDBackend>(services));
    auto rdd=std::dynamic_pointer_cast<NativeWindowRDD>(plan->execute());
    check(bool(rdd),"actual WindowExec did not delegate to NativeWindowRDD");
    return {std::move(plan),std::move(rdd),std::move(splits)};
}
Built build_hash(const TableDefinition &fixed,const std::shared_ptr<Services> &services,
        c::RankingWindowKind kind,bool composite) {
    auto splits=std::make_shared<std::atomic<int>>(0);auto source=scan(fixed,splits);
    auto session=services->open_compile_session();
    CatalystExpressionCompiler compiler(session->connection(),c::AttributeSeq(source->output()));
    const auto attrs=source->output();check(attrs.size()==4,"Hash Window fixture requires four actual columns");
    check(attrs[0]->qualifier().empty() && attrs[1]->qualifier().empty(),
        "Hash Window fixture must use actual unqualified source output");
    // Model FinishAnalysis: bound partition/Hash keys retain the removed
    // SubqueryAlias qualifier while the real fixed-source output has none.
    const auto partition_attribute=[&](size_t i) {return attrs[i]->with_qualifier({"removed_hash_alias"});};
    c::Expression::Children partition{partition_attribute(0)};if(composite)partition.push_back(partition_attribute(1));
    const auto order=[&](size_t i) {return compiler.bind_order(std::make_shared<c::SortOrder>(
        i==0 || (composite && i==1)?partition_attribute(i):attrs[i],
        c::SortDirection::ascending(),c::NullOrdering::nulls_first()));};
    c::SortOrder::Ordering full{order(0)};if(composite)full.push_back(order(1));
    full.push_back(order(2));full.push_back(order(3));if(!composite)full.push_back(order(1));
    c::SortOrder::Ordering orders{order(2)};
    if(kind==c::RankingWindowKind::RowNumber) {orders.push_back(order(3));if(!composite)orders.push_back(order(1));}
    c::Expression::Children internal;for(const auto &key:orders)internal.push_back(key->child());
    std::shared_ptr<const c::RankingWindowFunction> raw;
    if(kind==c::RankingWindowKind::RowNumber)raw=std::make_shared<c::RowNumber>();
    else if(kind==c::RankingWindowKind::Rank)raw=std::make_shared<c::Rank>(internal);
    else raw=std::make_shared<c::DenseRank>(internal);
    const auto function=bind_native_ranking_window(session->connection(),raw);
    auto spec=std::make_shared<c::WindowSpecDefinition>(partition,orders,
        std::make_shared<c::SpecifiedWindowFrame>(c::RowFrame,std::make_shared<c::UnboundedPreceding>(),std::make_shared<c::CurrentRow>()));
    auto alias=std::make_shared<c::Alias>(std::make_shared<c::WindowExpression>(function,spec),"ranking");
    auto exchange=std::make_shared<e::exchange::ShuffleExchangeExec>(std::make_shared<c::HashPartitioning>(partition,9),source);
    auto sorted=std::make_shared<e::SortExec>(full,false,exchange);
    auto plan=std::make_shared<e::window::WindowExec>(e::window::WindowExec::NamedList{alias},partition,orders,sorted);
    plan->bind_rdd_backend(std::make_shared<NativeSparkPlanRDDBackend>(services));
    auto rdd=std::dynamic_pointer_cast<NativeWindowRDD>(plan->execute());check(bool(rdd),"Hash Window lost actual RDD");
    return {std::move(plan),std::move(rdd),std::move(splits)};
}
using Rows=std::vector<std::string>;
Rows rows(d::QueryResult &result) {
    if (result.HasError()) result.ThrowError();
    Rows output;
    while (auto chunk=result.Fetch()) for (d::idx_t row=0;row<chunk->size();++row) {
        std::string text;
        for (d::idx_t column=0;column<chunk->ColumnCount();++column) {
            if (column) text+='|';
            const auto value=chunk->GetValue(column,row);text+=value.IsNull()?"NULL":value.ToString();
        }
        output.push_back(std::move(text));
    }
    return output;
}
void native_shape(d::LogicalOperator &root,size_t order_width=2) {
    bool restored=false,window=false;
    const auto contains_window=[&](const auto &self,d::LogicalOperator &node)->bool {
        if (node.type==d::LogicalOperatorType::LOGICAL_WINDOW) return true;
        for (auto &child : node.children) if (self(self,*child)) return true;
        return false;
    };
    const auto visit=[&](const auto &self,d::LogicalOperator &node)->void {
        if (node.type==d::LogicalOperatorType::LOGICAL_ORDER_BY && node.children.size()==1 &&
            contains_window(contains_window,*node.children[0])) {
            restored=true;
            check(node.Cast<d::LogicalOrder>().orders.size()==order_width,"Window dropped stronger trailing child ordering");
        }
        window|=node.type==d::LogicalOperatorType::LOGICAL_WINDOW;
        for (auto &child : node.children) self(self,*child);
    };
    visit(visit,root);
    check(window && restored,"native Window did not retain real Window plus full output Order");
}
NativeRDDRegionSelection window_consumer_selection(const std::shared_ptr<NativeBatchRDD> &root,
        const std::shared_ptr<NativeWindowRDD> &window) {
    auto node=root->region();const NativeBatchRDD *current=root.get();
    while(current!=window.get()) {
        const auto narrow=dynamic_cast<const NativeNarrowRDD *>(current);
        check(narrow && node->children().size()==1,"Window consumer fixture lost actual lineage");
        node=node->children()[0];current=narrow->parent().get();
    }
    return {root,{{node,window,native_rdd_task_output_schema(*window),NativeRDDRegionInputRole::Boundary}}};
}
void consumers(const TableDefinition &fixed,const fs::path &directory,const std::shared_ptr<Services> &services,
        d::Connection &oracle,const std::string &input) {
    auto built=build(fixed,services,c::RankingWindowKind::Rank);
    const auto window=built.rdd;const auto output=window->region()->output();
    auto backend=std::make_shared<NativeSparkPlanRDDBackend>(services);
    check(native_window_input(*window)==window.get() && !native_window_input(*window->parent()),
        "Window lookup changed unrelated actual Sort lineage");
    const auto common=directory/"window-common.parquet";
    auto copied=oracle.Query("COPY (SELECT key AS __native_rdd_slot_1,value AS __native_rdd_slot_2,"
        "rank() OVER (ORDER BY key ASC NULLS FIRST) AS __native_rdd_slot_3 FROM "+input+
        " ORDER BY key ASC NULLS FIRST,value ASC NULLS LAST) TO "+sql_string(common.string())+" (FORMAT PARQUET)");
    if(copied->HasError())copied->ThrowError();
    size_t run=0;
    const auto execute=[&](const std::shared_ptr<NativeBatchRDD> &root,const std::string &query) {
        check(native_window_input(*root)==window.get() && *root->partitions()==*window->partitions(),
            "Window consumer changed actual complete Single domain");
        auto selection=window_consumer_selection(root,window);
        auto compiled=compile_native_rdd_region(selection);
        check(compiled.output_layout->owner()==root && compiled.computation->fragment().sources.size()==1 &&
            compiled.computation->fragment().sources[0].schema==native_rdd_task_output_schema(*window) &&
            !compiled.computation->fragment().window,
            "Window consumer lost complete common cut or recomputed Window");
        rejects([&]{compiled.output_layout->validate(*window,compiled.computation->fragment().output_schema);},"actual RDD owner");
        rejects([&]{compile_native_rdd_region(*root);},"actual Window computed cutoff");
        auto wrong=selection;wrong.inputs[0].boundary=window->region();
        rejects([&]{compile_native_rdd_region(wrong);},"actual complete common computed cutoff");
        wrong=selection;wrong.inputs[0].boundary=selection.inputs[0].boundary->clone();
        rejects([&]{compile_native_rdd_region(wrong);},"actual complete common computed cutoff");
        wrong=selection;wrong.inputs[0].storage_schema->pop_back();
        rejects([&]{compile_native_rdd_region(wrong);},"actual complete common computed cutoff");
        wrong=selection;wrong.inputs[0].role=NativeRDDRegionInputRole::OrderedLocalInput;
        rejects([&]{compile_native_rdd_region(wrong);},"actual complete common computed cutoff");
        auto foreign=build(fixed,services,c::RankingWindowKind::Rank);
        wrong=selection;wrong.inputs[0].owner=foreign.rdd;
        rejects([&]{compile_native_rdd_region(wrong);},"actual complete common computed cutoff");
        const auto before=services->compilations;auto context=std::make_shared<Context>();
        rejects([&]{root->compute(*root->partitions()->front(),*context);},"use Worker EP execution");
        check(services->compilations==before,"Window consumer direct compute opened compiler");
        NativeFileInput file;file.port=compiled.source_port;file.locations={common.string()};
        const auto checked=compiled.computation;
        auto engine=std::make_shared<DuckDBExecutor>((directory/("upper-"+std::to_string(run++))).string());
        DuckDBPlan native{[checked,file](d::Connection &connection) {
            return restore_native_task(connection,checked->fragment(),{file},{},checked);
        }};
        auto stream=NativeQueryStream::open(engine,native);Rows actual;
        while(auto chunk=stream->fetch())for(d::idx_t row=0;row<chunk->size();++row) {
            std::string text;
            for(d::idx_t column=0;column<chunk->ColumnCount();++column) {
                if(column)text+='|';const auto value=chunk->GetValue(column,row);
                text+=value.IsNull()?"NULL":value.ToString();
            }
            actual.push_back(std::move(text));
        }
        auto result=oracle.Query(query);auto expected=rows(*result);
        // Upper fragments receive an unordered EP common input. Compare bags;
        // the original Window body separately proves full ordering restoration.
        std::sort(actual.begin(),actual.end());std::sort(expected.begin(),expected.end());
        check(actual==expected,"Window upper P/F differs from native oracle");
    };
    const auto common_sql="read_parquet("+sql_string(common.string())+")";
    auto direct_node=std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{
        std::make_shared<c::Alias>(output[2],"r"),output[1],output[0],output[1]},window->region());
    auto direct=std::dynamic_pointer_cast<NativeBatchRDD>(backend->project(direct_node,window));
    execute(direct,"SELECT __native_rdd_slot_3,__native_rdd_slot_2,__native_rdd_slot_1,__native_rdd_slot_2 FROM "+common_sql);
    auto filter_node=std::make_shared<e::FilterExec>(std::make_shared<c::IsNotNull>(direct_node->output()[2]),direct_node);
    auto filter=std::dynamic_pointer_cast<NativeBatchRDD>(backend->filter(filter_node,direct));
    auto final_node=std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{filter_node->output()[0],filter_node->output()[1]},filter_node);
    auto final=std::dynamic_pointer_cast<NativeBatchRDD>(backend->project(final_node,filter));
    execute(final,"SELECT __native_rdd_slot_3,__native_rdd_slot_2 FROM "+common_sql+" WHERE __native_rdd_slot_1 IS NOT NULL");
    for(const auto ordinal:{size_t(1),size_t(2)}) {
        auto node=std::make_shared<e::FilterExec>(std::make_shared<c::IsNull>(output[ordinal]),window->region());
        auto root=std::dynamic_pointer_cast<NativeBatchRDD>(backend->filter(node,window));
        execute(root,"SELECT * FROM "+common_sql+" WHERE __native_rdd_slot_"+std::to_string(ordinal+1)+" IS NULL");
        check(root->get_num_partitions()==1,"empty Window filter erased positive Single partition");
    }
    auto rank_filter_node=std::make_shared<e::FilterExec>(std::make_shared<c::IsNotNull>(output[2]),window->region());
    auto rank_filter=std::dynamic_pointer_cast<NativeBatchRDD>(backend->filter(rank_filter_node,window));
    execute(rank_filter,"SELECT * FROM "+common_sql+" WHERE __native_rdd_slot_3 IS NOT NULL");
    auto empty_node=std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{},window->region());
    auto empty=std::dynamic_pointer_cast<NativeBatchRDD>(backend->project(empty_node,window));
    auto empty_compiled=compile_native_rdd_region(window_consumer_selection(empty,window));
    check(empty_compiled.output_layout->owner()==empty && empty_compiled.output_layout->business_to_storage().empty() &&
        empty_compiled.output_layout->row_carrier_ordinal() && empty->get_num_partitions()==1 &&
        empty_compiled.computation->fragment().sources[0].schema==native_rdd_task_output_schema(*window),
        "zero-column Window Project lost actual root row-domain proof or complete input");
    auto random=std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{
        std::make_shared<c::Alias>(c::Rand::from_seed(19),"random")},window->region());
    rejects([&]{backend->project(random,window);},"deterministic Project/Filter consumers");
    auto limit=std::make_shared<e::LocalLimitExec>(1,direct->region());
    rejects([&]{backend->limit(limit,direct);},"Project/Filter consumers");
    auto sorted=std::make_shared<e::SortExec>(built.plan->order_spec(),false,window->region());
    rejects([&]{backend->sort(sorted,window);},"Project/Filter consumers");
    auto foreign_services=std::make_shared<Services>(services->spark_context());
    auto foreign_backend=std::make_shared<NativeSparkPlanRDDBackend>(foreign_services);
    rejects([&]{foreign_backend->project(direct_node,window);},"same-query parent");
    // Deliberately distinct nullable slots with equal IDs: native reference
    // binding selects the first, so a Filter cannot refine the second slot.
    auto duplicate_node=std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{
        output[0],std::make_shared<c::Alias>(output[1],"other",output[0]->expr_id())},window->region());
    auto duplicate=std::dynamic_pointer_cast<NativeBatchRDD>(backend->project(duplicate_node,window));
    auto ambiguous_node=std::make_shared<e::FilterExec>(std::make_shared<c::IsNotNull>(duplicate_node->output()[1]),duplicate_node);
    auto ambiguous=std::dynamic_pointer_cast<NativeBatchRDD>(backend->filter(ambiguous_node,duplicate));
    rejects([&]{native_window_input(*ambiguous);},"duplicate-ExprId nullable refinement");
    rejects([&]{compile_native_rdd_region(window_consumer_selection(ambiguous,window));},"duplicate-ExprId nullable refinement");
    std::weak_ptr<NativeBatchRDD> escaped_owner;
    NativeRDDCompiledRegion escaped;
    {
        auto temporary_node=std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{output[2]},window->region());
        auto temporary=std::dynamic_pointer_cast<NativeBatchRDD>(backend->project(temporary_node,window));
        escaped_owner=temporary;escaped=compile_native_rdd_region(window_consumer_selection(temporary,window));
    }
    check(!escaped_owner.expired(),"upper Window output layout lost actual root");
    escaped.output_layout.reset();
    check(escaped_owner.expired(),"pure upper Window fragment retained released planning owner");
}
void hash_windows(const fs::path &directory) {
    const auto file=directory/"hash-source.parquet";
    DuckDBExecutor router((directory/"hash-router").string());
    router.query("COPY (SELECT * FROM (VALUES (1::BIGINT,10::BIGINT,2::BIGINT,9::BIGINT),"
        "(1,10,2,1),(1,10,1,NULL),(1,11,2,5),(1,11,2,5),(NULL,10,0,7),(NULL,10,0,6),"
        "(2,NULL,1,3),(2,NULL,1,2),(2,NULL,NULL,1))t(g1,g2,key,payload)) TO "+sql_string(file.string())+" (FORMAT PARQUET)");
    const auto fixed=discover_parquet_table({file});
    auto host=std::make_shared<NativeSparkContext>([]{return util::CallSite{"Hash Window unit","actual complete buckets"};},
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    auto services=std::make_shared<Services>(host);auto backend=std::make_shared<NativeSparkPlanRDDBackend>(services);
    d::DuckDB database(nullptr);d::Connection oracle(database);
    size_t scenario=0;
    for(const bool composite:{false,true})for(const auto kind:{c::RankingWindowKind::RowNumber,c::RankingWindowKind::Rank,c::RankingWindowKind::DenseRank}) {
        auto built=build_hash(fixed,services,kind,composite);const auto window=built.rdd;
        const auto sort=std::dynamic_pointer_cast<NativeNarrowRDD>(window->parent());
        const auto shuffle=std::dynamic_pointer_cast<NativeShuffledRDD>(sort->parent());
        const auto binding=window->window_binding()->hash_binding();
        const auto ordinals=composite?std::vector<uint32_t>{0,1}:std::vector<uint32_t>{0};
        check(binding && binding==shuffle->hash_binding() && binding->input_ordinals()==ordinals &&
            binding->hash().physical_contract().algorithm=="duckdb_hash" &&
            binding->hash().physical_contract().bucket_mapping=="unsigned_hash_modulo" &&
            binding->hash().physical_contract().key_types.size()==ordinals.size() && !window->partitioner() && *built.splits==1,
            "Hash Window replaced its unique actual native hash owner/family");
        const auto parts=window->partitions();check(parts->size()==9 && *parts==*sort->partitions() && *parts==*shuffle->partitions(),
            "Hash Window changed complete ordinary bucket partition objects");
        const auto dependency=std::dynamic_pointer_cast<rdd::OneToOneDependency<d::DataChunk>>(window->dependencies()->front());
        for(int32_t i=0;i<9;++i) {
            const auto actual=std::dynamic_pointer_cast<const NativeShuffledRDDPartition>(parts->at(size_t(i)));
            const auto spec=std::dynamic_pointer_cast<const e::CoalescedPartitionSpec>(actual->spec());
            check(actual && actual->index()==i && actual->spec()==shuffle->partition_specs()[size_t(i)] &&
                spec->start_reducer_index==i && spec->end_reducer_index==i+1 &&
                dependency && dependency->rdd()==sort && dependency->get_parents(i)==std::vector<int32_t>{i},
                "Hash Window lost actual complete bucket/OneToOne mapping");
            const auto before=services->compilations;auto context=std::make_shared<Context>(i,9);
            rejects([&]{window->compute(*actual,*context);},"use Worker EP execution");
            check(services->compilations==before,"Hash Window direct compute opened compiler/executor");
            NativeShuffledRDDPartition foreign(i,actual->spec());
            rejects([&]{window->compute(foreign,*context);},"foreign partition/TaskContext");
            if(i) {
                auto wrong_context=std::make_shared<Context>(0,9);
                rejects([&]{window->compute(*actual,*wrong_context);},"foreign partition/TaskContext");
            }
        }
        auto compiled=compile_native_rdd_region(*window);const auto checked=compiled.computation;
        check(checked->fragment().window && !checked->fragment().window_frames && !checked->fragment().composition &&
            checked->fragment().partitioning.scope==NativePartitionScope::HashWindow &&
            checked->fragment().partitioning.keys.size()==ordinals.size() && checked->fragment().format_version==(composite?55:8) &&
            compiled.output_layout->owner()==window && compiled.output_layout->storage_schema().size()==5,
            "Hash Window lost original scalar/composite native codec or actual common layout");
        // Task inputs are the actual declared typed compilation cut. Hash body
        // includes its real Sort, so HashWindow reads the original Shuffle;
        // it never asks the Task validator to trust a keyed Narrow edge.
        const auto inputs=window->task_inputs();check(inputs.size()==1 && inputs[0].owner==shuffle &&
            inputs[0].boundary==window->region()->children()[0]->children()[0],
            "Hash Window did not bind its actual complete Hash Shuffle cutoff");
        const NativeRDDRegionSelection selection{window,{{inputs[0].boundary,shuffle,
            shuffle->input_schema(),NativeRDDRegionInputRole::Boundary}}};
        auto wrong=selection;wrong.inputs[0].storage_schema->pop_back();
        rejects([&]{compile_native_rdd_region(wrong);},"actual complete Hash Shuffle cutoff");
        wrong=selection;wrong.inputs[0].role=NativeRDDRegionInputRole::OrderedLocalInput;
        rejects([&]{compile_native_rdd_region(wrong);},"actual complete Hash Shuffle cutoff");
        wrong=selection;wrong.inputs[0].owner=sort;wrong.inputs[0].boundary=window->region()->children()[0];
        rejects([&]{compile_native_rdd_region(wrong);},"actual complete Hash Shuffle cutoff");
        wrong=selection;wrong.inputs[0].boundary=inputs[0].boundary->clone();
        rejects([&]{compile_native_rdd_region(wrong);},"actual complete Hash Shuffle cutoff");
        auto other=build_hash(fixed,services,kind,composite);
        wrong=selection;wrong.inputs[0].owner=std::dynamic_pointer_cast<NativeNarrowRDD>(other.rdd->parent())->parent();
        rejects([&]{compile_native_rdd_region(wrong);},"actual complete Hash Shuffle cutoff");
        auto foreign_services=std::make_shared<Services>(host);
        auto foreign_backend=std::make_shared<NativeSparkPlanRDDBackend>(foreign_services);
        rejects([&]{foreign_backend->window(built.plan,window->parent());},"actual same-query child");
        check(foreign_services->compilations==0,"foreign Hash Window parent opened compiler");
        rejects([&]{window->window_binding()->validate(*other.plan,*window->parent());},"immutable actual plan/parent");
        rejects([&]{NativeShuffledRDDPartition bad(0,std::make_shared<e::CoalescedPartitionSpec>(0,2));},
            "ordinary CoalescedPartitionSpec");
        if(composite) {
            auto reversed_partition=built.plan->partition_spec();std::reverse(reversed_partition.begin(),reversed_partition.end());
            auto reversed_orders=std::dynamic_pointer_cast<const e::SortExec>(window->parent()->region())->sort_order();
            std::swap(reversed_orders[0],reversed_orders[1]);
            auto reversed_sort=std::make_shared<e::SortExec>(reversed_orders,false,shuffle->region());
            auto reversed_parent=backend->sort(reversed_sort,shuffle);
            const auto alias=std::dynamic_pointer_cast<const c::Alias>(built.plan->window_expressions()[0]);
            const auto expression=std::dynamic_pointer_cast<const c::WindowExpression>(alias->child());
            auto reversed_spec=std::make_shared<c::WindowSpecDefinition>(reversed_partition,built.plan->order_spec(),
                expression->window_spec()->frame_specification());
            auto reversed_window=std::make_shared<e::window::WindowExec>(e::window::WindowExec::NamedList{
                std::make_shared<c::Alias>(std::make_shared<c::WindowExpression>(expression->window_function(),reversed_spec),"reversed")},
                reversed_partition,built.plan->order_spec(),reversed_sort);
            const auto before=services->compilations;
            rejects([&]{backend->window(reversed_window,reversed_parent);},"exact Hash input occurrence");
            check(services->compilations==before,"wrong ordered Hash tuple opened Window compiler");
        }
        auto restored=restore_native_task_plan(oracle,checked->fragment());native_shape(*restored.root,4);
        size_t actual_orders=0;
        const auto count_orders=[&](const auto &self,const d::LogicalOperator &node)->void {
            actual_orders+=node.type==d::LogicalOperatorType::LOGICAL_ORDER_BY;
            for(const auto &child:node.children)self(self,*child);
        };
        count_orders(count_orders,*restored.root);
        check(actual_orders==2,"Hash Window body lost actual inner Sort or complete outer restoration");
        auto projected_node=std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{
            std::make_shared<c::Alias>(window->region()->output()[4],"rank_only")},window->region());
        auto projected=std::dynamic_pointer_cast<NativeBatchRDD>(backend->project(projected_node,window));
        auto filtered_node=std::make_shared<e::FilterExec>(std::make_shared<c::IsNotNull>(projected_node->output()[0]),projected_node);
        auto filtered=std::dynamic_pointer_cast<NativeBatchRDD>(backend->filter(filtered_node,projected));
        auto upper=compile_native_rdd_region(window_consumer_selection(filtered,window));
        check(native_window_input(*filtered)==window.get() && *filtered->partitions()==*parts &&
            upper.output_layout->owner()==filtered && upper.computation->fragment().sources[0].schema.size()==5,
            "Hash Window upper P/F lost complete real bucket domain/common schema");
        const auto before_upper=services->compilations;auto upper_context=std::make_shared<Context>(8,9);
        rejects([&]{filtered->compute(*parts->at(8),*upper_context);},"use Worker EP execution");
        check(services->compilations==before_upper,"upper Hash Window direct compute opened compiler/executor");
        // Route with the production native writer's actual Hash/CombineHash and
        // unsigned modulo implementation; never guess bucket IDs from SQL.
        std::vector<fs::path> routes;for(int32_t i=0;i<9;++i)
            routes.push_back(directory/("hash-"+std::to_string(scenario)+"-"+std::to_string(i)+".parquet"));
        std::vector<size_t> hash_columns(ordinals.begin(),ordinals.end());
        ParquetOutputWriter writer(router,shuffle->input_schema(),routes,{},false,false,PartitionWriteMode::Immediate,hash_columns);
        router.query("SELECT g1,g2,key,payload FROM read_parquet("+sql_string(file.string())+")",[&](duckdb_data_chunk chunk) {
            writer.append(chunk);return true;
        });
        const auto written=writer.finish();check(written.size()==9,"Hash writer changed bucket count");
        const std::string a="__native_rdd_slot_1",b="__native_rdd_slot_2",k="__native_rdd_slot_3",v="__native_rdd_slot_4";
        const auto full=a+" ASC NULLS FIRST,"+(composite?b+" ASC NULLS FIRST,":"")+k+" ASC NULLS FIRST,"+
            v+" ASC NULLS FIRST"+(composite?"":","+b+" ASC NULLS FIRST");
        Rows observed;size_t empty=0;uint64_t routed_rows=0;
        for(size_t i=0;i<written.size();++i) {
            routed_rows+=written[i].rows;empty+=written[i].rows==0;
            NativeFileInput native_input;native_input.port=compiled.source_port;native_input.locations={routes[i].string()};
            auto executor=std::make_shared<DuckDBExecutor>((directory/("hash-worker-"+std::to_string(scenario)+"-"+std::to_string(i))).string());
            DuckDBPlan native{[checked,native_input](d::Connection &connection) {
                return restore_native_task(connection,checked->fragment(),{native_input},{},checked);
            }};
            auto stream=NativeQueryStream::open(executor,native);Rows actual_keys;
            while(auto chunk=stream->fetch())for(d::idx_t row=0;row<chunk->size();++row) {
                std::string text;
                for(d::idx_t column=0;column<chunk->ColumnCount();++column) {
                    if(column)text+='|';const auto value=chunk->GetValue(column,row);text+=value.IsNull()?"NULL":value.ToString();
                    if(column==3)actual_keys.push_back(text);
                }
                observed.push_back(std::move(text));
            }
            auto keys=oracle.Query("SELECT * FROM read_parquet("+sql_string(routes[i].string())+") ORDER BY "+full);
            check(actual_keys==rows(*keys),"partitioned Window failed to restore complete stronger bucket ordering");
        }
        check(routed_rows==10 && empty>0 && parts->size()==9,"empty native Hash bucket erased its actual positive domain");
        const auto function=kind==c::RankingWindowKind::RowNumber?"row_number":kind==c::RankingWindowKind::Rank?"rank":"dense_rank";
        const auto order=std::string("key ASC NULLS FIRST")+(kind==c::RankingWindowKind::RowNumber?
            ",payload ASC NULLS FIRST"+std::string(composite?"":",g2 ASC NULLS FIRST"):"");
        auto result=oracle.Query("SELECT g1,g2,key,payload,"+std::string(function)+"() OVER (PARTITION BY g1"+
            (composite?",g2":"")+" ORDER BY "+order+") FROM read_parquet("+sql_string(file.string())+")");
        auto expected=rows(*result);std::sort(observed.begin(),observed.end());std::sort(expected.begin(),expected.end());
        check(observed==expected,"Hash Window native bucket bag differs from independent full-input partition ranking");
        ++scenario;
    }
    check(scenario==6,"Hash Window scalar/tuple ranking matrix changed");
    std::weak_ptr<NativeWindowRDD> escaped_owner;NativeRDDCompiledRegion escaped;
    {
        auto temporary=build_hash(fixed,services,c::RankingWindowKind::DenseRank,true);
        escaped_owner=temporary.rdd;escaped=compile_native_rdd_region(*temporary.rdd);
    }
    check(!escaped_owner.expired(),"Hash Window layout lost actual root planning owner");
    escaped.output_layout.reset();
    check(escaped_owner.expired(),"pure Hash Window computation retained released planning owner");
}
void exercise(const TableDefinition &fixed,const fs::path &directory) {
    auto host=std::make_shared<NativeSparkContext>([]{return util::CallSite{"Window unit","actual global ranking input"};},
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    auto services=std::make_shared<Services>(host);
    d::DuckDB oracle_database(nullptr);d::Connection oracle(oracle_database);
    const auto input="read_parquet(["+sql_string((directory/"a.parquet").string())+","+
        sql_string((directory/"b.parquet").string())+"])";
    size_t run=0;
    for (const auto kind : {c::RankingWindowKind::RowNumber,c::RankingWindowKind::Rank,c::RankingWindowKind::DenseRank})
    for (const bool descending : {false,true}) {
        const bool first=!descending;
        auto built=build(fixed,services,kind,descending,first,true);
        auto rdd=built.rdd;const auto parent=rdd->parent();
        check(rdd->partitions()->size()==1 && rdd->partitions()->front()==parent->partitions()->front() &&
            rdd->dependencies()->size()==1 && !rdd->partitioner() && *built.splits==1,
            "Window replaced its complete actual Single partition or rediscovered input");
        const auto dependency=std::dynamic_pointer_cast<cspark::rdd::OneToOneDependency<d::DataChunk>>(rdd->dependencies()->front());
        check(dependency && dependency->rdd()==parent && dependency->get_parents(0)==std::vector<int32_t>{0},
            "Window lost the original OneToOne dependency");
        rdd->validate();rdd->window_binding()->validate(*built.plan,*parent);
        auto compiled=compile_native_rdd_region(*rdd);
        const auto &fragment=compiled.computation->fragment();
        check(fragment.format_version==8 && fragment.window && !fragment.window_frames && !fragment.composition &&
            fragment.partitioning.scope==NativePartitionScope::Single && fragment.sources.size()==1 && compiled.ports.size()==1 &&
            compiled.output_layout->owner()==rdd && fragment.sources[0].schema==rdd->window_binding()->input_layout()->storage_schema() &&
            fragment.output_schema.size()==3 && fragment.output_schema.back().type.kind==TypeKind::BigInt && !fragment.output_schema.back().nullable,
            "Window lost its existing Single format8 capability or actual root layout");
        const auto request=NativeRDDRegionSelection{rdd,{{rdd->region()->children()[0],parent,
            native_rdd_task_output_schema(*parent),NativeRDDRegionInputRole::Boundary}}};
        check(compile_native_rdd_region(request).computation->fragment().window,"explicit Window cutoff failed");
        auto restored=restore_native_task_plan(oracle,fragment);native_shape(*restored.root);
        const auto order="key "+std::string(descending?"DESC":"ASC")+(first?" NULLS FIRST":" NULLS LAST");
        const auto full=order+",value ASC NULLS LAST";
        const auto prepared=directory/("sorted-"+std::to_string(run)+".parquet");
        auto copied=oracle.Query("COPY (SELECT key AS __native_rdd_slot_1,value AS __native_rdd_slot_2 FROM "+input+
            " ORDER BY "+full+") TO "+sql_string(prepared.string())+" (FORMAT PARQUET)");
        if (copied->HasError()) copied->ThrowError();
        NativeFileInput file;file.port=compiled.source_port;file.locations={prepared.string()};
        const auto checked=compiled.computation;
        auto engine=std::make_shared<DuckDBExecutor>((directory/("native-"+std::to_string(run))).string());
        DuckDBPlan execution{[checked,file](d::Connection &connection) {
            return restore_native_task(connection,checked->fragment(),{file},{},checked);
        }};
        auto stream=NativeQueryStream::open(engine,execution);Rows actual,actual_keys;
        while (auto chunk=stream->fetch()) for (d::idx_t row=0;row<chunk->size();++row) {
            std::string text,key;
            for (d::idx_t column=0;column<chunk->ColumnCount();++column) {
                if (column) text+='|';const auto value=chunk->GetValue(column,row);
                text+=value.IsNull()?"NULL":value.ToString();
                if (column==1) key=text;
            }
            actual.push_back(text);actual_keys.push_back(key);
        }
        const auto function=kind==c::RankingWindowKind::RowNumber?"row_number":kind==c::RankingWindowKind::Rank?"rank":"dense_rank";
        auto expected=oracle.Query("SELECT key,value,"+std::string(function)+"() OVER (ORDER BY "+
            (kind==c::RankingWindowKind::RowNumber?full:order)+") FROM "+input+" ORDER BY "+full);
        auto expected_rows=rows(*expected);std::sort(expected_rows.begin(),expected_rows.end());std::sort(actual.begin(),actual.end());
        check(actual==expected_rows,"native Window result bag differs from independent DuckDB ranking oracle");
        auto keys=oracle.Query("SELECT key,value FROM "+input+" ORDER BY "+full);
        check(actual_keys==rows(*keys),"Window lost complete actual child ordering including stronger trailing key");
        auto wrong=request;wrong.inputs[0].boundary=rdd->region()->children()[0]->clone();
        rejects([&]{compile_native_rdd_region(wrong);},"actual complete immediate parent");
        wrong=request;wrong.inputs[0].storage_schema->front().id+=50;
        rejects([&]{compile_native_rdd_region(wrong);},"actual complete immediate parent");
        wrong=request;wrong.inputs[0].role=NativeRDDRegionInputRole::SourceComputationOutput;
        rejects([&]{compile_native_rdd_region(wrong);},"actual complete immediate parent");
        auto changed=std::make_shared<e::window::WindowExec>(built.plan->window_expressions(),
            e::SparkPlan::Expressions{built.plan->child()->output()[0]},built.plan->order_spec(),built.plan->child());
        rejects([&]{rdd->window_binding()->validate(*changed,*parent);},"immutable actual plan/parent");
        const auto before=services->compilations;auto context=std::make_shared<Context>();
        rejects([&]{rdd->compute(*rdd->partitions()->front(),*context);},"use Worker EP execution");
        check(services->compilations==before,"unsupported Window direct compute opened another compiler");
        ++run;
    }
    check(run==6,"Window native ranking/order matrix changed");
    consumers(fixed,directory,services,oracle,input);
    auto built=build(fixed,services,c::RankingWindowKind::Rank);
    const auto parent=built.rdd->parent();
    const auto alias=std::dynamic_pointer_cast<const c::Alias>(built.plan->window_expressions()[0]);
    const auto expression=std::dynamic_pointer_cast<const c::WindowExpression>(alias->child());
    auto frame=std::make_shared<c::WindowSpecDefinition>(c::Expression::Children{},built.plan->order_spec(),
        std::make_shared<c::SpecifiedWindowFrame>(c::RangeFrame,std::make_shared<c::UnboundedPreceding>(),std::make_shared<c::CurrentRow>()));
    auto invalid=std::make_shared<e::window::WindowExec>(e::window::WindowExec::NamedList{
        std::make_shared<c::Alias>(std::make_shared<c::WindowExpression>(expression->window_function(),frame),"bad_frame")},
        e::SparkPlan::Expressions{},built.plan->order_spec(),built.plan->child());
    auto backend=std::make_shared<NativeSparkPlanRDDBackend>(services);
    const auto before=services->compilations;
    const auto actual_key=std::dynamic_pointer_cast<const c::AttributeReference>(built.plan->order_spec()[0]->child());
    for(const auto &wrong_key:std::vector<std::shared_ptr<const c::Attribute>>{
            actual_key->with_expr_id(c::ExprId::new_expr_id()),
            actual_key->with_data_type(d::LogicalType::VARCHAR),actual_key->with_nullability(false)}) {
        const auto order=std::make_shared<c::SortOrder>(wrong_key,built.plan->order_spec()[0]->direction(),
            built.plan->order_spec()[0]->null_ordering());
        const auto foreign=std::make_shared<e::window::WindowExec>(built.plan->window_expressions(),
            e::SparkPlan::Expressions{},c::SortOrder::Ordering{order},built.plan->child());
        // ValidateRequirements may reject a foreign ordering before direct_orders.
        rejects([&]{backend->window(foreign,parent);},"");
    }
    rejects([&]{backend->window(invalid,parent);},"analyzed ranking ROWS frame");
    auto raw=std::make_shared<c::WindowExpression>(std::make_shared<c::RowNumber>(),expression->window_spec());
    invalid=std::make_shared<e::window::WindowExec>(e::window::WindowExec::NamedList{std::make_shared<c::Alias>(raw,"unbound")},
        e::SparkPlan::Expressions{},built.plan->order_spec(),built.plan->child());
    rejects([&]{backend->window(invalid,parent);},"native-bound ranking Alias");
    invalid=std::make_shared<e::window::WindowExec>(e::window::WindowExec::NamedList{
        std::make_shared<c::Alias>(std::make_shared<c::Literal>(d::Value::BIGINT(1)),"not_window")},
        e::SparkPlan::Expressions{},built.plan->order_spec(),built.plan->child());
    rejects([&]{backend->window(invalid,parent);},"native-bound ranking Alias");
    check(services->compilations==before,"unsupported Window metadata opened native compilation");
    auto foreign_function=std::make_shared<c::RowNumber>(std::make_shared<ForeignRankingDefinition>());
    auto foreign_expression=std::make_shared<c::WindowExpression>(foreign_function,expression->window_spec());
    invalid=std::make_shared<e::window::WindowExec>(e::window::WindowExec::NamedList{
        std::make_shared<c::Alias>(foreign_expression,"foreign_native")},e::SparkPlan::Expressions{},
        built.plan->order_spec(),built.plan->child());
    rejects([&]{backend->window(invalid,parent);},"native definition provider");
    const auto sorted=std::dynamic_pointer_cast<NativeNarrowRDD>(parent);
    const auto gathered=std::dynamic_pointer_cast<NativeShuffledRDD>(sorted->parent());
    const auto original_source=gathered->parent();
    auto local_sort=std::make_shared<e::SortExec>(built.plan->order_spec(),false,original_source->region());
    const auto unsingle=backend->sort(local_sort,original_source);
    invalid=std::make_shared<e::window::WindowExec>(built.plan->window_expressions(),
        e::SparkPlan::Expressions{},built.plan->order_spec(),local_sort);
    rejects([&]{backend->window(invalid,unsingle);},"actual complete Single input");
    auto other_services=std::make_shared<Services>(host);
    auto other_backend=std::make_shared<NativeSparkPlanRDDBackend>(other_services);
    rejects([&]{other_backend->window(built.plan,parent);},"actual same-query child");
    check(other_services->compilations==0,"foreign Window child opened its compiler");
    std::weak_ptr<NativeWindowRDD> escaped_owner;
    NativeRDDCompiledRegion escaped;
    {
        auto temporary=build(fixed,services,c::RankingWindowKind::DenseRank);
        escaped_owner=temporary.rdd;
        escaped=compile_native_rdd_region(*temporary.rdd);
    }
    check(!escaped_owner.expired(),"escaped output layout lost the actual Window RDD");
    escaped.output_layout.reset();
    check(escaped_owner.expired(),"pure Window computation retained the released planning RDD");
}
}
int main() {
    fs::path directory;
    try {
        auto root=util::ThreadContext::bind_root();auto text=(fs::temp_directory_path()/"cspark-native-window-rdd-XXXXXX").string();
        if (!mkdtemp(text.data())) throw std::runtime_error("Window fixture directory");directory=text;
        DuckDBExecutor writer((directory/"writer").string());const auto a=directory/"a.parquet",b=directory/"b.parquet";
        writer.query("COPY (SELECT * FROM (VALUES (2::BIGINT,10::BIGINT),(NULL,20),(1,NULL),(2,30),(2,10))t(key,value)) TO "+sql_string(a.string())+" (FORMAT PARQUET)");
        writer.query("COPY (SELECT * FROM (VALUES (0::BIGINT,0::BIGINT),(3,NULL))t(key,value)) TO "+sql_string(b.string())+" (FORMAT PARQUET)");
        exercise(discover_parquet_table({a,b}),directory);hash_windows(directory);fs::remove_all(directory);
        std::cout<<"Native Window real Single/OneToOne/ranking/ordering/cutoff contracts passed\n";return 0;
    } catch (const std::exception &error) {
        std::cerr<<error.what()<<" fixture retained: "<<directory<<'\n';return 1;
    }
}
