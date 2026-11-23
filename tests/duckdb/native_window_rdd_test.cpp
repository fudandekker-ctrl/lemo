#include "cspark/spark_task/native_window_rdd.hpp"
#include "cspark/native_planning/catalyst_ranking_window.hpp"
#include "cspark/native_planning/fixed_input.hpp"
#include "cspark/native_planning/task.hpp"
#include "cspark/execution/sort_exec.hpp"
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
    Context() : TaskContextImpl(1,0,0,701,0,1,{},std::make_shared<LocalProperties>(),{},{},1) {}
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
void native_shape(d::LogicalOperator &root) {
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
            check(node.Cast<d::LogicalOrder>().orders.size()==2,"Window dropped stronger trailing child ordering");
        }
        window|=node.type==d::LogicalOperatorType::LOGICAL_WINDOW;
        for (auto &child : node.children) self(self,*child);
    };
    visit(visit,root);
    check(window && restored,"native Window did not retain real Window plus full output Order");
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
        exercise(discover_parquet_table({a,b}),directory);fs::remove_all(directory);
        std::cout<<"Native Window real Single/OneToOne/ranking/ordering/cutoff contracts passed\n";return 0;
    } catch (const std::exception &error) {
        std::cerr<<error.what()<<" fixture retained: "<<directory<<'\n';return 1;
    }
}
