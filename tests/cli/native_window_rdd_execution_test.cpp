#include <cstdlib>
#include <unistd.h>
#include "../registered_cluster_fixture.hpp"
#include "../native_query_fixture.hpp"
#include "cspark/cli/native_read_planning.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/catalyst_ranking_window.hpp"
#include "cspark/execution/window/window_exec.hpp"
#include "cspark/spark_task/native_window_rdd.hpp"
#include "cspark/execution/exchange/validate_requirements.hpp"
#include "cspark/execution/aggregate/hash_aggregate_exec.hpp"
#include "cspark/cli/query_planning.hpp"
#include "cspark/execution/experimental_methods.hpp"
#include "cspark/execution/sql_execution_rdd.hpp"
#include "cspark/execution/basic_physical_operators.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/binary_comparison.hpp"
#include "cspark/catalyst/expressions/struct_field.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/spark_task/native_rdd.hpp"
#include "cspark/rdd/coalesced_partitioner.hpp"
#include "cspark/rdd/dynamic_variable.hpp"
#include "cspark/worker/server.hpp"
#include "cspark/worker/client.hpp"
#include "cspark/table/parquet.hpp"
#include "cspark/executor/executor.hpp"
#include <algorithm>
#include <atomic>
#include <iostream>
#include <map>
#include <set>
#include <memory>
#include <string>
#include <vector>
namespace {
using namespace cspark;
namespace c = catalyst;
namespace e = execution;
namespace p = physical;
namespace d = duckdb;
namespace fs = std::filesystem;
void check(bool value,const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action) {
    try { action(); } catch (const std::exception &) { return; }
    throw std::runtime_error("expected unsupported/invalid Window boundary to reject");
}
struct Directory {
    fs::path path; bool success=false;
    Directory() {
        auto text=(fs::temp_directory_path()/"cspark-window-rdd-ep-XXXXXX").string();
        if(!mkdtemp(text.data())) throw std::runtime_error("Window fixture directory");path=text;
    }
    ~Directory() {
        if(success){std::error_code error;fs::remove_all(path,error);}
        else std::cerr<<"Window fixture retained: "<<path<<'\n';
    }
};
// Real query runtime, each helper owns a distinct binding connection. No Task
// executor/lease provider is installed on this Master compilation path.
class Compile final : public NativeRDDCompileSession {
public:
    explicit Compile(std::shared_ptr<NativePlanningRuntime> runtime)
        : runtime_(std::move(runtime)), connection_(runtime_->database()) {}
    d::Connection &connection() override { return connection_; }
private:
    const std::shared_ptr<NativePlanningRuntime> runtime_;
    d::Connection connection_;
};
class Services final : public NativeRDDPlanningServices {
public:
    Services(std::shared_ptr<NativePlanningRuntime> runtime,std::shared_ptr<NativeSparkContext> context)
        : runtime_(std::move(runtime)), context_(std::move(context)) {}
    std::shared_ptr<SparkContext> spark_context() const override { return context_; }
    std::unique_ptr<NativeRDDCompileSession> open_compile_session() const override {
        ++compilations;return std::make_unique<Compile>(runtime_);
    }
    mutable int compilations=0;
private:
    const std::shared_ptr<NativePlanningRuntime> runtime_;
    const std::shared_ptr<NativeSparkContext> context_;
};
class Hints final : public c::HintErrorHandler {
public:
    void hint_not_recognized(const std::string &,const std::vector<c::Expression::Ptr> &) override { fail(); }
    void hint_relations_not_found(const std::string &,const std::vector<std::any> &,const std::set<std::vector<std::string>> &) override { fail(); }
    void join_not_found_for_join_hint(const c::HintInfo &) override { fail(); }
    void join_hint_not_supported(const c::HintInfo &,const std::string &) override { fail(); }
    void hint_overridden(const c::HintInfo &) override { fail(); }
private:
    [[noreturn]] static void fail() { throw c::UnsupportedAnalysisPath("Window fixture has no hints"); }
};
void configure(const std::shared_ptr<sql::internal::SQLConf> &conf) {
    std::string excluded;
    for(const auto *name:{"OptimizeRand","ReorderAssociativeOperator","EliminateSerialization",
        "UnwrapCastInBinaryComparison","OptimizeCsvJsonExprs","NullPropagation","PushFoldableIntoBranches"}) {
        if(!excluded.empty())excluded+=',';
        excluded+=std::string("org.apache.spark.sql.catalyst.optimizer.")+name;
    }
    conf->set_conf_string("spark.sql.optimizer.excludedRules",excluded);
    // This fixture proves the original static RDD/task domains; AQE on has its own real-Worker suite.
    conf->set_conf_string("spark.sql.adaptive.enabled","false");
}
enum class Kind { RowNumber, Rank, DenseRank, All };
enum class Upper { None, RetainOrder, DropOrder, RankFilter, Multi, Empty, DenseFilter };
void configure_upper(const std::shared_ptr<sql::internal::SQLConf> &conf,Upper upper) {
    if(upper==Upper::None)return; // The original twelve-case matrix keeps its configuration.
    auto excluded=conf->get_conf_string("spark.sql.optimizer.excludedRules").value_or("");
    const auto exclude=[&](const char *name) {
        if(!excluded.empty())excluded+=',';
        excluded+=std::string("org.apache.spark.sql.catalyst.optimizer.")+name;
    };
    if(upper==Upper::RankFilter || upper==Upper::Multi || upper==Upper::Empty)
        exclude("InferWindowGroupLimit"); // Preserve actual rank predicates, not an added operator family.
    if(upper==Upper::Multi) {
        // PushDownPredicates embeds apply_locally, so its embedded non-join rule
        // must be excluded along with the independently scheduled rule.
        exclude("PushDownPredicates");exclude("PushPredicateThroughNonJoin");
        exclude("ColumnPruning"); // This case explicitly observes the intermediate alias layout.
    }
    conf->set_conf_string("spark.sql.optimizer.excludedRules",excluded);
}
std::string upper_shape(Upper upper) {
    if(upper==Upper::RetainOrder || upper==Upper::DropOrder)return "P";
    if(upper==Upper::RankFilter || upper==Upper::Empty)return "F";
    if(upper==Upper::Multi)return "PFPF";
    if(upper==Upper::DenseFilter)return "PF";
    return "";
}
std::shared_ptr<const c::Window> actual_logical_window(c::LogicalPlan::Ptr root,Upper upper) {
    std::string shape;
    while(std::dynamic_pointer_cast<const c::Project>(root) || std::dynamic_pointer_cast<const c::Filter>(root)) {
        shape+=std::dynamic_pointer_cast<const c::Project>(root)?'P':'F';
        check(root->children().size()==1,"Window upper logical path lost unary arity");root=root->children()[0];
    }
    const auto window=std::dynamic_pointer_cast<const c::Window>(root);
    check(window && shape==upper_shape(upper),"actual Analyzer/Optimizer removed or changed the requested upper P/F shape");
    return window;
}
struct Case { Kind kind; bool descending=false, nulls_first=true, stronger=false, empty=false, single=false; Upper upper=Upper::None; };
struct Built {
    NativeRDDExecution execution;
    std::weak_ptr<NativeReadSession> session;
    std::weak_ptr<NativePlanningRuntime> runtime;
    std::weak_ptr<const NativeFixedInput> source;
    Case scenario;
    size_t maps=0;
};
std::shared_ptr<const c::RankingWindowFunction> function(d::Connection &connection,Kind kind,
        c::Expression::Children internal_order={}) {
    std::shared_ptr<const c::RankingWindowFunction> raw;
    if(kind==Kind::RowNumber)raw=std::make_shared<c::RowNumber>();
    else if(kind==Kind::Rank)raw=std::make_shared<c::Rank>(internal_order);
    else raw=std::make_shared<c::DenseRank>(internal_order);
    return bind_native_ranking_window(connection,raw);
}
c::LogicalPlan::Ptr add_upper(d::Connection &connection,const c::LogicalPlan::Ptr &window,Upper upper) {
    if(upper==Upper::None)return window;
    const auto output=window->output();
    const auto project=[](const c::LogicalPlan::Ptr &input,const std::vector<size_t> &ordinals,
            const std::vector<std::string> &names)->c::LogicalPlan::Ptr {
        const auto attributes=input->output();c::Project::ProjectList list;
        check(ordinals.size()==names.size(),"Window upper fixture alias arity");
        for(size_t i=0;i<ordinals.size();++i)list.push_back(std::make_shared<c::Alias>(attributes.at(ordinals[i]),names[i]));
        return std::make_shared<c::Project>(std::move(list),input);
    };
    const auto rank_filter=[&](const c::LogicalPlan::Ptr &input,bool empty,int64_t limit)->c::LogicalPlan::Ptr {
        const auto attributes=input->output();CatalystExpressionCompiler compiler(connection,c::AttributeSeq(attributes));
        std::shared_ptr<const c::BinaryComparison> predicate;
        const auto value=std::make_shared<c::Literal>(d::Value::BIGINT(limit));
        if(empty)predicate=std::make_shared<c::EqualTo>(attributes.back(),value);
        else predicate=std::make_shared<c::LessThanOrEqual>(attributes.back(),value);
        return std::make_shared<c::Filter>(compiler.bind_comparison(predicate),input);
    };
    if(upper==Upper::RetainOrder)return project(window,{0,1,2},{"kept_key","kept_value","kept_ranking"});
    if(upper==Upper::DropOrder)return project(window,{2,3,4},{"kept_rn","kept_rank","kept_dense"});
    if(upper==Upper::RankFilter)return rank_filter(window,false,3);
    if(upper==Upper::Empty)return rank_filter(window,true,0);
    auto filtered=std::make_shared<c::Filter>(std::make_shared<c::IsNotNull>(output[0]),window);
    if(upper==Upper::DenseFilter)return project(filtered,{0,2},{"dense_key","kept_dense"});
    const auto intermediate=project(filtered,{0,1,2},{"second_key","second_value","second_rank"});
    return project(rank_filter(intermediate,false,8),{0,2},{"final_key","final_rank"});
}
Built compile(const TableDefinition &fixed,Case scenario) {
    auto runtime=std::make_shared<NativePlanningRuntime>();
    auto context=std::make_shared<NativeSparkContext>(native_read_stack_call_site_capture(),
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    auto services=std::make_shared<Services>(runtime,context);
    auto connection=std::make_shared<d::Connection>(runtime->database());
    auto conf=std::make_shared<sql::internal::SQLConf>();configure(conf);configure_upper(conf,scenario.upper);
    auto session=NativeReadSession::create(connection,make_bound_native_read_catalog(),std::make_shared<Hints>(),conf,
        std::make_shared<sql::ExperimentalMethods>(),services,make_native_read_log_diagnostics(),
        NativeReadCachePolicy::DisabledRegistration,{});
    auto query=test::scan_query_fixture("orders",fixed);
    // Actual data-dependent equality is empty in this fixture. It cannot be
    // folded to a source-free zero-partition relation by a literal-false rule.
    if(scenario.empty)query.native_blocks[0].filter=comparison_expression("=",test::query_column(query,1,"key"),test::query_column(query,1,"value"));
    test::query_outputs(query,{{"key",test::query_column(query,1,"key")},{"value",test::query_column(query,1,"value")}});
    auto splits=std::make_shared<std::atomic<int>>(0);
    auto provider=make_native_fixed_read_builder({{"orders",fixed}},[splits](p::SourcePartitionDomain domain) {
        ++*splits;return p::fixed_source_domain_partitions(domain);
    });
    auto logical=build_catalyst_query(*connection,query,provider);
    const auto attributes=logical->output();
    CatalystExpressionCompiler binder(*connection,c::AttributeSeq(attributes));
    const auto direction=scenario.descending?c::SortDirection::descending():c::SortDirection::ascending();
    const auto nulls=scenario.nulls_first?c::NullOrdering::nulls_first():c::NullOrdering::nulls_last();
    c::SortOrder::Ordering orders;
    const bool tie_breaker=scenario.kind==Kind::RowNumber || scenario.kind==Kind::All;
    if(tie_breaker)orders.push_back(binder.bind_order(std::make_shared<c::SortOrder>(attributes[0],direction,nulls)));
    orders.push_back(binder.bind_order(std::make_shared<c::SortOrder>(attributes[1],direction,nulls)));
    if(scenario.stronger) {
        auto full=orders;full.push_back(binder.bind_order(std::make_shared<c::SortOrder>(attributes[0],direction,nulls)));
        logical=std::make_shared<c::Sort>(full,false,std::make_shared<c::Repartition>(1,true,logical));
    }
    // A consumer needs real exported AttributeReferences. Alias::to_attribute
    // intentionally returns UnresolvedAttribute while its Window frame is raw.
    // The original root matrix keeps raw frame/Rank ORDER resolution coverage;
    // typed upper fixtures supply canonical syntax for real exported attributes.
    std::shared_ptr<const c::WindowFrame> frame=std::make_shared<c::UnspecifiedFrame>();
    c::Expression::Children internal_order;
    if(scenario.upper!=Upper::None) {
        frame=std::make_shared<c::SpecifiedWindowFrame>(c::RowFrame,
            std::make_shared<c::UnboundedPreceding>(),std::make_shared<c::CurrentRow>());
        for(const auto &order:orders)internal_order.push_back(order->child());
    }
    auto specification=std::make_shared<c::WindowSpecDefinition>(c::Expression::Children{},orders,frame);
    c::Window::WindowExpressions windows;
    for(auto kind:scenario.kind==Kind::All?std::vector<Kind>{Kind::RowNumber,Kind::Rank,Kind::DenseRank}:std::vector<Kind>{scenario.kind}) {
        const auto name=kind==Kind::RowNumber?"rn":kind==Kind::Rank?"ranking":"dense";
        windows.push_back(std::make_shared<c::Alias>(std::make_shared<c::WindowExpression>(function(*connection,kind,internal_order),specification),name));
    }
    logical=std::make_shared<c::Window>(windows,c::Expression::Children{},orders,logical);
    logical=add_upper(*connection,logical,scenario.upper);
    const auto qe=session->execute_plan(logical);
    const auto analyzed=actual_logical_window(qe->analyzed(),scenario.upper);
    (void)actual_logical_window(qe->optimized_plan(),scenario.upper);
    check(analyzed && specification->frame_specification()==frame &&
        (scenario.upper==Upper::None?bool(std::dynamic_pointer_cast<const c::UnspecifiedFrame>(frame)):specification->resolved()),
        "read qualification mutated the typed input or Analyzer lost the actual Window root");
    for(const auto &named:analyzed->window_expressions()) {
        const auto alias=std::dynamic_pointer_cast<const c::Alias>(named);
        const auto expression=alias?std::dynamic_pointer_cast<const c::WindowExpression>(alias->child()):nullptr;
        const auto frame=expression?std::dynamic_pointer_cast<const c::SpecifiedWindowFrame>(expression->window_spec()->frame_specification()):nullptr;
        check(frame && frame->frame_type()==c::RowFrame &&
            std::dynamic_pointer_cast<const c::UnboundedPreceding>(frame->lower()) &&
            std::dynamic_pointer_cast<const c::CurrentRow>(frame->upper()),
            "actual original Analyzer did not resolve the ranking required ROWS frame");
        const auto rank=std::dynamic_pointer_cast<const c::RankLike>(expression->window_function());
        if(rank) {
            const auto function=std::dynamic_pointer_cast<const c::RankingWindowFunction>(expression->window_function());
            check(function && function->children().size()==orders.size(),"actual Analyzer did not inject Rank internal ORDER");
            for(size_t i=0;i<orders.size();++i)
                check(function->children()[i]->fast_equals(*expression->window_spec()->order_spec()[i]->child()),
                    "actual Analyzer Rank internal ORDER differs from the resolved spec");
        }
    }
    const auto wrapper=std::dynamic_pointer_cast<e::SQLExecutionRDD>(qe->to_rdd());
    check(bool(wrapper),"Window did not use actual QueryExecution/SQLExecutionRDD");
    const auto root=std::dynamic_pointer_cast<NativeBatchRDD>(wrapper->sql_rdd);
    check(bool(root),"Window upper root did not use its real NativeBatchRDD");
    const auto window=native_window_input(*root); // Borrowed from the actual upper lineage.
    check(window && window->get_num_partitions()==1,"Window did not create its actual Single OneToOne RDD");
    bool actual_filter_refined=false;
    std::string physical_shape;const NativeBatchRDD *cursor=root.get();
    while(cursor!=window) {
        const auto narrow=dynamic_cast<const NativeNarrowRDD *>(cursor);
        check(narrow && narrow->get_num_partitions()==1,"Window upper root lost actual narrow Single lineage");
        const auto node=narrow->region();
        const auto project=std::dynamic_pointer_cast<const e::ProjectExec>(node);
        const auto filter=std::dynamic_pointer_cast<const e::FilterExec>(node);
        check((project || filter) && !narrow->sort_binding() && !narrow->limit_binding(),
            "Window upper actual RDD contains another operator family");
        if(filter) {
            const auto input=filter->child()->output(),output=filter->output();
            for(size_t i=0;i<input.size();++i)
                actual_filter_refined|=input[i]->nullable() && !output[i]->nullable();
        }
        physical_shape+=project?'P':'F';cursor=narrow->parent().get();
    }
    check(physical_shape==upper_shape(scenario.upper),"Window upper RDD differs from its actual logical P/F chain");
    window->validate();
    const auto actual=std::dynamic_pointer_cast<const e::window::WindowExec>(window->region());
    const auto sorted=std::dynamic_pointer_cast<NativeNarrowRDD>(window->parent());
    const auto shuffle=sorted?std::dynamic_pointer_cast<NativeShuffledRDD>(sorted->parent()):nullptr;
    check(actual && sorted && sorted->sort_binding() && shuffle && shuffle->get_num_partitions()==1 &&
        actual->partition_spec().empty() && e::exchange::ValidateRequirements::validate_node(*actual) &&
        std::dynamic_pointer_cast<const c::SinglePartition>(actual->child()->output_partitioning()),
        "Window bypassed its original AllTuples/Gather/Sort contract");
    check(actual->output_ordering().size()==(scenario.stronger?2U:orders.size()),
        "Window lost its actual complete inherited child ordering");
    auto source=shuffle->parent();while(const auto narrow=std::dynamic_pointer_cast<NativeNarrowRDD>(source))source=narrow->parent();
    const auto fixed_source=std::dynamic_pointer_cast<NativeDataSourceRDD>(source);
    const size_t maps=scenario.single?1:3;
    check(fixed_source && fixed_source->get_num_partitions()==int32_t(maps) && *splits==1,
        "Window changed its actual positive source domain or rediscovered input");
    const auto common_layout=native_rdd_output_layout(*window);
    const auto common_output=actual->output(),root_output=root->region()->output();
    check(common_layout.owner().get()==window && common_output.size()==2+windows.size() &&
        common_layout.business_attributes().size()==common_output.size(),
        "upper consumer projected away the complete common Window layout");
    for(size_t i=0;i<common_output.size();++i)
        check(common_layout.business_attributes()[i]->fast_equals(*common_output[i]),
            "Window common layout lost an actual input/ranking occurrence");
    for(size_t i=2;i<common_output.size();++i)
        check(common_output[i]->data_type()==d::LogicalType::BIGINT && !common_output[i]->nullable(),
            "upper P/F changed common native ranking metadata");
    if(scenario.upper==Upper::Multi || scenario.upper==Upper::DenseFilter)
        check(actual_filter_refined,"actual upper IsNotNull Filter lost its nullable refinement");
    auto execution=lower_native_rdd_execution(wrapper,{p::PlanId(320),0},p::SessionId(321));
    check(execution.query.validation && execution.query.stages.size()==2 && execution.public_schema.fields.size()==root_output.size(),
        "Window introduced a stage beyond the original Gather or lost native outputs");
    const PlanStage *map_stage=nullptr,*window_stage=nullptr;
    for(const auto &stage:execution.query.stages)if(stage.id==execution.query.result_stage)window_stage=&stage;else map_stage=&stage;
    check(map_stage && window_stage && map_stage->tasks.size()==maps && window_stage->tasks.size()==1 &&
        map_stage->exchanges.size()==1 && map_stage->exchanges[0].kind==ExchangeKind::Gather && map_stage->exchanges[0].buckets==1,
        "Window EP did not retain its actual complete Gather domain");
    check(bool(window_stage->native_fragment),"Window final stage has no original native region");
    const auto native=native_output_fragment(*window_stage->native_fragment,execution.query.result_port);
    if(scenario.upper==Upper::None) {
        check(native.window && !native.window_frames && !native.composition &&
            native.partitioning.scope==NativePartitionScope::Single,
            "Window lost its existing Single native-window capability/domain contract");
        for(size_t i=2;i<execution.public_schema.fields.size();++i)
            check(execution.public_schema.fields[i].data_type==d::LogicalType::BIGINT && !execution.public_schema.fields[i].nullable,
                "Window substituted Spark INTEGER or weakened native ranking output metadata");
    } else {
        // The existing Task selector may fuse the row-local consumer with its
        // common Window; the common computation still owns its full schema.
        std::vector<NativeTaskFragment> common_windows;
        const auto collect=[&](const auto &self,const NativeTaskFragment &fragment)->void {
            if(is_native_region(fragment)) {
                for(const auto &node:decode_native_region(fragment).nodes)self(self,node.fragment);
            } else if(fragment.window)common_windows.push_back(fragment);
        };
        collect(collect,plan_native_fragment(*window_stage,window_stage->tasks.front()));
        check(common_windows.size()==1 && common_windows[0].output_schema==native_rdd_task_output_schema(*window) &&
            !common_windows[0].window_frames && !common_windows[0].composition &&
            common_windows[0].partitioning.scope==NativePartitionScope::Single,
            "upper P/F lost its unique complete Single Window computation");
        check(native.output_schema==native_rdd_task_output_schema(*root),
            "upper Window output confused common and final storage layouts");
        // The actual RDD/Task domain is Single; its P/F kernel is still
        // row-local. Only the complete common Window requires Single capability.
        check(!native.window && native.partitioning.scope==NativePartitionScope::RowLocal,
            "upper Window consumer lost its existing row-local native capability");
        check(execution.output_expr_ids.size()==root_output.size(),"upper Window output lost public ExprIds");
        for(size_t i=0;i<root_output.size();++i)
            check(execution.output_expr_ids[i]==root_output[i]->expr_id() &&
                execution.public_schema.fields[i].name==root_output[i]->name() &&
                execution.public_schema.fields[i].data_type.EqualsIncludingCollation(root_output[i]->data_type()) &&
                execution.public_schema.fields[i].nullable==root_output[i]->nullable(),
                "upper Window final public output differs from its real P/F root");
    }
    return {std::move(execution),session,runtime,fixed_source->input(),scenario,maps};
}
std::string ordering(const Case &scenario,bool inherited=false) {
    const auto suffix=std::string(scenario.descending?" DESC":" ASC")+(scenario.nulls_first?" NULLS FIRST":" NULLS LAST");
    std::string result;
    if(scenario.kind==Kind::RowNumber || scenario.kind==Kind::All)result="key"+suffix+",";
    result+="value"+suffix;
    if(inherited && scenario.stronger)result+=",key"+suffix;
    return result;
}
std::string oracle_sql(const std::string &source,const Case &scenario,bool sorted=false) {
    const auto order=ordering(scenario);
    std::string result="SELECT key,value";
    for(auto kind:scenario.kind==Kind::All?std::vector<Kind>{Kind::RowNumber,Kind::Rank,Kind::DenseRank}:std::vector<Kind>{scenario.kind}) {
        result+=std::string(",")+(kind==Kind::RowNumber?"row_number":kind==Kind::Rank?"rank":"dense_rank")+"() OVER (ORDER BY "+order+")";
        if(scenario.upper!=Upper::None)result+=std::string(" AS ")+(kind==Kind::RowNumber?"rn":kind==Kind::Rank?"ranking":"dense");
    }
    result+=" FROM "+source;if(scenario.empty)result+=" WHERE key=value";
    if(scenario.upper!=Upper::None) {
        const auto input="("+result+") w";
        if(scenario.upper==Upper::RetainOrder)
            result="SELECT key AS kept_key,value AS kept_value,ranking AS kept_ranking FROM "+input;
        else if(scenario.upper==Upper::DropOrder)
            result="SELECT rn AS kept_rn,ranking AS kept_rank,dense AS kept_dense FROM "+input;
        else if(scenario.upper==Upper::RankFilter)result="SELECT * FROM "+input+" WHERE ranking<=3";
        else if(scenario.upper==Upper::Empty)result="SELECT * FROM "+input+" WHERE ranking=0";
        else if(scenario.upper==Upper::DenseFilter)
            result="SELECT key AS dense_key,dense AS kept_dense FROM "+input+" WHERE key IS NOT NULL";
        else result="SELECT second_key AS final_key,second_rank AS final_rank FROM ("
            "SELECT key AS second_key,value AS second_value,ranking AS second_rank FROM "+input+
            " WHERE key IS NOT NULL) p WHERE second_rank<=8";
        if(sorted) {
            check(scenario.upper==Upper::RetainOrder,"upper strict-order oracle requires retained actual order keys");
            const auto suffix=std::string(scenario.descending?" DESC":" ASC")+(scenario.nulls_first?" NULLS FIRST":" NULLS LAST");
            result+=" ORDER BY kept_value"+suffix+",kept_key"+suffix;
        }
    } else if(sorted)result+=" ORDER BY "+ordering(scenario,true);
    return result;
}
using Rows=std::vector<std::vector<std::string>>;
Rows rows(d::Connection &connection,const std::string &sql) {
    auto result=connection.Query(sql);if(result->HasError())result->ThrowError();Rows output;
    while(auto chunk=result->Fetch())for(d::idx_t row=0;row<chunk->size();++row) {
        std::vector<std::string> values;for(d::idx_t column=0;column<chunk->ColumnCount();++column) {
            const auto value=chunk->GetValue(column,row);values.push_back(value.IsNull()?"NULL":value.ToString());
        }
        output.push_back(std::move(values));
    }
    return output;
}
void run(const Directory &directory) {
    DuckDBExecutor oracle((directory.path/"oracle").string());
    const auto a=directory.path/"a.parquet",b=directory.path/"b.parquet";
    oracle.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,NULL::BIGINT),(1,10),(1,NULL),(2,20),(2,20),(NULL,20))t(key,value)) TO "+sql_string(a.string())+" (FORMAT PARQUET)");
    oracle.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,7::BIGINT),(1,30),(3,NULL),(2,20))t(key,value)) TO "+sql_string(b.string())+" (FORMAT PARQUET)");
    const auto multiple=discover_parquet_table({a,b,a}),single=discover_parquet_table({a});
    const auto multi_sql="read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+","+sql_string(a.string())+"])";
    const auto single_sql="read_parquet("+sql_string(a.string())+")";
    const std::vector<Case> cases{{Kind::RowNumber},{Kind::RowNumber,true,false},{Kind::Rank},
        {Kind::Rank,true,false},{Kind::DenseRank,false,false},{Kind::DenseRank,true,true},
        {Kind::Rank,false,false,true},{Kind::Rank,true,true,true},{Kind::All},
        {Kind::Rank,false,true,false,true},{Kind::All,true,false,false,true},
        {Kind::Rank,false,true,false,false,true}};
    std::vector<Built> plans;
    for(const auto &scenario:cases) {
        plans.push_back(compile(scenario.single?single:multiple,scenario));
        check(plans.back().session.expired() && plans.back().runtime.expired() && plans.back().source.expired(),
            "Window EP retained its compilation Session/runtime/fixed-input owners");
    }
    const std::vector<Case> upper_cases{
        {Kind::Rank,false,false,true,false,false,Upper::RetainOrder},
        {Kind::All,false,true,false,false,false,Upper::DropOrder},
        {Kind::Rank,false,true,false,false,false,Upper::RankFilter},
        {Kind::Rank,false,true,false,false,false,Upper::Multi},
        {Kind::Rank,false,true,false,false,false,Upper::Empty},
        {Kind::DenseRank,true,false,false,false,false,Upper::DenseFilter}};
    std::vector<Built> upper_plans;std::vector<std::string> upper_artifacts;
    for(const auto &scenario:upper_cases) {
        upper_plans.push_back(compile(multiple,scenario));
        const auto &built=upper_plans.back();
        check(built.maps==3 && built.session.expired() && built.runtime.expired() && built.source.expired(),
            "upper Window EP retained compilation owners or changed the three-map source domain");
        upper_artifacts.push_back(encode_plan(built.execution.query,"window-upper-replay"));
    }
    WorkerServer first({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-a");first.start();
    WorkerServer second({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-b");second.start();
    d::DuckDB reference_database(nullptr);d::Connection reference(reference_database);
    size_t selected=0;
    for(size_t iteration=0;iteration<plans.size()+2;++iteration) {
        const auto index=iteration<plans.size()?iteration:iteration==plans.size()?size_t(0):size_t(8);
        const auto &built=plans[index];
        test::RegisteredCoordinator coordinator(directory.path/("run-"+std::to_string(iteration)),{first.endpoint(),second.endpoint()});
        const auto result=coordinator.execute(built.execution.query);
        const auto expected=oracle_sql(built.scenario.single?single_sql:multi_sql,built.scenario);
        const auto actual="SELECT * FROM read_parquet("+sql_string(result.string())+")";
        check(oracle.query("WITH e AS ("+expected+"),a AS ("+actual+") SELECT * FROM ((SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e))").rows==0,
            "Window changed the complete independent native NULL/duplicate ranking bag");
        if(built.scenario.stronger)
            check(rows(reference,actual)==rows(reference,oracle_sql(built.scenario.single?single_sql:multi_sql,built.scenario,true)),
                "Window did not restore the stronger actual inherited child ordering");
        size_t maps=0,windows=0;
        for(const auto &attempt:coordinator.attempts())if(attempt.state=="selected") {
            if(attempt.identity.stage_id==built.execution.query.result_stage)++windows;else ++maps;
        }
        check(maps==built.maps && windows==1,"Window selected a wrong complete source/window Task domain");
        selected+=maps+windows;
        const auto result_stage=std::find_if(built.execution.query.stages.begin(),built.execution.query.stages.end(),
            [&](const auto &stage){return stage.id==built.execution.query.result_stage;});
        check(result_stage!=built.execution.query.stages.end() && result_stage->tasks.size()==1,
            "Window execution mutated the replayable original artifact");
    }
    check(selected==54,"Window twelve scenarios plus two replays changed the 54 selected domain");
    size_t upper_selected=0;
    for(size_t iteration=0;iteration<upper_plans.size()+2;++iteration) {
        const auto index=iteration<upper_plans.size()?iteration:iteration==upper_plans.size()?size_t(1):size_t(3);
        const auto &built=upper_plans[index];
        test::RegisteredCoordinator coordinator(directory.path/("upper-run-"+std::to_string(iteration)),
            {first.endpoint(),second.endpoint()});
        const auto result=coordinator.execute(built.execution.query);
        const auto actual="SELECT * FROM read_parquet("+sql_string(result.string())+")";
        const auto expected=oracle_sql(multi_sql,built.scenario);
        check(oracle.query("WITH e AS ("+expected+"),a AS ("+actual+") SELECT * FROM ((SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e))").rows==0,
            "upper Window changed the independent complete NULL/duplicate ranking bag");
        if(built.scenario.stronger)
            check(rows(reference,actual)==rows(reference,oracle_sql(multi_sql,built.scenario,true)),
                "upper Project lost the stronger actual inherited Window ordering");
        if(built.scenario.upper==Upper::Empty)
            check(oracle.query(actual).rows==0,"actual rank=0 upper consumer did not produce an empty result");
        size_t maps=0,finals=0;
        for(const auto &attempt:coordinator.attempts())if(attempt.state=="selected") {
            if(attempt.identity.stage_id==built.execution.query.result_stage)++finals;else ++maps;
        }
        check(maps==3 && finals==1,"upper Window introduced a Task/Stage or changed its complete source domain");
        upper_selected+=maps+finals;
        check(encode_plan(built.execution.query,"window-upper-replay")==upper_artifacts[index],
            "upper Window execution mutated its original replayable compiled artifact");
    }
    check(plans.size()+2==14 && upper_plans.size()+2==8 && upper_selected==32 && selected+upper_selected==86,
        "Window original14/54 plus upper8/32 execution matrix changed");
}
}
int main() {
    try {
        install_native_planning_sql_conf_runtime(internal::config::SystemProvider([](const std::string &key) {return internal::config::EnvProvider{}.get(key);}));
        auto root=util::ThreadContext::bind_root();Directory directory;run(directory);directory.success=true;
        std::cout<<"Native global Window original RDD/Gather/Sort/native ranking and replay passed\n";return 0;
    }catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}
}
