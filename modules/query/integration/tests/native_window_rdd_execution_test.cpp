#include "../../../../tests/support/semantic_call_site.hpp"
#include "../../../../tests/support/shared_worker_fixture.hpp"
#include "lemo/cli/detail/native_rdd_lowering.hpp"
#include <cstdlib>
#include "lemo/master/task_scheduler.hpp"
#include <unistd.h>
#include "../../../../tests/registered_cluster_fixture.hpp"
#include "../../../../tests/native_query_fixture.hpp"
#include "../../execution/tests/native_query_services_fixture.hpp"
#include "lemo/spark_task/native_rdd_planning.hpp"
#include "lemo/cli/native_read_planning.hpp"
#include "lemo/native_planning/query.hpp"
#include "lemo/native_planning/optimizer.hpp"
#include "lemo/cli/native_read_session.hpp"
#include "lemo/native_planning/catalyst_query.hpp"
#include "lemo/native_planning/fixed_scan.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_ranking_window.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/common/fingerprint.hpp"
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/operator/logical_window.hpp>
#include "lemo/execution/window/window_exec.hpp"
#include "lemo/execution/window/window_group_limit_exec.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include "lemo/execution/aggregate/hash_aggregate_exec.hpp"
#include "lemo/cli/planning_runtime_bootstrap.hpp"
#include "lemo/execution/experimental_methods.hpp"
#include "lemo/execution/sql_execution_rdd.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include "lemo/catalyst/expressions/struct_field.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/rdd/coalesced_partitioner.hpp"
#include "lemo/rdd/dynamic_variable.hpp"
#include "lemo/worker/server.hpp"
#include "lemo/worker/client.hpp"
#include "lemo/table/parquet.hpp"
#include "lemo/executor/executor.hpp"
#include <algorithm>
#include <atomic>
#include <iostream>
#include <map>
#include <set>
#include <memory>
#include <string>
#include <vector>
namespace {
using namespace lemo;
namespace c = catalyst;
namespace e = execution;
namespace p = physical;
namespace d = duckdb;
namespace fs = std::filesystem;
using test::native_query::make;
using test::native_query::cast;
using test::native_query::SplitCounter;
template<class T> using Borrow = e::PlanningBorrow<const T>;
using Services = test::native_query::PlanningServices;
void check(bool value,const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action) {
    try { action(); } catch (const std::exception &) { return; }
    throw std::runtime_error("expected unsupported/invalid Window boundary to reject");
}
struct Directory {
    fs::path path; bool success=false; bool owned=true;
    explicit Directory(fs::path borrowed) : path(std::move(borrowed)), owned(false) {}
    Directory() {
        auto text=(fs::temp_directory_path()/"lemo-window-rdd-ep-XXXXXX").string();
        if(!mkdtemp(text.data())) throw std::runtime_error("Window fixture directory");path=text;
    }
    ~Directory() {
        if(!owned)return;
        if(success){std::error_code error;fs::remove_all(path,error);}
        else std::cerr<<"Window fixture retained: "<<path<<'\n';
    }
};
// Real query runtime, each helper owns a distinct binding connection. No Task
// executor/lease provider is installed on this Master compilation path.
class Hints final : public c::HintErrorHandler {
    friend struct c::NodeFactory<Hints>;
    using GCArgs = std::tuple<>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    Hints(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : HintErrorHandler(access) {}
    void hint_not_recognized(const std::string &,const std::vector<c::Expression::Ptr> &) const override { fail(); }
    void hint_relations_not_found(const std::string &,const std::vector<std::any> &,const std::set<std::vector<std::string>> &) const override { fail(); }
    void join_not_found_for_join_hint(const c::HintInfo &) const override { fail(); }
    void join_hint_not_supported(const c::HintInfo &,const std::string &) const override { fail(); }
    void hint_overridden(const c::HintInfo &) const override { fail(); }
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
Borrow<c::Window> actual_logical_window(c::LogicalPlan::Ptr root,Upper upper) {
    std::string shape;
    while(cast<c::Project>(root) || cast<c::Filter>(root)) {
        shape+=cast<c::Project>(root)?'P':'F';
        check(root->children().size()==1,"Window upper logical path lost unary arity");root=root->children()[0];
    }
    const auto window=cast<c::Window>(root);
    check(window && shape==upper_shape(upper),"actual Analyzer/Optimizer removed or changed the requested upper P/F shape");
    return window;
}
struct Case { Kind kind; bool descending=false, nulls_first=true, stronger=false, empty=false, single=false; Upper upper=Upper::None; };
struct Built {
    NativeRDDExecution execution;
    bool owner_closed = false;
    std::weak_ptr<NativePlanningRuntime> runtime;
    Case scenario;
    size_t maps=0;
};
Borrow<c::RankingWindowFunction> function(d::Connection &connection,Kind kind,
        c::Expression::Children internal_order={}) {
    Borrow<c::RankingWindowFunction> raw;
    if(kind==Kind::RowNumber)raw=make<c::RowNumber>();
    else if(kind==Kind::Rank)raw=make<c::Rank>(internal_order);
    else raw=make<c::DenseRank>(internal_order);
    return bind_native_ranking_window(connection,raw);
}
c::LogicalPlan::Ptr add_upper(d::Connection &connection,const c::LogicalPlan::Ptr &window,Upper upper) {
    if(upper==Upper::None)return window;
    const auto output=window->output();
    const auto project=[](const c::LogicalPlan::Ptr &input,const std::vector<size_t> &ordinals,
            const std::vector<std::string> &names)->c::LogicalPlan::Ptr {
        const auto attributes=input->output();c::Project::ProjectList list;
        check(ordinals.size()==names.size(),"Window upper fixture alias arity");
        for(size_t i=0;i<ordinals.size();++i)list.push_back(make<c::Alias>(attributes.at(ordinals[i]),names[i]));
        return make<c::Project>(std::move(list),input);
    };
    const auto rank_filter=[&](const c::LogicalPlan::Ptr &input,bool empty,int64_t limit)->c::LogicalPlan::Ptr {
        const auto attributes=input->output();CatalystExpressionCompiler compiler(connection,c::AttributeSeq(attributes));
        Borrow<c::BinaryComparison> predicate;
        const auto value=make<c::Literal>(d::Value::BIGINT(limit));
        if(empty)predicate=make<c::EqualTo>(attributes.back(),value);
        else predicate=make<c::LessThanOrEqual>(attributes.back(),value);
        return make<c::Filter>(compiler.bind_comparison(predicate),input);
    };
    if(upper==Upper::RetainOrder)return project(window,{0,1,2},{"kept_key","kept_value","kept_ranking"});
    if(upper==Upper::DropOrder)return project(window,{2,3,4},{"kept_rn","kept_rank","kept_dense"});
    if(upper==Upper::RankFilter)return rank_filter(window,false,3);
    if(upper==Upper::Empty)return rank_filter(window,true,0);
    auto filtered=make<c::Filter>(make<c::IsNotNull>(output[0]),window);
    if(upper==Upper::DenseFilter)return project(filtered,{0,2},{"dense_key","kept_dense"});
    const auto intermediate=project(filtered,{0,1,2},{"second_key","second_value","second_rank"});
    return project(rank_filter(intermediate,false,8),{0,2},{"final_key","final_rank"});
}
Built compile(const TableDefinition &fixed,Case scenario,bool owner_call=false) {
    if (!owner_call) {
        e::PlanningHeapHost host;std::optional<Built> result;
        host.invoke([&](e::PlanningOwnerAccess &) {
            auto binding=util::ThreadContext::bind_root();result.emplace(compile(fixed,scenario,true));
        });
        host.collect();host.close();result->owner_closed=true;return std::move(*result);
    }
    auto access=e::CurrentAccess::get();
    auto runtime=NativePlanningRuntime::create_native_safe();
    auto context=NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    auto services=Services::create(runtime,context);
    auto connection_owner=NativeReadConnectionAttachment::create(std::make_unique<d::Connection>(runtime->database()));
    auto connection=connection_owner.get();
    auto conf=sql::internal::SQLConf::create_native_safe();configure(conf);configure_upper(conf,scenario.upper);
    auto session=NativeReadSession::create(access,connection_owner,make_bound_native_read_catalog(access),make<Hints>(),c::NativeSQLConfLease::acquire(conf),
        make<sql::ExperimentalMethods>(),make<NativeSparkPlanRDDBackend>(NativePlanningServicesAttachment::from(c::qualify_native(services))),make_native_read_log_diagnostics(access),
        NativeReadCachePolicy::DisabledRegistration,{});
    auto query=test::scan_query_fixture("orders",fixed);
    // Actual data-dependent equality is empty in this fixture. It cannot be
    // folded to a source-free zero-partition relation by a literal-false rule.
    if(scenario.empty)query.native_blocks[0].filter=comparison_expression("=",test::query_column(query,1,"key"),test::query_column(query,1,"value"));
    test::query_outputs(query,{{"key",test::query_column(query,1,"key")},{"value",test::query_column(query,1,"value")}});
    auto splits=make<SplitCounter>();
    auto provider=make_native_fixed_read_builder(access,{{"orders",fixed}},NativeFixedSplitProvider::make(access,std::tuple{splits},
        [](e::PlanningOwnerAccess &,const std::tuple<Borrow<SplitCounter>> &capture,p::SourcePartitionDomain domain) {
        auto splits=std::get<0>(capture);
        ++splits->value;return p::fixed_source_domain_partitions(domain);
    }));
    auto logical=build_catalyst_query(*connection,query,provider);
    const auto attributes=logical->output();
    CatalystExpressionCompiler binder(*connection,c::AttributeSeq(attributes));
    const auto direction=scenario.descending?c::SortDirection::descending():c::SortDirection::ascending();
    const auto nulls=scenario.nulls_first?c::NullOrdering::nulls_first():c::NullOrdering::nulls_last();
    c::SortOrder::Ordering orders;
    const bool tie_breaker=scenario.kind==Kind::RowNumber || scenario.kind==Kind::All;
    if(tie_breaker)orders.push_back(binder.bind_order(make<c::SortOrder>(attributes[0],direction,nulls)));
    orders.push_back(binder.bind_order(make<c::SortOrder>(attributes[1],direction,nulls)));
    if(scenario.stronger) {
        auto full=orders;full.push_back(binder.bind_order(make<c::SortOrder>(attributes[0],direction,nulls)));
        logical=make<c::Sort>(full,false,make<c::Repartition>(1,true,logical));
    }
    // A consumer needs real exported AttributeReferences. Alias::to_attribute
    // intentionally returns UnresolvedAttribute while its Window frame is raw.
    // The original root matrix keeps raw frame/Rank ORDER resolution coverage;
    // typed upper fixtures supply canonical syntax for real exported attributes.
    Borrow<c::WindowFrame> frame=make<c::UnspecifiedFrame>();
    c::Expression::Children internal_order;
    if(scenario.upper!=Upper::None) {
        frame=make<c::SpecifiedWindowFrame>(c::RowFrame,
            make<c::UnboundedPreceding>(),make<c::CurrentRow>());
        for(const auto &order:orders)internal_order.push_back(order->child());
    }
    auto specification=make<c::WindowSpecDefinition>(c::Expression::Children{},orders,frame);
    c::Window::WindowExpressions windows;
    for(auto kind:scenario.kind==Kind::All?std::vector<Kind>{Kind::RowNumber,Kind::Rank,Kind::DenseRank}:std::vector<Kind>{scenario.kind}) {
        const auto name=kind==Kind::RowNumber?"rn":kind==Kind::Rank?"ranking":"dense";
        windows.push_back(make<c::Alias>(make<c::WindowExpression>(function(*connection,kind,internal_order),specification),name));
    }
    logical=make<c::Window>(windows,c::Expression::Children{},orders,logical);
    logical=add_upper(*connection,logical,scenario.upper);
    const auto qe=session->execute_plan(logical);
    const auto analyzed=actual_logical_window(qe->analyzed(),scenario.upper);
    (void)actual_logical_window(qe->optimized_plan(),scenario.upper);
    check(analyzed && specification->frame_specification()==frame &&
        (scenario.upper==Upper::None?bool(cast<c::UnspecifiedFrame>(frame)):specification->resolved()),
        "read qualification mutated the typed input or Analyzer lost the actual Window root");
    for(const auto &named:analyzed->window_expressions()) {
        const auto alias=cast<c::Alias>(named);
        const auto expression=alias?cast<c::WindowExpression>(alias->child()):Borrow<c::WindowExpression>{};
        const auto frame=expression?cast<c::SpecifiedWindowFrame>(expression->window_spec()->frame_specification()):Borrow<c::SpecifiedWindowFrame>{};
        check(frame && frame->frame_type()==c::RowFrame &&
            cast<c::UnboundedPreceding>(frame->lower()) &&
            cast<c::CurrentRow>(frame->upper()),
            "actual original Analyzer did not resolve the ranking required ROWS frame");
        const auto rank=cast<c::RankLike>(expression->window_function());
        if(rank) {
            const auto function=cast<c::RankingWindowFunction>(expression->window_function());
            check(function && function->children().size()==orders.size(),"actual Analyzer did not inject Rank internal ORDER");
            for(size_t i=0;i<orders.size();++i)
                check(function->children()[i]->fast_equals(*expression->window_spec()->order_spec()[i]->child()),
                    "actual Analyzer Rank internal ORDER differs from the resolved spec");
        }
    }
    const auto view=qe->to_rdd();
    const auto before_export=services->compilations;
    const auto wrapper=e::export_execution_rdd(view);
    check(services->compilations==before_export,"Window export fabricated supported direct Task compilation");
    const auto native=cast<NativeBatchPlanningRDD>(cast<e::SQLPlanningRDD>(view)->sql_rdd());
    check(bool(wrapper),"Window did not use actual QueryExecution/SQLExecutionRDD");
    const auto root=native;
    check(bool(root),"Window upper root did not use its real NativeBatchRDD");
    const auto window=native_window_input(*root); // Borrowed from the actual upper lineage.
    check(window && window->get_num_partitions()==1,"Window did not create its actual Single OneToOne RDD");
    bool actual_filter_refined=false;
    std::string physical_shape;NativeBatchPlanningRDD::Ptr cursor=root;
    while(cursor!=window) {
        const auto narrow=cast<NativeNarrowPlanningRDD>(cursor);
        check(narrow && narrow->get_num_partitions()==1,"Window upper root lost actual narrow Single lineage");
        const auto node=narrow->region();
        const auto project=cast<e::ProjectExec>(node);
        const auto filter=cast<e::FilterExec>(node);
        check((project || filter) && !narrow->sort_binding() && !narrow->limit_binding(),
            "Window upper actual RDD contains another operator family");
        if(filter) {
            const auto input=filter->child()->output(),output=filter->output();
            for(size_t i=0;i<input.size();++i)
                actual_filter_refined|=input[i]->nullable() && !output[i]->nullable();
        }
        physical_shape+=project?'P':'F';cursor=narrow->parent();
    }
    check(physical_shape==upper_shape(scenario.upper),"Window upper RDD differs from its actual logical P/F chain");
    window->validate();
    const auto actual=cast<e::window::WindowExec>(window->region());
    const auto sorted=cast<NativeNarrowPlanningRDD>(window->parent());
    const auto shuffle=sorted?cast<NativeShuffledPlanningRDD>(sorted->parent()):Borrow<NativeShuffledPlanningRDD>{};
    check(actual && sorted && sorted->sort_binding() && shuffle && shuffle->get_num_partitions()==1 &&
        actual->partition_spec().empty() && e::exchange::ValidateRequirements::validate_node(*actual) &&
        cast<c::SinglePartition>(actual->child()->output_partitioning()),
        "Window bypassed its original AllTuples/Gather/Sort contract");
    check(actual->output_ordering().size()==(scenario.stronger?2U:orders.size()),
        "Window lost its actual complete inherited child ordering");
    const auto ordinary_split_discoveries=splits->value;
    if (scenario.kind==Kind::RowNumber && !scenario.descending && scenario.upper==Upper::None) {
        const auto order=actual->order_spec();
        const auto frame=make<c::SpecifiedWindowFrame>(c::RowFrame,make<c::UnboundedPreceding>(),make<c::CurrentRow>());
        const auto spec=make<c::WindowSpecDefinition>(c::Expression::Children{},order,frame);
        const auto tile=[&](const c::Expression::Ptr &argument,bool runtime=false) {
            const auto call=bind_native_ranking_window(*connection,make<c::NTile>(argument),runtime);
            return make<c::Alias>(make<c::WindowExpression>(call,spec),"bucket");
        };
        const auto first=tile(make<c::Literal>(d::Value::INTEGER(3)));
        const auto second=tile(make<c::Literal>(d::Value::INTEGER(8)));
        const auto candidate=make<e::window::WindowExec>(e::window::WindowExec::NamedList{first,second},
            c::Expression::Children{},order,actual->child(),false,true);
        check(candidate->uses_global_ntile_phases() &&
            bool(cast<c::OrderedDistribution>(candidate->required_child_distribution().front())) &&
            bool(cast<c::UnknownPartitioning>(candidate->output_partitioning())) &&
            candidate->output_ordering().empty(),
            "Global NTILE should require ordered partitions and publish no inherited order");
        const auto copied=cast<e::window::WindowExec>(candidate->with_new_children({sorted->parent()->region()}));
        check(copied && copied->uses_global_ntile_phases(),"Window copy lost its Global NTILE phase selection");
        rejects([&]{session->native_rdd_backend()->window(candidate,window->parent());});
        bool rejected_local_compilation=false;
        try {
            (void)compile_native_window(*connection,*candidate,{},d::TableIndex(1));
        } catch (const std::invalid_argument &error) {
            rejected_local_compilation=std::string(error.what())==
                "Global NTILE must compile through its complete GlobalRank phase graph";
        }
        check(rejected_local_compilation,"ordinary Window compilation must refuse selected Global NTILE phases");
        class Sketch final : public rdd::RangePartitionerInput<std::string> {
        public:
            explicit Sketch(int32_t parts) : parts_(parts) {}
            int32_t rdd_id() const override { return 0; }
            int32_t num_partitions() const override { return parts_; }
            std::vector<RangePartitionerInput::Sketch> sketch(int32_t) override {
                std::vector<RangePartitionerInput::Sketch> result;
                for (int32_t i=0;i<parts_;++i)
                    result.push_back({i,2,{std::to_string(i)+"a",std::to_string(i)+"b"}});
                return result;
            }
            std::vector<std::string> resample(const std::vector<int32_t> &,double,int64_t) override {
                throw std::logic_error("small Window fixture should not resample");
            }
        private:
            int32_t parts_;
        };
        const auto exchange=make<e::exchange::ShuffleExchangeExec>(make<c::RangePartitioning>(order,2),
            shuffle->parent()->region(),e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS);
        const auto global_sort=make<e::SortExec>(order,true,exchange);
        const auto prepared=cast<e::window::WindowExec>(candidate->with_new_children({global_sort}));
        const auto backend=cast<NativeSparkPlanRDDBackend>(session->native_rdd_backend());
        prepared->bind_rdd_backend(backend);
        const auto splits_before_range=splits->value;
        const auto raw=cast<NativeBatchPlanningRDD>(exchange->child()->execute());
        check(bool(raw),"Global NTILE Range fixture lost its actual writer input");
        Sketch sample(raw->get_num_partitions());
        backend->install_range_shuffle(make<NativeRangeShuffleBinding>(exchange,global_sort,raw,
            NativeRangeShuffleFacts(rdd::RangePartitioner<std::string>(2,sample))));
        const auto distributed=cast<NativeWindowPlanningRDD>(prepared->execute());
        const auto apply=distributed?distributed->global_ntile_apply():nullptr;
        check(apply && apply->get_num_partitions()==2 && apply->stream()->get_num_partitions()==2,
            "Global NTILE did not keep the complete Range bucket domain");
        const auto prefix=std::dynamic_pointer_cast<NativeWindowRDD>(apply->build().parent());
        const auto counts=prefix?std::dynamic_pointer_cast<NativeShuffledRDD>(prefix->parent()):nullptr;
        const auto count=counts?std::dynamic_pointer_cast<NativeWindowRDD>(counts->parent()):nullptr;
        check(count && prefix->get_num_partitions()==1 && count->parent()==apply->stream() &&
            distributed->task_inputs().front().owner==cast<NativeNarrowPlanningRDD>(distributed->parent())->parent(),
            "Global NTILE Count and Apply did not share the complete Local input");
        check(splits->value==splits_before_range+1,"Global NTILE fixture rediscovered its prepared Range source");
        const auto lowered=lower_native_rdd_execution(make<e::SQLPlanningRDD>(distributed,*conf),
            {p::PlanId(1700),0},p::SessionId(1701));
        std::set<NativeRankRole> phases;
        size_t range_writers=0;
        for (const auto &stage:lowered.query.stages) {
            if (stage.native_fragment && stage.native_fragment->rank) phases.insert(stage.native_fragment->rank->role);
            for (const auto &edge:stage.exchanges) if (edge.kind==ExchangeKind::Range) ++range_writers;
        }
        check(phases.size()==4 && range_writers==1 && lowered.query.native_job,
            "Global NTILE did not lower all four stages from its actual RDD graph");
        check(NativeWindowBinding::global_ntile_counts(*candidate)==std::vector<uint32_t>{3,8},
            "GlobalRank qualification changed the original bound NTILE call order");
        NativeRankContract phase;
        phase.data_columns=uint32_t(attributes.size());
        const c::AttributeSeq input(actual->child()->output());
        for (const auto &key:order) {
            const auto attribute=cast<c::AttributeReference>(key->child());
            phase.keys.push_back({uint32_t(input.index_of(attribute->expr_id())),
                !key->direction().is_ascending(),key->null_ordering().is_nulls_first()});
            phase.key_types.push_back(native_physical::comparison(attribute->data_type()).domain);
        }
        check(NativeWindowBinding::global_ntile_order_matches(*connection,*candidate,phase),
            "GlobalRank qualification lost the bound native order");
        phase.keys.back().nulls_first=!phase.keys.back().nulls_first;
        check(!NativeWindowBinding::global_ntile_order_matches(*connection,*candidate,phase),
            "GlobalRank qualification accepted a change in the final key's NULL order");
        const auto runtime=tile(make<c::Literal>(d::Value::INTEGER(0)),true);
        for (const auto &other:e::window::WindowExec::NamedList{runtime,actual->window_expressions().front()}) {
            const auto mixed=make<e::window::WindowExec>(e::window::WindowExec::NamedList{first,other},
                c::Expression::Children{},order,actual->child());
            check(NativeWindowBinding::global_ntile_counts(*mixed).empty(),
                "GlobalRank qualification admitted a runtime control or another window function");
        }
    }
    auto source=shuffle->parent();while(const auto narrow=cast<NativeNarrowPlanningRDD>(source))source=narrow->parent();
    const auto fixed_source=cast<NativeDataSourcePlanningRDD>(source);
    const size_t maps=scenario.single?1:3;
    check(fixed_source && fixed_source->get_num_partitions()==int32_t(maps) && ordinary_split_discoveries==1,
        "Window changed its actual positive source domain or rediscovered input");
    const auto common_layout=prepare_native_rdd_output_layout(window);
    const auto common_output=actual->output(),root_output=root->region()->output();
    check(common_layout->owner()==window && common_output.size()==2+windows.size() &&
        common_layout->business_attributes().size()==common_output.size(),
        "upper consumer projected away the complete common Window layout");
    for(size_t i=0;i<common_output.size();++i)
        check(common_layout->business_attributes()[i]->fast_equals(*common_output[i]),
            "Window common layout lost an actual input/ranking occurrence");
    for(size_t i=2;i<common_output.size();++i)
        check(common_output[i]->data_type()==d::LogicalType::BIGINT && !common_output[i]->nullable(),
            "upper P/F changed common native ranking metadata");
    if(scenario.upper==Upper::Multi || scenario.upper==Upper::DenseFilter)
        check(actual_filter_refined,"actual upper IsNotNull Filter lost its nullable refinement");
    auto execution=lower_native_rdd_execution(view,{p::PlanId(320),0},p::SessionId(321));
    check(services->compilation_thread==std::this_thread::get_id(),"Window EP compilation escaped owner");
    check(execution.query.validation && execution.query.stages.size()==2 && execution.public_schema.fields.size()==root_output.size(),
        "Window introduced a stage beyond the original Gather or lost native outputs");
    const PlanStage *map_stage=nullptr,*window_stage=nullptr;
    for(const auto &stage:execution.query.stages)if(stage.id==execution.query.result_stage)window_stage=&stage;else map_stage=&stage;
    check(map_stage && window_stage && map_stage->tasks.size()==maps && window_stage->tasks.size()==1 &&
        map_stage->exchanges.size()==1 && map_stage->exchanges[0].kind==ExchangeKind::Gather && map_stage->exchanges[0].buckets==1,
        "Window EP did not retain its actual complete Gather domain");
    check(bool(window_stage->native_fragment),"Window final stage has no original native region");
    const auto native_fragment=native_output_fragment(*window_stage->native_fragment,execution.query.result_port);
    if(scenario.upper==Upper::None) {
        check(native_fragment.window && !native_fragment.window_frames && !native_fragment.composition &&
            native_fragment.partitioning.scope==NativePartitionScope::Single,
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
        check(common_windows.size()==1 && common_windows[0].output_schema==prepare_native_rdd_output_schema(*window) &&
            !common_windows[0].window_frames && !common_windows[0].composition &&
            common_windows[0].partitioning.scope==NativePartitionScope::Single,
            "upper P/F lost its unique complete Single Window computation");
        check(native_fragment.output_schema==prepare_native_rdd_output_schema(*root),
            "upper Window output confused common and final storage layouts");
        // The actual RDD/Task domain is Single; its P/F kernel is still
        // row-local. Only the complete common Window requires Single capability.
        check(!native_fragment.window && native_fragment.partitioning.scope==NativePartitionScope::RowLocal,
            "upper Window consumer lost its existing row-local native capability");
        check(execution.output_expr_ids.size()==root_output.size(),"upper Window output lost public ExprIds");
        for(size_t i=0;i<root_output.size();++i)
            check(execution.output_expr_ids[i]==root_output[i]->expr_id() &&
                execution.public_schema.fields[i].name==root_output[i]->name() &&
                execution.public_schema.fields[i].data_type.EqualsIncludingCollation(root_output[i]->data_type()) &&
                execution.public_schema.fields[i].nullable==root_output[i]->nullable(),
                "upper Window final public output differs from its real P/F root");
    }
    return {std::move(execution),false,runtime,scenario,maps};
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
enum class HashUpper { None, Keep, Drop, Multi, Empty };
struct HashCase {
    Kind kind=Kind::Rank;bool tuple=false,descending=false,nulls_first=true,stronger=false;
    HashUpper upper=HashUpper::None;uint32_t buckets=4;
};
struct HashBuilt {
    NativeRDDExecution execution;
    bool owner_closed = false;
    std::weak_ptr<NativePlanningRuntime> runtime;
    HashCase scenario;
};
c::LogicalPlan::Ptr hash_upper(d::Connection &connection,const c::LogicalPlan::Ptr &window,HashUpper upper) {
    if(upper==HashUpper::None)return window;
    const auto project=[](const c::LogicalPlan::Ptr &child,const std::vector<size_t> &slots,
            const std::vector<std::string> &names)->c::LogicalPlan::Ptr {
        c::Project::ProjectList output;const auto input=child->output();
        for(size_t i=0;i<slots.size();++i)output.push_back(make<c::Alias>(input.at(slots[i]),names.at(i)));
        return make<c::Project>(std::move(output),child);
    };
    const auto predicate=[&](const c::LogicalPlan::Ptr &child,size_t slot,bool empty)->c::LogicalPlan::Ptr {
        const auto input=child->output();
        c::Expression::Ptr condition=make<c::IsNotNull>(input.at(slot));
        if(empty)condition=CatalystExpressionCompiler(connection,c::AttributeSeq(input)).bind_comparison(
            make<c::EqualTo>(input.at(slot),make<c::Literal>(d::Value::BIGINT(0))));
        return make<c::Filter>(condition,child);
    };
    if(upper==HashUpper::Keep)return project(window,{0,1,2,3},{"kept_grp","kept_key","kept_value","kept_ranking"});
    if(upper==HashUpper::Drop)return project(window,{3,3},{"duplicate","duplicate"});
    if(upper==HashUpper::Empty)return predicate(window,3,true);
    auto lower=predicate(window,1,false);
    auto middle=project(lower,{2,3,0,1},{"payload","ranking","grp","key"});
    auto filtered=predicate(middle,0,false);
    return project(filtered,{1,0},{"ranking","payload"});
}
std::string hash_order(const HashCase &scenario,bool full=false) {
    std::string order="key "+std::string(scenario.descending?"DESC":"ASC")+
        (scenario.nulls_first?" NULLS FIRST":" NULLS LAST");
    if(scenario.kind==Kind::RowNumber || scenario.kind==Kind::All || (full && scenario.stronger))
        order+=",value ASC NULLS LAST";
    return order;
}
std::string hash_oracle(const std::string &source,const HashCase &scenario,std::optional<uint32_t> bucket={},bool sorted=false) {
    const auto partition=std::string("grp")+(scenario.tuple?",value":"");
    std::string select="grp,key,value";
    const auto kinds=scenario.kind==Kind::All?std::vector<Kind>{Kind::RowNumber,Kind::Rank,Kind::DenseRank}:std::vector<Kind>{scenario.kind};
    for(auto kind:kinds) {
        const auto fn=kind==Kind::RowNumber?"row_number":kind==Kind::Rank?"rank":"dense_rank";
        const auto name=kind==Kind::RowNumber?"rn":kind==Kind::Rank?"ranking":"dense";
        select+=","+std::string(fn)+"() OVER (PARTITION BY "+partition+" ORDER BY "+hash_order(scenario)+
            " ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS "+name;
    }
    const auto first=scenario.kind==Kind::RowNumber || scenario.kind==Kind::All?"rn":scenario.kind==Kind::Rank?"ranking":"dense";
    std::string base="SELECT "+select+" FROM "+source;
    if(bucket)base+=" WHERE hash("+partition+")%"+std::to_string(scenario.buckets)+"="+std::to_string(*bucket);
    std::string result="SELECT * FROM ("+base+") w";
    if(scenario.upper==HashUpper::Drop)result="SELECT "+std::string(first)+","+first+" FROM ("+base+") w";
    if(scenario.upper==HashUpper::Multi)result="SELECT "+std::string(first)+",value FROM ("+base+") w WHERE key IS NOT NULL AND value IS NOT NULL";
    if(scenario.upper==HashUpper::Empty)result+=" WHERE "+std::string(first)+"=0";
    if(sorted)result+=" ORDER BY grp ASC NULLS FIRST"+std::string(scenario.tuple?",value ASC NULLS FIRST":"")+","+hash_order(scenario,true);
    return result;
}
void hash_native_shape(d::Connection &connection,const NativeTaskFragment &fragment) {
    const auto restored=restore_native_task_plan(connection,fragment);
    auto *node=restored.root.get();unsigned before=0,after=0,windows=0;bool seen=false;
    while(node) {
        if(node->type==d::LogicalOperatorType::LOGICAL_ORDER_BY) {if(seen)++after;else ++before;}
        if(node->type==d::LogicalOperatorType::LOGICAL_WINDOW) {++windows;seen=true;}
        check(node->children.size()<=1,"Hash Window kernel acquired an unrelated multi-input graph");
        node=node->children.empty()?nullptr:node->children[0].get();
    }
    check(windows==1 && before==1 && after==1,
        "Hash Window native body must retain actual inner Sort, Window, and full outer restore Order");
}
HashBuilt compile_hash(const TableDefinition &fixed,const HashCase & scenario,bool owner_call=false) {
    if (!owner_call) {
        e::PlanningHeapHost host;std::optional<HashBuilt> result;
        host.invoke([&](e::PlanningOwnerAccess &) {
            auto binding=util::ThreadContext::bind_root();result.emplace(compile_hash(fixed,scenario,true));
        });
        host.collect();host.close();result->owner_closed=true;return std::move(*result);
    }
    auto access=e::CurrentAccess::get();
    auto runtime=NativePlanningRuntime::create_native_safe();auto connection_owner=NativeReadConnectionAttachment::create(std::make_unique<d::Connection>(runtime->database()));
    auto connection=connection_owner.get();
    auto context=NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    auto services=Services::create(runtime,context);
    auto conf=sql::internal::SQLConf::create_native_safe();configure(conf);
    conf->set_conf_string("spark.sql.shuffle.partitions",std::to_string(scenario.buckets));
    if(scenario.upper==HashUpper::Multi)configure_upper(conf,Upper::Multi);
    if(scenario.upper==HashUpper::Empty)configure_upper(conf,Upper::Empty);
    NativeReadSessionOptions options;
    options.planner.join_selection.join_selection.num_shuffle_partitions=int32_t(scenario.buckets);
    options.preparations.requirements.num_shuffle_partitions=int32_t(scenario.buckets);
    options.preparations.requirements.default_num_shuffle_partitions=int32_t(scenario.buckets);
    auto session=NativeReadSession::create(access,connection_owner,make_bound_native_read_catalog(access),make<Hints>(),c::NativeSQLConfLease::acquire(conf),
        make<sql::ExperimentalMethods>(),make<NativeSparkPlanRDDBackend>(NativePlanningServicesAttachment::from(c::qualify_native(services))),make_native_read_log_diagnostics(access),
        NativeReadCachePolicy::DisabledRegistration,options);
    auto query=test::scan_query_fixture("hash_orders",fixed);
    auto splits=make<SplitCounter>();
    auto provider=make_native_fixed_read_builder(access,{{"hash_orders",fixed}},NativeFixedSplitProvider::make(access,std::tuple{splits},
        [](e::PlanningOwnerAccess &,const std::tuple<Borrow<SplitCounter>> &capture,p::SourcePartitionDomain domain) {
        auto splits=std::get<0>(capture);
        ++splits->value;return p::fixed_source_domain_partitions(domain);
    }));
    auto input=build_catalyst_query(*connection,query,provider);const auto attributes=input->output();
    CatalystExpressionCompiler compiler(*connection,c::AttributeSeq(attributes));
    c::Expression::Children partitions{attributes[0]};if(scenario.tuple)partitions.push_back(attributes[2]);
    c::SortOrder::Ordering orders{compiler.bind_order(make<c::SortOrder>(attributes[1],
        scenario.descending?c::SortDirection::descending():c::SortDirection::ascending(),
        scenario.nulls_first?c::NullOrdering::nulls_first():c::NullOrdering::nulls_last()))};
    if(scenario.kind==Kind::RowNumber || scenario.kind==Kind::All)
        orders.push_back(compiler.bind_order(make<c::SortOrder>(attributes[2],c::SortDirection::ascending(),c::NullOrdering::nulls_last())));
    if(scenario.stronger) {
        c::SortOrder::Ordering full;
        for(const auto &key:partitions)full.push_back(compiler.bind_order(make<c::SortOrder>(key,c::SortDirection::ascending(),c::NullOrdering::nulls_first())));
        full.insert(full.end(),orders.begin(),orders.end());
        full.push_back(compiler.bind_order(make<c::SortOrder>(attributes[2],c::SortDirection::ascending(),c::NullOrdering::nulls_last())));
        input=make<c::Sort>(full,false,make<c::RepartitionByExpression>(partitions,input,int32_t(scenario.buckets)));
    }
    auto frame=make<c::SpecifiedWindowFrame>(c::RowFrame,make<c::UnboundedPreceding>(),make<c::CurrentRow>());
    auto specification=make<c::WindowSpecDefinition>(partitions,orders,frame);
    c::Expression::Children internal;for(const auto &order:orders)internal.push_back(order->child());
    c::Window::WindowExpressions windows;
    for(auto kind:scenario.kind==Kind::All?std::vector<Kind>{Kind::RowNumber,Kind::Rank,Kind::DenseRank}:std::vector<Kind>{scenario.kind}) {
        const auto name=kind==Kind::RowNumber?"rn":kind==Kind::Rank?"ranking":"dense";
        windows.push_back(make<c::Alias>(make<c::WindowExpression>(function(*connection,kind,internal),specification),name));
    }
    const auto logical_window=make<c::Window>(windows,partitions,orders,input);
    auto logical=hash_upper(*connection,logical_window,scenario.upper);
    const auto qe=session->execute_plan(logical);
    const auto view=qe->to_rdd();
    const auto before_export=services->compilations;
    const auto wrapper=e::export_execution_rdd(view);
    check(services->compilations==before_export,"Window export fabricated supported direct Task compilation");
    const auto native=cast<NativeBatchPlanningRDD>(cast<e::SQLPlanningRDD>(view)->sql_rdd());
    const auto root=native;
    check(root && native_window_input(*root),"Hash Window did not use its actual Window/upper RDD chain");
    const auto window=native_window_input(*root);window->validate();
    std::string upper_shape;bool refined=false;NativeBatchPlanningRDD::Ptr cursor=root;
    while(cursor!=window) {
        const auto narrow=cast<NativeNarrowPlanningRDD>(cursor);
        check(bool(narrow),"Hash Window upper consumer is not an actual narrow P/F");
        const auto project=cast<e::ProjectExec>(narrow->region());
        const auto filter=cast<e::FilterExec>(narrow->region());
        check(project || filter,"Hash Window upper contains another operator family");
        upper_shape+=project?'P':'F';
        if(filter) {const auto input=filter->child()->output(),output=filter->output();
            for(size_t i=0;i<input.size();++i)refined|=input[i]->nullable() && !output[i]->nullable();}
        cursor=narrow->parent();
    }
    const std::string expected_shape=scenario.upper==HashUpper::None?"":scenario.upper==HashUpper::Multi?"PFPF":
        scenario.upper==HashUpper::Empty?"F":"P";
    check(upper_shape==expected_shape,"Hash Window actual upper P/F shape changed");
    if(scenario.upper==HashUpper::Multi)check(refined,"Hash Window actual upper Filters lost nullable refinement");
    const auto sorted=cast<NativeNarrowPlanningRDD>(window->parent());
    const auto shuffle=sorted?cast<NativeShuffledPlanningRDD>(sorted->parent()):Borrow<NativeShuffledPlanningRDD>{};
    const auto actual=cast<e::window::WindowExec>(window->region());
    check(shuffle && shuffle->hash_binding() && window->window_binding()->hash_binding()==shuffle->hash_binding() &&
        actual && actual->partition_spec().size()==(scenario.tuple?2U:1U) &&
        e::exchange::ValidateRequirements::validate_node(*actual) && !window->partitioner() &&
        window->get_num_partitions()==int32_t(scenario.buckets),
        "Hash Window changed actual binding, prepared tuple/domain, or Spark RDD partitioner semantics");
    if(scenario.stronger)check(actual->output_ordering().size()==partitions.size()+orders.size()+1,
        "Hash Window lost its stronger actual child ordering outside PARTITION BY and Window ORDER");
    const auto task_inputs=window->task_inputs();
    check(task_inputs.size()==1 && task_inputs[0].owner==shuffle &&
        task_inputs[0].boundary==actual->child()->children()[0] &&
        window->window_binding()->input_layout()->owner()==window->parent(),
        "Hash Window confused full Sort input layout with actual Shuffle Task cutoff");
    for(uint32_t i=0;i<scenario.buckets;++i)
        check(window->partitions()->at(i)==window->parent()->partitions()->at(i),"Hash Window changed bucket partition identity");
    auto source=shuffle->parent();while(const auto narrow=cast<NativeNarrowPlanningRDD>(source))source=narrow->parent();
    const auto fixed_source=cast<NativeDataSourcePlanningRDD>(source);
    check(fixed_source && fixed_source->get_num_partitions()==3 && splits->value==1,"Hash Window changed its fixed three-map source domain");
    auto execution=lower_native_rdd_execution(view,{p::PlanId(420),0},p::SessionId(421));
    check(services->compilation_thread==std::this_thread::get_id(),"Hash Window EP compilation escaped owner");
    const PlanStage *maps=nullptr,*final=nullptr;
    for(const auto &stage:execution.query.stages)if(stage.id==execution.query.result_stage)final=&stage;else maps=&stage;
    check(execution.query.validation && execution.query.stages.size()==2 && maps && final && maps->tasks.size()==3 &&
        final->tasks.size()==scenario.buckets && maps->exchanges.size()==1 &&
        maps->exchanges[0].kind==ExchangeKind::Hash && maps->exchanges[0].buckets==scenario.buckets && final->shuffle_reads.empty(),
        "Hash Window changed original Hash Shuffle/Stage/Task domain or enabled unqualified coalescing");
    const auto expected_fields=[&] {std::vector<uint32_t> result;for(auto ordinal:shuffle->hash_binding()->input_ordinals())result.push_back(shuffle->input_schema().at(ordinal).id);return result;}();
    check(maps->exchanges[0].hash_fields()==expected_fields,"Hash Window EP key tuple differs from original native Hash binding");
    for(const auto &task:final->tasks) {
        check(task.id<scenario.buckets && task.partition_id==task.id && task.input_ports.size()==1 &&
            task.input_ports[0].kind==PartitionReadKind::Shuffle && task.input_ports[0].exchange==maps->exchanges[0].id,
            "Hash Window Task does not use its explicit original Shuffle bucket read");
        std::set<uint32_t> covered;
        for(auto index:task.input_ports[0].inputs) {
            const auto &read=task.inputs.at(index);check(read.producer && read.producer->stage_id==maps->id &&
                read.producer->partition==task.id,"Hash Window read changed producer or bucket identity");
            if(read.shuffle) {
                check(read.shuffle->map_begin==0 && read.shuffle->map_end==3 && read.shuffle->bucket_end==task.id+1,"Hash Window read acquired a partial or multi-bucket domain");
                for(uint32_t map=read.shuffle->map_begin;map<read.shuffle->map_end;++map)covered.insert(map);
            } else covered.insert(read.producer->task_id);
        }
        check(covered.size()==3 && *covered.begin()==0 && *covered.rbegin()==2,"Hash Window bucket read lost a selected source map");
        const auto &fragment=plan_native_fragment(*final,task);NativeTaskFragment common;
        if(is_native_region(fragment)) {
            size_t found=0;
            for(const auto &node:decode_native_region(fragment).nodes)if(node.fragment.window) {
                ++found;common=node.fragment;
                check(node.inputs.size()==1 && node.inputs[0].node==0 && node.inputs[0].external==task.input_ports[0].port,
                    "HashWindow native region input is internal Sort/Narrow instead of external Shuffle");
            }
            check(found==1,"Hash Window region lost its unique common computation");
        } else common=fragment;
        const bool retained_lineage = common.format_version == 61;
        if (!(common.window && !common.window_frames && !common.composition &&
            (retained_lineage ? !common.output_lineage.empty() : common.output_lineage.empty()) &&
            (retained_lineage || common.format_version==(scenario.tuple?55U:8U)) &&
            common.partitioning.scope==NativePartitionScope::HashWindow &&
            common.partitioning.keys.size()==partitions.size() && common.output_schema==prepare_native_rdd_output_schema(*window))) {
            throw std::runtime_error("Hash Window capability mismatch: format=" + std::to_string(common.format_version) +
                " scope=" + std::to_string(unsigned(common.partitioning.scope)) + " frames=" +
                std::to_string(common.window_frames) + " lineage=" + std::to_string(common.output_lineage.size()) +
                " keys=" + std::to_string(common.partitioning.keys.size()) + " schema_equal=" +
                std::to_string(common.output_schema==prepare_native_rdd_output_schema(*window)));
        }
        for(size_t i=0;i<common.partitioning.keys.size();++i)
            check(common.partitioning.keys[i].field==expected_fields[i],"Hash Window native key tuple differs from actual Shuffle fields");
        if (retained_lineage) {
            check(common.sources.size() == 1, "Hash Window lineage has a foreign input");
            const auto &source = common.sources[0];
            check(std::all_of(common.output_lineage.begin(), common.output_lineage.end(), [&](const auto &lineage) {
                const auto input = std::find_if(source.schema.begin(), source.schema.end(),
                    [&](const auto &field) { return field.id == lineage.source.field; });
                return lineage.source.port == source.port && input != source.schema.end() &&
                    lineage.output == common.output_schema.at(size_t(input - source.schema.begin())).id;
            }), "Hash Window lineage must refer to unchanged input slots");
        }
        hash_native_shape(*connection,common);
        if(scenario.upper!=HashUpper::None)
            check(!native_output_fragment(fragment,execution.query.result_port).window,
                "Hash Window upper output substituted its projection into common Window body");
    }
    const auto output=root->region()->output();
    check(execution.output_expr_ids.size()==output.size(),"Hash Window final layout lost actual root identity");
    for(size_t i=0;i<output.size();++i)check(execution.output_expr_ids[i]==output[i]->expr_id() &&
        execution.public_schema.fields[i].name==output[i]->name() &&
        execution.public_schema.fields[i].data_type.EqualsIncludingCollation(output[i]->data_type()) &&
        execution.public_schema.fields[i].nullable==output[i]->nullable(),"Hash Window final public metadata differs from actual root");
    return {std::move(execution),false,runtime,scenario};
}
struct GroupLimitCase { int32_t limit; bool descending=false, nulls_first=true, empty=false, enabled=true, inherited=false; };
struct GroupLimitBuilt {
    NativeRDDExecution execution;
    std::weak_ptr<NativePlanningRuntime> runtime;
};
GroupLimitBuilt compile_group_limit(const TableDefinition &fixed,const GroupLimitCase &scenario) {
    e::PlanningHeapHost host;std::optional<GroupLimitBuilt> result;
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto binding=util::ThreadContext::bind_root();
        auto runtime=NativePlanningRuntime::create_native_safe();
        auto context=NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
            NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
        auto services=Services::create(runtime,context);
        auto connection_owner=NativeReadConnectionAttachment::create(std::make_unique<d::Connection>(runtime->database()));
        auto connection=connection_owner.get();
        auto conf=sql::internal::SQLConf::create_native_safe();configure(conf);
        conf->set_conf_string("spark.sql.shuffle.partitions","4");
        // The explicit logical candidate tests the actual strategy/backend;
        // disabling inference also proves the ordinary Window fallback below.
        conf->set_conf_string("spark.sql.optimizer.excludedRules",
            conf->get_conf_string("spark.sql.optimizer.excludedRules").value_or("")+
            ",org.apache.spark.sql.catalyst.optimizer.InferWindowGroupLimit");
        NativeReadSessionOptions options;
        if (scenario.inherited) options.preparations.remove_redundant_window_group_limits = false;
        options.planner.join_selection.join_selection.num_shuffle_partitions=4;
        options.preparations.requirements.num_shuffle_partitions=4;
        options.preparations.requirements.default_num_shuffle_partitions=4;
        auto backend=make<NativeSparkPlanRDDBackend>(NativePlanningServicesAttachment::from(c::qualify_native(services)));
        auto session=NativeReadSession::create(access,connection_owner,make_bound_native_read_catalog(access),make<Hints>(),
            c::NativeSQLConfLease::acquire(conf),make<sql::ExperimentalMethods>(),backend,
            make_native_read_log_diagnostics(access),NativeReadCachePolicy::DisabledRegistration,options);
        auto query=test::scan_query_fixture("candidate_orders",fixed);
        auto provider=make_native_fixed_read_builder(access,{{"candidate_orders",fixed}},
            NativeFixedSplitProvider::make(access,std::tuple<>{},
                [](e::PlanningOwnerAccess &,const std::tuple<> &,p::SourcePartitionDomain domain) {
                    return p::fixed_source_domain_partitions(domain);
                }));
        auto input=build_catalyst_query(*connection,query,provider);const auto attributes=input->output();
        CatalystExpressionCompiler compiler(*connection,c::AttributeSeq(attributes));
        // Keep typed source partitions and the Final->Window path even when
        // the runtime input has no rows; a literal false may erase the plan.
        if(scenario.empty)input=make<c::Filter>(compiler.bind_comparison(make<c::EqualTo>(attributes[1],attributes[2])),input);
        c::Expression::Children partitions{attributes[0]};
        c::SortOrder::Ordering orders{
            compiler.bind_order(make<c::SortOrder>(attributes[1],scenario.descending?c::SortDirection::descending():c::SortDirection::ascending(),
                scenario.nulls_first?c::NullOrdering::nulls_first():c::NullOrdering::nulls_last())),
            compiler.bind_order(make<c::SortOrder>(attributes[2],c::SortDirection::ascending(),c::NullOrdering::nulls_last()))};
        auto rank=function(*connection,Kind::RowNumber);
        auto frame=make<c::SpecifiedWindowFrame>(c::RowFrame,make<c::UnboundedPreceding>(),make<c::CurrentRow>());
        auto specification=make<c::WindowSpecDefinition>(partitions,orders,frame);
        if (scenario.inherited) {
            // Retain a real ordered, filtered Hash input under Partial and Final.
            // Ranking the same prefix twice keeps the original SQL oracle valid.
            c::Window::WindowExpressions first{make<c::Alias>(make<c::WindowExpression>(rank,specification),"first_rn")};
            const auto ranked = make<c::Window>(first,partitions,orders,input);
            const auto fields = ranked->output();
            const auto keep = CatalystExpressionCompiler(*connection,c::AttributeSeq(fields)).bind_comparison(
                make<c::LessThanOrEqual>(fields.back(),make<c::Literal>(d::Value::BIGINT(scenario.limit))));
            c::Project::ProjectList original(attributes.begin(),attributes.end());
            input = make<c::Project>(std::move(original),make<c::Filter>(keep,ranked));
        }
        if(scenario.enabled)input=make<c::WindowGroupLimit>(partitions,orders,rank,scenario.limit,input);
        c::Window::WindowExpressions windows{make<c::Alias>(make<c::WindowExpression>(rank,specification),"rn")};
        auto window=make<c::Window>(windows,partitions,orders,input);
        const auto output=window->output();
        auto predicate=CatalystExpressionCompiler(*connection,c::AttributeSeq(output)).bind_comparison(
            make<c::LessThanOrEqual>(output.back(),make<c::Literal>(d::Value::BIGINT(scenario.limit))));
        auto qe=session->execute_plan(make<c::Filter>(predicate,window));
        const auto view=qe->to_rdd();
        unsigned partial=0,final=0;
        qe->executed_plan()->foreach([&](const e::SparkPlan::Ptr &node) {
            if(const auto candidate=cast<e::window::WindowGroupLimitExec>(node)) {
                (candidate->mode()==e::window::WindowGroupLimitMode::Partial?partial:final)++;
                check(candidate->partition_spec().size()==1 && candidate->order_spec().size()==2 &&
                    candidate->limit()==scenario.limit && e::exchange::ValidateRequirements::validate_node(*candidate),
                    "WindowGroupLimit lost its actual single-key ordering/distribution contract");
            }
        });
        check(scenario.enabled?(partial==1 && final==1):(partial==0 && final==0),
            "WindowGroupLimit strategy omitted a phase or changed the disabled fallback");
        auto native=cast<NativeBatchPlanningRDD>(cast<e::SQLPlanningRDD>(view)->sql_rdd());
        if (scenario.inherited) {
            const auto ordinary = native_window_input(*native);
            const auto complete = cast<NativeWindowGroupLimitPlanningRDD>(ordinary->parent());
            const auto retained = complete ? cast<NativeWindowGroupLimitPlanningRDD>(complete->parent()) : nullptr;
            check(retained && complete->hash_binding() && !complete->hash_reader() && !retained->hash_binding() &&
                retained->actual()->mode() == e::window::WindowGroupLimitMode::Partial &&
                !cast<e::SortExec>(retained->parent()->region()),
                "inherited WindowGroupLimit lost its retained Partial or added a redundant Sort");
        } else if(scenario.enabled) {
            const auto ordinary=native_window_input(*native);
            const auto candidate=ordinary?cast<NativeWindowGroupLimitPlanningRDD>(ordinary->parent()):Borrow<NativeWindowGroupLimitPlanningRDD>{};
            check(bool(candidate),"ordinary Window bypassed its actual Final candidate output");candidate->validate();
            const auto reader=candidate->hash_reader();
            const auto local=reader?cast<NativeWindowGroupLimitPlanningRDD>(reader->parent()):Borrow<NativeWindowGroupLimitPlanningRDD>{};
            check(local && local->actual()->mode()==e::window::WindowGroupLimitMode::Partial &&
                candidate->actual()->mode()==e::window::WindowGroupLimitMode::Final &&
                candidate->get_num_partitions()==4 && local->get_num_partitions()==3,
                "WindowGroupLimit lost its actual Partial/Hash/Final RDD domains");local->validate();
            const auto partial_inputs = local->task_inputs();
            const auto final_inputs = candidate->task_inputs();
            check(partial_inputs.size() == 1 && partial_inputs.front().owner == local->parent() &&
                partial_inputs.front().boundary == local->actual()->child() &&
                final_inputs.size() == 1 && final_inputs.front().owner == reader &&
                final_inputs.front().boundary == candidate->actual()->child()->children()[0],
                "WindowGroupLimit confused the local parent with the final Hash reader");
            const auto inputs=ordinary->task_inputs();
            check(inputs.size()==1 && inputs[0].owner==candidate,
                "ordinary Window Task cutoff bypassed Final candidate filtering");
            const auto actual=cast<e::window::WindowExec>(ordinary->region());
            const auto frozen=ordinary->window_binding();
            const auto layout=frozen->input_layout();const auto hash=frozen->hash_binding();
            check(actual && layout->owner()==candidate && hash==reader->hash_binding(),
                "Window binding must retain its actual Final output and original Hash witness");
            auto metadata_session=services->open_compile_session();
            for(unsigned repeat=0;repeat<2;++repeat)frozen->revalidate(metadata_session->connection(),*actual);
            check(frozen->input_layout()==layout && frozen->hash_binding()==hash && ordinary->task_inputs()[0].owner==candidate,
                "Final revalidation changed frozen metadata or bypassed the computed candidate cutoff");
            auto partial_window=make<e::window::WindowExec>(actual->window_expressions(),actual->partition_spec(),actual->order_spec(),local->region());
            rejects([&]{backend->window(partial_window,local);});
            for(int32_t bad_limit:{0,1001}) {
                const auto invalid=make<e::window::WindowGroupLimitExec>(partitions,orders,rank,bad_limit,
                    e::window::WindowGroupLimitMode::Partial,local->parent()->region());
                rejects([&]{backend->window_group_limit(invalid,local->parent());});
            }
            const auto wrong_final=make<e::window::WindowGroupLimitExec>(partitions,orders,rank,scenario.limit+1,
                e::window::WindowGroupLimitMode::Final,candidate->parent()->region());
            rejects([&]{backend->window_group_limit(wrong_final,candidate->parent());});
            const auto raw=make<e::window::WindowGroupLimitExec>(partitions,orders,make<c::RowNumber>(),scenario.limit,
                e::window::WindowGroupLimitMode::Partial,local->parent()->region());
            rejects([&]{backend->window_group_limit(raw,local->parent());});
            const auto unsupported_rank=bind_native_ranking_window(*connection,make<c::Rank>(c::Expression::Children{attributes[1],attributes[2]}));
            const auto unsupported=make<e::window::WindowGroupLimitExec>(partitions,orders,unsupported_rank,scenario.limit,
                e::window::WindowGroupLimitMode::Partial,local->parent()->region());
            rejects([&]{backend->window_group_limit(unsupported,local->parent());});
        }
        auto execution=lower_native_rdd_execution(view,{p::PlanId(700),0},p::SessionId(701));
        size_t hash_writers=0,candidates=0;
        for(const auto &stage:execution.query.stages) {
            for(const auto &exchange:stage.exchanges)if(exchange.kind==ExchangeKind::Hash) {
                ++hash_writers;check(exchange.buckets==4,"WindowGroupLimit changed its selected Hash domain");
            }
            for(const auto &task:stage.tasks) {
                const auto &fragment=plan_native_fragment(stage,task);
                const auto inspect=[&](const NativeTaskFragment &leaf) {
                    if (leaf.format_version == 89 || leaf.format_version == 97) {
                        ++candidates;
                        check(leaf.partitioning.scope == NativePartitionScope::PartialWindow,
                            "ordered candidate claimed a complete window domain");
                    }
                };
                if(is_native_region(fragment))for(const auto &node:decode_native_region(fragment).nodes)inspect(node.fragment);
                else inspect(fragment);
            }
        }
        check(hash_writers==1 && (scenario.enabled?candidates>0:candidates==0),
            "WindowGroupLimit lost its actual Hash writer/candidates or altered the disabled fallback");
        check(execution.public_schema.fields.size()==4 && execution.output_expr_ids.size()==4 &&
            native->region()->output().size()==4,"WindowGroupLimit leaked temporary rank columns");
        result.emplace(GroupLimitBuilt{std::move(execution),runtime});
    });
    host.collect();host.close();check(result->runtime.expired(),"WindowGroupLimit retained planning runtime");
    return std::move(*result);
}
std::string local_result_relation(const DeliveredQueryResult &, const std::string &);

void inferred_group_limit(const Directory &directory, DuckDBExecutor &oracle, const Endpoint &first,
        const Endpoint &second, const TableDefinition &fixed, const std::string &source) {
    auto runtime = NativePlanningRuntime::create_native_safe();
    auto context = NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
        NativeShuffleHostOptions(false, NoExternalDriverRegistration{}, {}));
    NativeReadPlanningApplication application(runtime, context);
    unsigned serial = 0;
    struct Predicate { int64_t limit; const char *op; bool reversed; bool eligible; };
    for (const auto &[limit, op, reversed, eligible] : std::vector<Predicate>{
            {1,"<=",false,true}, {3,"<=",false,true}, {1000,"<=",false,true},
            {1001,"<=",false,false}, {INT64_MAX,"<=",false,false}, {0,"<=",false,false},
            {1,"<",false,false}, {3,"<",false,true}, {3,">",true,true}, {3,">=",true,true},
            {3,"=",false,true}, {3,">",false,false}}) {
        for (const bool enabled : {true, false}) {
            auto query = test::ranked_filter_query(fixed, limit);
            const auto rank = bind_column(1,"ranked",query.native_blocks.front().output_schema,"rn");
            const auto bound = integer_expression(limit);
            query.native_blocks.back().filter = reversed ? comparison_expression(op,bound,rank) :
                                                          comparison_expression(op,rank,bound);
            NativePlanningOptions options;
            set_native_optimizer_rule(options.optimizer, "window-group-limit", enabled);
            options.source_small_file_packing = false;
            auto prepared = native_preparation_detail::prepare_standard_read(4, options, false, false, false);
            auto compiled = application.compile(query, {{"window_source", fixed}}, prepared.conf, prepared.configure,
                prepared.identity, prepared.session, [] {}, scalar_storage_schema(query.native_blocks.back().output_schema));
            bool candidate = false, complete = false;
            const auto inspect = [&](const auto &self, const NativeTaskFragment &fragment) -> void {
                if (fragment.format_version == 89 || fragment.format_version == 97) candidate = true;
                else if (fragment.window) complete = true;
                if (is_native_region(fragment))
                    for (const auto &node : decode_native_region(fragment).nodes) self(self, node.fragment);
            };
            for (const auto &stage : compiled.query.stages)
                for (const auto &task : stage.tasks) inspect(inspect, plan_native_fragment(stage, task));
            if (!complete || candidate != (enabled && eligible)) throw std::runtime_error(
                "BIGINT rank plan lost its complete Window or inferred the wrong candidate at " +
                std::to_string(limit) + " enabled=" + std::to_string(enabled));
            const auto expected = "SELECT * FROM (SELECT grp,key,value,row_number() OVER "
                "(PARTITION BY grp ORDER BY key NULLS FIRST,value NULLS LAST) AS rn FROM " +
                source + ") ranked WHERE " + (reversed ? std::to_string(limit) + op + "rn" :
                    std::string("rn") + op + std::to_string(limit));
            test::RegisteredCoordinator coordinator(directory.path/("rank-filter-"+std::to_string(serial++)), {first,second});
            const auto result = coordinator.execute_result(compiled.query, QueryResultDelivery::LocalFile);
            const auto actual = local_result_relation(result, expected);
            check(oracle.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+") "
                "(SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows == 0,
                "inferred ROW_NUMBER changed NULLs, ties, duplicates or final rank filtering");
        }
    }
}

void run_group_limit(const Directory &directory,DuckDBExecutor &oracle,const Endpoint &first,const Endpoint &second) {
    const auto a=directory.path/"candidate-a.parquet",b=directory.path/"candidate-b.parquet";
    const std::string rows="SELECT * FROM (VALUES (NULL::BIGINT,NULL::BIGINT,7::BIGINT),(NULL,1,10),"
        "(1,NULL,5),(1,1,10),(1,1,20),(1,2,30),(1,2,30),(2,1,NULL),(2,3,50)) t(grp,key,value)";
    oracle.query("COPY ("+rows+") TO "+sql_string(a.string())+" (FORMAT PARQUET)");
    oracle.query("COPY ("+rows+") TO "+sql_string(b.string())+" (FORMAT PARQUET)");
    const auto fixed=discover_parquet_table({a,b,a});
    const auto source="read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+","+sql_string(a.string())+"])";
    inferred_group_limit(directory, oracle, first, second, fixed, source);
    const std::vector<GroupLimitCase> cases{{1},{3,true,false},{100,false,false},{1000},{3,false,true,true},
        {3,false,true,false,false},{3,false,true,true,false},{3,false,true,false,true,true}};
    std::vector<GroupLimitBuilt> plans;
    for (const auto &scenario : cases) {
        try {
            plans.push_back(compile_group_limit(fixed, scenario));
        } catch (const std::exception &error) {
            throw std::runtime_error("WindowGroupLimit scenario " + std::to_string(plans.size()) +
                " limit=" + std::to_string(scenario.limit) + " empty=" + std::to_string(scenario.empty) +
                " enabled=" + std::to_string(scenario.enabled) + ": " + error.what());
        }
    }
    for(size_t iteration=0;iteration<=plans.size();++iteration) {
        const size_t index=iteration==plans.size()?0:iteration;const auto &scenario=cases[index];
        test::RegisteredCoordinator coordinator(directory.path/("candidate-run-"+std::to_string(iteration)),{first,second});
        const auto result=coordinator.execute(plans[index].execution.query);
        const auto order="key "+std::string(scenario.descending?"DESC":"ASC")+
            (scenario.nulls_first?" NULLS FIRST":" NULLS LAST")+",value ASC NULLS LAST";
        const auto expected="SELECT * FROM (SELECT grp,key,value,row_number() OVER (PARTITION BY grp ORDER BY "+order+
            ") AS rn FROM "+source+(scenario.empty?" WHERE key=value":"")+") ranked WHERE rn <= "+std::to_string(scenario.limit);
        const auto actual="SELECT * FROM read_parquet("+sql_string(result.string())+")";
        check(oracle.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+") "
            "(SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
            "WindowGroupLimit changed cross-map groups, NULLs, ties or duplicate row bags");
    }
}
void run_hash(const Directory &directory,DuckDBExecutor &oracle,const Endpoint &first,const Endpoint &second) {
    const auto a=directory.path/"hash-a.parquet",b=directory.path/"hash-b.parquet";
    // Four actual groups (three BIGINTs and NULL) force a collision at two
    // buckets and empty buckets at eight. Remote delivery omits empty bucket
    // files (retaining one schema-bearing file only for an entirely empty
    // result); selected Task identities below still cover every bucket.
    const std::string groups="(SELECT i::BIGINT AS grp FROM range(3) t(i))";
    const auto data="SELECT grp,key,value FROM "+groups+" g CROSS JOIN (VALUES (NULL::BIGINT,7::BIGINT),(1,10),(1,20),(2,NULL),(2,20),(2,20)) v(key,value) UNION ALL SELECT NULL::BIGINT,1::BIGINT,10::BIGINT";
    oracle.query("COPY ("+data+") TO "+sql_string(a.string())+" (FORMAT PARQUET)");
    oracle.query("COPY ("+data+") TO "+sql_string(b.string())+" (FORMAT PARQUET)");
    const auto fixed=discover_parquet_table({a,b,a});
    const auto source="read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+","+sql_string(a.string())+"])";
    const std::vector<HashCase> cases{
        {Kind::RowNumber},{Kind::Rank,false,true,false,true},{Kind::DenseRank,true,false,false},
        {Kind::All,true,true,true},{Kind::Rank,false,false,true,true,HashUpper::Keep},
        {Kind::All,false,false,true,false,HashUpper::Drop},
        {Kind::Rank,true,false,true,false,HashUpper::Multi},
        {Kind::Rank,false,false,true,false,HashUpper::Empty},
        {Kind::Rank,false,false,true,true,HashUpper::None,8},
        {Kind::Rank,false,false,true,false,HashUpper::None,2}};
    std::vector<HashBuilt> plans;std::vector<std::string> artifacts;
    for(const auto &scenario:cases) {
        plans.push_back(compile_hash(fixed,scenario));const auto &built=plans.back();
        check(built.owner_closed && built.runtime.expired(),"Hash Window artifact retained compilation owners");
        artifacts.push_back(encode_plan(built.execution.query,"hash-window-replay"));
    }
    d::DuckDB database(nullptr);d::Connection reference(database);size_t hash_selected=0;
    for(size_t run=0;run<plans.size()+2;++run) {
        const auto index=run<plans.size()?run:run==plans.size()?size_t(3):size_t(6);
        const auto &built=plans[index];const auto &scenario=built.scenario;
        test::RegisteredCoordinator coordinator(directory.path/("hash-run-"+std::to_string(run)),{first,second});
        const auto result=coordinator.execute_result(built.execution.query,QueryResultDelivery::RemotePartitions);
        // Match the existing query-result delivery contract, independently
        // deriving all expected nonempty buckets from the complete-input oracle.
        std::set<uint32_t> expected_buckets;
        for(uint32_t bucket=0;bucket<scenario.buckets;++bucket)
            if(oracle.query(hash_oracle(source,scenario,bucket)).rows)expected_buckets.insert(bucket);
        check(result.remote_files.size()==std::max(size_t(1),expected_buckets.size()),
            "Hash Window remote delivery lost a nonempty bucket or retained excess empty files");
        std::set<uint32_t> buckets;bool observed_multiple_groups=false;
        for(const auto &file:result.remote_files) {
            check(file.identity.stage_id==built.execution.query.result_stage && file.identity.task_id<scenario.buckets &&
                (expected_buckets.empty() || expected_buckets.count(file.identity.task_id)) && buckets.insert(file.identity.task_id).second,
                "Hash Window selected duplicate or foreign bucket output");
            const auto path=directory.path/("hash-result-"+std::to_string(run)+"-"+std::to_string(file.identity.task_id)+".parquet");
            NetworkClient(file.owner,30000).download(file.key,file.bytes,path);
            const auto downloaded=fingerprint_local_file(path);
            check(downloaded.bytes==file.bytes && downloaded.sha256==file.sha256,
                "Hash Window downloaded partition differs from the selected immutable result receipt");
            const auto actual="SELECT * FROM read_parquet("+sql_string(path.string())+")";
            const auto &final=*std::find_if(built.execution.query.stages.begin(),built.execution.query.stages.end(),
                [&](const auto &stage){return stage.id==built.execution.query.result_stage;});
            const auto &task=*std::find_if(final.tasks.begin(),final.tasks.end(),[&](const auto &part){return part.id==file.identity.task_id;});
            const auto frozen_schema=native_output_fragment(plan_native_fragment(final,task),built.execution.query.result_port).output_schema;
            const auto actual_schema=discover_parquet_table({path}).schema;
            check(actual_schema.size()==frozen_schema.size(),"Hash Window downloaded storage schema width differs from frozen artifact");
            for(size_t column=0;column<actual_schema.size();++column)
                check(actual_schema[column].name==frozen_schema[column].name &&
                    scalar_storage_type(actual_schema[column].type)==frozen_schema[column].type,
                    "Hash Window downloaded storage column/type differs from actual frozen schema");
            // Parquet reader nullability is not the native public non-NULL
            // proof. Public metadata was checked separately against root PP.
            if(scenario.upper==HashUpper::None)
                observed_multiple_groups|=oracle.query("SELECT DISTINCT "+sql_identifier(actual_schema[0].name)+" FROM read_parquet("+
                    sql_string(path.string())+")").rows>1;
            const auto expected=hash_oracle(source,scenario,file.identity.task_id);
            check(oracle.query("WITH e AS ("+expected+"),a AS ("+actual+") SELECT * FROM ((SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e))").rows==0,
                "Hash Window bucket changed NULL groups, cross-map peers, duplicate rows or independent ranking result bag");

            if(scenario.stronger && (scenario.upper==HashUpper::None || scenario.upper==HashUpper::Keep))
                check(rows(reference,actual)==rows(reference,hash_oracle(source,scenario,file.identity.task_id,true)),
                    "Hash Window did not restore complete stronger ordering within its actual bucket");
            NetworkClient(file.owner,30000).release_result(file.incarnation,file.key);
        }
        check(expected_buckets.empty()?buckets.size()==1:buckets==expected_buckets,
            "Hash Window remote result differs from the complete expected nonempty bucket domain");
        if(!scenario.tuple && scenario.buckets==8)
            check(expected_buckets.size()<scenario.buckets,"Hash Window fixture did not exercise an empty selected bucket");
        if(!scenario.tuple && scenario.buckets==2)
            check(observed_multiple_groups,"Hash Window fixture did not observe several actual groups in one downloaded bucket");
        if(scenario.upper==HashUpper::Empty)check(expected_buckets.empty(),"Hash Window empty upper predicate synthesized rows");
        std::map<uint32_t,std::set<uint32_t>> selected;size_t attempts=0;
        for(const auto &attempt:coordinator.attempts())if(attempt.state=="selected") {++attempts;selected[attempt.identity.stage_id].insert(attempt.identity.task_id);}
        size_t total=0;for(const auto &stage:built.execution.query.stages) {
            check(selected[stage.id].size()==stage.tasks.size(),"Hash Window selected Task domain differs from frozen artifact");
            for(const auto &task:stage.tasks)check(selected[stage.id].count(task.id)==1,"Hash Window actual selected Task identity changed");
            total+=stage.tasks.size();
        }
        check(attempts==total && total==3+scenario.buckets && selected.size()==2,"Hash Window acquired another Stage/Task or duplicate selected Attempt");
        hash_selected+=attempts;
        check(encode_plan(built.execution.query,"hash-window-replay")==artifacts[index],"Hash Window execution mutated its frozen replayable artifact");
    }
    check(plans.size()==10 && plans.size()+2==12 && hash_selected==86,
        "Hash Window independent 10 cases + 2 replays / 86 selected domain changed");
}
std::string local_result_relation(const DeliveredQueryResult &result, const std::string &expected) {
    if (result.sealed_empty) {
        check(result.artifact.empty() && result.remote_files.empty() && result.sha256.size() == 64,
            "empty result lacks its sealed receipt");
        // Borrow only the oracle's column types. The EXCEPT ALL comparison
        // still requires the independent oracle to return zero rows.
        return "SELECT * FROM (" + expected + ") WHERE FALSE";
    }
    check(!result.artifact.empty(), "non-sealed result lacks its file");
    return "SELECT * FROM read_parquet(" + sql_string(result.artifact.string()) + ")";
}
enum class AggregateWindowCases { Frames, OuterAggregate, Sets, UnionJoin, WindowJoin, Composition };

void prepare_window_inputs(DuckDBExecutor &oracle,const fs::path &root) {
    const auto first_file=root/"aggregate-a.parquet",second_file=root/"aggregate-b.parquet";
    oracle.query("COPY (SELECT * FROM (VALUES (1::BIGINT,1::BIGINT,10::BIGINT),(1,2,20),(1,2,NULL),(NULL,2,30),(2,NULL,5),(3,1,NULL)) t(grp,key,value)) TO "+sql_string(first_file.string())+" (FORMAT PARQUET)");
    oracle.query("COPY (SELECT * FROM (VALUES (1::BIGINT,2::BIGINT,40::BIGINT),(NULL,2,30),(2,NULL,NULL),(3,1,NULL),(1,1,10)) t(grp,key,value)) TO "+sql_string(second_file.string())+" (FORMAT PARQUET)");
}

void run_aggregate(const Directory &directory, AggregateWindowCases cases,test::SharedWorkerFixture *shared=nullptr) {
    std::unique_ptr<DuckDBExecutor> owned_oracle;
    if(!shared)owned_oracle=std::make_unique<DuckDBExecutor>((directory.path/"aggregate-oracle").string());
    auto &oracle=shared?shared->oracle():*owned_oracle;
    const auto data=shared?shared->inputs:directory.path;
    if(!shared)prepare_window_inputs(oracle,data);
    const auto first_file=data/"aggregate-a.parquet",second_file=data/"aggregate-b.parquet";
    const auto fixed=discover_parquet_table({first_file,second_file,first_file});
    const auto scan="read_parquet(["+sql_string(first_file.string())+","+sql_string(second_file.string())+","+sql_string(first_file.string())+"])";
    auto runtime=NativePlanningRuntime::create_native_safe();
    auto context=NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    NativeReadPlanningApplication application(runtime,context);
    std::unique_ptr<test::FixtureWorkers> owned_workers;
    if(!shared)owned_workers=std::make_unique<test::FixtureWorkers>(directory.path);
    const auto workers=shared?shared->endpoints():owned_workers->endpoints();
    unsigned serial=0;
    if (cases == AggregateWindowCases::Frames) {
        for(bool partitioned:{false,true})for(unsigned profile:{0u,1u,2u})for(bool empty:{false,true}) {
            auto query=test::basic_aggregate_window_query(fixed,partitioned,profile);
            if(empty)query.native_blocks[0].filter=comparison_expression("=",test::query_column(query,1,"key"),test::query_column(query,1,"value"));
            auto conf=sql::internal::SQLConf::create_native_safe();conf->set_conf_string("spark.sql.adaptive.enabled","false");
            conf->set_conf_string("spark.sql.shuffle.partitions","2");
            auto compiled=application.compile(query,{{"window_source",fixed}},conf,[](e::PlanningOwnerAccess &access) {
                NativeReadSessionOptions options;options.preparations.requirements.num_shuffle_partitions=2;
                options.preparations.requirements.default_num_shuffle_partitions=2;
                return NativeReadPlanningConfiguration{std::move(options),NativeFixedSplitProvider::make(access,std::tuple<>{},
                    [](e::PlanningOwnerAccess &,const std::tuple<> &,p::SourcePartitionDomain domain){return p::fixed_source_domain_partitions(domain);})};
            },{p::PlanId(600+serial),0},p::SessionId(700+serial),[]{},scalar_storage_schema(query.native_blocks[0].output_schema));
            check(compiled.query.validation && compiled.public_schema.fields.size()==9 &&
                !compiled.public_schema.fields[3].nullable && !compiled.public_schema.fields[4].nullable &&
                compiled.public_schema.fields[5].nullable,"aggregate Window lost formal artifact or actual output nullable facts");
            std::string spec=partitioned?"PARTITION BY grp ":"";
            if(profile)spec+=profile==1?"ORDER BY key NULLS FIRST,value NULLS FIRST ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW":
                "ORDER BY key NULLS FIRST RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW";
            else spec+="ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING";
            std::string expected="SELECT grp,key,value";
            const std::vector<std::string> calls{"count(*)","count(value)","sum(value)","avg(value)","min(value)","max(value)"};
            for(size_t i=0;i<calls.size();++i)expected+=","+calls[i]+" OVER ("+spec+") AS w"+std::to_string(i);
            expected+=" FROM "+scan;if(empty)expected+=" WHERE key=value";
            const auto artifact=encode_plan(compiled.query,"aggregate-window-replay");
            for(unsigned replay=0;replay<(serial==0?2u:1u);++replay) {
                test::RegisteredCoordinator coordinator(directory.path/("aggregate-run-"+std::to_string(serial)+"-"+std::to_string(replay)),
                    {workers[0],workers[1]});
                const auto result=coordinator.execute(compiled.query);
                const auto actual="SELECT * FROM read_parquet("+sql_string(result.string())+")";
                check(oracle.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+") "
                    "(SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
                    "aggregate Window differs from independent full-partition/frame/peer/NULL/duplicate bag");
                size_t selected=0,declared=0;for(const auto &attempt:coordinator.attempts())if(attempt.state=="selected")++selected;
                for(const auto &stage:compiled.query.stages)declared+=stage.tasks.size();
                check(selected==declared && encode_plan(compiled.query,"aggregate-window-replay")==artifact,
                    "aggregate Window lost a declared Task domain or mutated its replayable artifact");
            }
            ++serial;
        }
        // Independent bag oracle for stacked specification groups. The original
        // duplicate files and NULLs are retained; no compiler output defines expected.
        for (unsigned scenario = 0; scenario < 11; ++scenario) {
            const bool single_bucket = scenario == 10;
            const unsigned profile = single_bucket ? 0 : scenario / 2;
            const bool require_all = scenario % 2 != 0;
            const int shuffle_partitions = single_bucket ? 1 : 2;
            auto query=test::grouped_window_query(fixed,profile);
            auto conf=sql::internal::SQLConf::create_native_safe();
            conf->set_conf_string("spark.sql.adaptive.enabled","false");
            conf->set_conf_string("spark.sql.requireAllClusterKeysForDistribution",require_all?"true":"false");
            conf->set_conf_string("spark.sql.optimizer.excludedRules",
                "org.apache.spark.sql.catalyst.optimizer.CollapseWindow,org.apache.spark.sql.catalyst.optimizer.TransposeWindow");
            auto compiled=application.compile(query,{{"window_source",fixed}},conf,[shuffle_partitions](e::PlanningOwnerAccess &access) {
                NativeReadSessionOptions options;
                options.preparations.requirements.num_shuffle_partitions = shuffle_partitions;
                options.preparations.requirements.default_num_shuffle_partitions = shuffle_partitions;
                return NativeReadPlanningConfiguration{std::move(options),NativeFixedSplitProvider::make(access,std::tuple<>{},
                    [](e::PlanningOwnerAccess &,const std::tuple<> &,p::SourcePartitionDomain domain){return p::fixed_source_domain_partitions(domain);})};
            },{p::PlanId(1300+scenario),0},p::SessionId(1400+scenario),[]{},scalar_storage_schema(query.native_blocks[0].output_schema));
            if (single_bucket) {
                const auto has_hash_exchange = std::any_of(compiled.query.stages.begin(), compiled.query.stages.end(),
                    [](const auto &stage) {
                        return std::any_of(stage.exchanges.begin(), stage.exchanges.end(), [](const auto &exchange) {
                            return exchange.kind == ExchangeKind::Hash && exchange.buckets == 1;
                        });
                    });
                check(has_hash_exchange, "partitioned Window must exercise a real single-bucket Hash Exchange");
            }
            const std::vector<std::string> calls{"count(*)",profile==4?"count(value+1)":"count(value)",
                profile==4?"sum(value+1)":"sum(value)","avg(value)","min(value)","max(value)"};
            std::string expected="SELECT grp,key,value";
            for(size_t i=0;i<calls.size();++i) {
                std::string spec=(i==1?"PARTITION BY key,grp ":"PARTITION BY grp ");
                if(profile==2 && (i==1 || i==3))spec="";
                if(profile==2 && i==4)spec="PARTITION BY key,grp ";
                if(profile==1)spec+="ORDER BY key NULLS FIRST,value NULLS FIRST ";
                if(profile==3 && (i==1 || i==3))spec+=i==1?"ORDER BY key DESC NULLS LAST ":"ORDER BY key ASC NULLS FIRST ";
                spec+=profile==1 && i==2?"RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW":
                    "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING";
                expected+=","+calls[i]+" OVER ("+spec+") AS w"+std::to_string(i);
            }
            expected+=" FROM "+scan;
            const auto artifact=encode_plan(compiled.query,"window-groups-replay");
            test::RegisteredCoordinator coordinator(directory.path/("window-groups-"+std::to_string(scenario)),
                {workers[0],workers[1]});
            const auto result=coordinator.execute_result(compiled.query, QueryResultDelivery::LocalFile);
            const auto actual=local_result_relation(result, expected);
            check(oracle.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+") "
                "(SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
                "grouped Window changed original descriptor order, frames, NULLs or duplicate bags");
            check(encode_plan(compiled.query,"window-groups-replay")==artifact,"grouped Window mutated its frozen artifact");
        }
    }
    if (cases == AggregateWindowCases::OuterAggregate) {
        // Opposite composition direction: derived Window -> Aggregate -> HAVING.
        // Raw source SQL defines expected; typed compilation is never the oracle.
        for(unsigned profile=0;profile<9;++profile)for(bool replace:{false,true})for(bool require_all:{false,true}) {
            auto query=test::window_aggregate_consumer_query(fixed,profile);
            auto conf=sql::internal::SQLConf::create_native_safe();conf->set_conf_string("spark.sql.adaptive.enabled","false");
            conf->set_conf_string("spark.sql.execution.replaceHashWithSortAgg",replace?"true":"false");
            conf->set_conf_string("spark.sql.requireAllClusterKeysForDistribution",require_all?"true":"false");
            auto compiled=application.compile(query,{{"window_aggregate",fixed}},conf,[replace](e::PlanningOwnerAccess &access) {
                NativeReadSessionOptions options;options.preparations.replace_hash_with_sort_aggregate=replace;options.preparations.requirements.num_shuffle_partitions=2;
                options.preparations.requirements.default_num_shuffle_partitions=2;
                return NativeReadPlanningConfiguration{std::move(options),NativeFixedSplitProvider::make(access,std::tuple<>{},
                    [](e::PlanningOwnerAccess &,const std::tuple<> &,p::SourcePartitionDomain domain){return p::fixed_source_domain_partitions(domain);})};
            },{p::PlanId(1500+profile*4+replace*2+require_all),0},p::SessionId(1600+profile*4+replace*2+require_all),[]{},scalar_storage_schema(query.native_blocks.back().output_schema));
            const auto window=profile==5?"sum(value) OVER (PARTITION BY grp ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)":
                std::string("row_number() OVER (")+(profile==2?"":"PARTITION BY grp ")+"ORDER BY grp NULLS FIRST,key NULLS FIRST,value NULLS FIRST)";
            const auto group=profile==4 || profile==8?"":profile==3?"key":profile==1?"key,grp":"grp,key";
            const auto expected=std::string("SELECT ")+(profile==4 || profile==7 || profile==8?"":std::string(group)+",")+
                (profile==5?"CAST(max(w) AS DECIMAL(38,0))":"max(w)")+",count(*) FROM (SELECT grp,key,value,"+window+
                " w FROM "+scan+(profile==8?" WHERE FALSE":"")+") ranked"+(profile==4 || profile==8?"":" GROUP BY "+std::string(group))+
                (profile==8?" HAVING count(*)=0":std::string(" HAVING max(w)>")+(profile==6?"100000":"1"));
            const auto artifact=encode_plan(compiled.query,"window-aggregate-replay");
            test::RegisteredCoordinator coordinator(directory.path/("window-aggregate-"+std::to_string(profile)+"-"+std::to_string(replace)+"-"+std::to_string(require_all)),
                {workers[0],workers[1]});
            const auto result=coordinator.execute_result(compiled.query, QueryResultDelivery::LocalFile);
            const auto actual = local_result_relation(result, expected);
            check(oracle.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+") "
                "(SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
                "Window to Aggregate/HAVING changed the independent NULL/duplicate/empty/type-bridge bag");
            check(encode_plan(compiled.query,"window-aggregate-replay")==artifact,"outer aggregate mutated its frozen Window artifact");
        }
    }
    const auto set_conf=[](bool replace,bool require_all) {
        auto conf=sql::internal::SQLConf::create_native_safe();conf->set_conf_string("spark.sql.adaptive.enabled","false");
        conf->set_conf_string("spark.sql.autoBroadcastJoinThreshold","-1");
        conf->set_conf_string("spark.sql.execution.replaceHashWithSortAgg",replace?"true":"false");
        conf->set_conf_string("spark.sql.requireAllClusterKeysForDistribution",require_all?"true":"false");return conf;
    };
    if (cases == AggregateWindowCases::Sets) {
        // DISTINCT / set operations over evaluated Window bags. COUNT/MAX stay
        // BIGINT here; SUM's public/native set-type bridge is a separate scope.
        const auto window_bag=[&](unsigned profile,const std::string &filter) {
            const auto function=profile==4?"max(value)":"count(*)";
            const auto partition=profile==2?"":"PARTITION BY grp ";
            const auto call=std::string(function)+" OVER ("+partition+"ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)";
            const auto group=profile==3?"key":"grp";
            const auto columns=profile==1?call+" AS w,"+group+" AS g":std::string(group)+" AS g,"+call+" AS w";
            return "SELECT "+columns+" FROM "+scan+(filter.empty()?"":" WHERE "+filter);
        };
        const auto set_configuration=[](bool replace) {
            return [replace](e::PlanningOwnerAccess &access) {
                NativeReadSessionOptions options;options.preparations.replace_hash_with_sort_aggregate=replace;
                options.planner.join_selection.join_selection.auto_broadcast_join_threshold=-1;
                options.preparations.requirements.num_shuffle_partitions=2;
                options.preparations.requirements.default_num_shuffle_partitions=2;
                return NativeReadPlanningConfiguration{std::move(options),NativeFixedSplitProvider::make(access,std::tuple<>{},
                    [](e::PlanningOwnerAccess &,const std::tuple<> &,p::SourcePartitionDomain domain){return p::fixed_source_domain_partitions(domain);})};
            };
        };
        const auto check_window_bag=[&](const NativeReadCompilationResult &compiled,const std::string &expected) {
            const auto artifact=encode_plan(compiled.query,"window-set-replay");
            test::RegisteredCoordinator coordinator(directory.path/("window-set-"+std::to_string(serial++)),{workers[0],workers[1]});
            const auto result=coordinator.execute_result(compiled.query, QueryResultDelivery::LocalFile);
            const auto actual=local_result_relation(result, expected);
            check(oracle.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+") "
                "(SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
                "Window DISTINCT/set operation changed independent NULL/duplicate/empty-side or ALL multiplicity semantics");
            check(encode_plan(compiled.query,"window-set-replay")==artifact,"set consumer mutated its frozen Window artifact");
        };
        for(bool replace:{false,true})for(bool require_all:{false,true})for(unsigned profile=0;profile<6;++profile) {
            auto query=test::window_distinct_consumer_query(fixed,profile);
            const auto plan_id=serial+4100;
            auto compiled=application.compile(query,{{"window_set",fixed}},set_conf(replace,require_all),set_configuration(replace),
                {p::PlanId(plan_id),0},p::SessionId(plan_id+1000),[]{},scalar_storage_schema(query.native_blocks[0].output_schema));
            check_window_bag(compiled,"SELECT DISTINCT * FROM ("+window_bag(profile,profile==5?"value>100000":"")+") ranked");
        }
        for(auto kind:{NativeQueryKind::UnionAll,NativeQueryKind::UnionDistinct,NativeQueryKind::IntersectDistinct,
                NativeQueryKind::ExceptDistinct,NativeQueryKind::IntersectAll,NativeQueryKind::ExceptAll})
        for(unsigned profile=0;profile<6;++profile) {
            auto query=test::window_set_consumer_query(fixed,kind,profile);
            const auto plan_id=serial+4100;const bool replace=profile>=3,require_all=profile%2!=0;
            auto compiled=application.compile(query,{{"window_set",fixed}},set_conf(replace,require_all),set_configuration(replace),
                {p::PlanId(plan_id),0},p::SessionId(plan_id+1000),[]{},scalar_storage_schema(query.native_blocks[2].output_schema));
            const unsigned window_profile=profile==1?2:profile==2?4:profile==5?1:0;
            const auto left=window_bag(window_profile,profile==4?"value>100000":"");
            const auto right=window_bag(window_profile,profile==3?"value>100000":profile==2?"key=1":"value>15");
            const auto operation=kind==NativeQueryKind::UnionAll?" UNION ALL ":kind==NativeQueryKind::UnionDistinct?" UNION ":
                kind==NativeQueryKind::IntersectDistinct?" INTERSECT ":kind==NativeQueryKind::ExceptDistinct?" EXCEPT ":
                kind==NativeQueryKind::IntersectAll?" INTERSECT ALL ":" EXCEPT ALL ";
            check_window_bag(compiled,"("+left+")"+operation+"("+right+")");
        }

        // Native return types stay inside UNION ALL; the independent SQL oracle
        // applies the public DECIMAL bridge only after the complete native bag.
        for(unsigned profile=0;profile<10;++profile) {
            auto query=test::union_native_bridge_query(fixed,profile);
            const auto plan_id=serial+6100;
            auto compiled=application.compile(query,{{"union_bridge",fixed}},set_conf(false,false),set_configuration(false),
                {p::PlanId(plan_id),0},p::SessionId(plan_id+1000),[]{},scalar_storage_schema(query.native_blocks[query.native_root-1].output_schema));
            const auto branch=[&](bool raw,bool missing,bool decimal,bool filtered) {
                const auto group=profile==7?"CAST(grp AS DOUBLE)":"grp";
                const auto window=std::string("sum(value) OVER (")+(profile==9?"":"PARTITION BY grp ")+
                    "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)";
                const auto value=!raw?window:missing?std::string("CAST(NULL AS BIGINT)"):
                    decimal?std::string("CAST(value AS DECIMAL(38,0))"):std::string("value");
                return std::string("SELECT ")+group+" AS g,"+value+" AS w FROM "+scan+
                    (filtered?(profile==8?" WHERE value>100000":" WHERE value>15"):"");
            };
            auto native="("+branch(profile==2,false,false,false)+") UNION ALL ("+
                branch(profile==1 || profile==3 || profile==6,profile==3,profile==6,true)+")";
            if(profile==4)native="("+native+") UNION ALL ("+branch(false,false,false,false)+")";
            const auto expected=profile==5?
                "SELECT CAST(w AS DECIMAL(38,0)),g,CAST(w AS DECIMAL(38,0)) FROM ("+native+") united WHERE w>10":
                "SELECT g,CAST(w AS DECIMAL(38,0)) FROM ("+native+") united";
            check_window_bag(compiled,expected);
        }

        // UNION ALL payloads remain native through a second aggregation and
        // HAVING. The oracle uses the original duplicate file bag, never typed LP.
        for(unsigned profile=0;profile<11;++profile)for(bool disable_cleanup:{false,true}) {
            const auto query=test::union_aggregate_consumer_query(fixed,profile);
            auto conf=set_conf(false,false);
            if(disable_cleanup)conf->set_conf_string("spark.sql.optimizer.excludedRules",
                "org.apache.spark.sql.catalyst.optimizer.ConstantFolding,org.apache.spark.sql.catalyst.optimizer.CollapseProject,"
                "org.apache.spark.sql.catalyst.optimizer.NullPropagation,org.apache.spark.sql.catalyst.optimizer.PushFoldableIntoBranches,"
                "org.apache.spark.sql.catalyst.optimizer.RewritePredicateSubquery");
            const auto configured=[disable_cleanup](e::PlanningOwnerAccess &access) {
                NativeReadSessionOptions options;options.preparations.exchange_reuse=false;
                options.preparations.replace_hash_with_sort_aggregate=false;
                options.preparations.requirements.num_shuffle_partitions=2;
                options.preparations.requirements.default_num_shuffle_partitions=2;
                if(disable_cleanup) {
                    options.preparations.remove_redundant_projects=false;
                    options.preparations.ordering_aware_limit_offset=false;
                    options.preparations.remove_redundant_sorts=false;
                    options.preparations.remove_redundant_window_group_limits=false;
                    options.preparations.optimize_out_repartition=false;
                }
                return NativeReadPlanningConfiguration{std::move(options),NativeFixedSplitProvider::make(access,std::tuple<>{},
                    [](e::PlanningOwnerAccess &,const std::tuple<> &,p::SourcePartitionDomain domain){return p::fixed_source_domain_partitions(domain);})};
            };
            const auto plan_id=serial+8100;
            auto compiled=application.compile(query,{{"union_bridge",fixed}},conf,configured,
                {p::PlanId(plan_id),0},p::SessionId(plan_id+1000),[]{},scalar_storage_schema(query.native_blocks.back().output_schema));
            const auto branch=[&](bool right) {
                const auto window=std::string("sum(")+(profile==7?"CAST(NULL AS BIGINT)":"value")+
                    ") OVER ("+(profile==9?"":"PARTITION BY grp ")+"ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)";
                const auto value=right && profile==2?std::string("value"):
                    right && profile==4?std::string("CAST(NULL AS BIGINT)"):window;
                const auto filter=profile==6 || profile==10?" WHERE FALSE":
                    right?(profile==5?" WHERE value>100000":" WHERE value>15"):"";
                return "SELECT grp AS g,"+value+" AS w FROM "+scan+filter;
            };
            auto native="("+branch(false)+") UNION ALL ("+branch(true)+")";
            if(profile==3)native="("+native+") UNION ALL ("+branch(false)+")";
            const bool global=profile==1 || profile==6;
            const auto having=profile==6?"count(*)=0":profile==7 || profile==10?"count(*)>0":
                profile==8?"count(*)>100000":"max(w)>1";
            const auto expected=std::string("SELECT ")+(global?"":"g,")+
                "CAST(sum(w) AS DECIMAL(38,0)),CAST(max(w) AS DECIMAL(38,0)),count(w),count(*) FROM ("+
                native+") united"+(global?"":" GROUP BY g")+" HAVING "+having;
            const auto artifact=encode_plan(compiled.query,"union-aggregate-replay");
            test::RegisteredCoordinator coordinator(directory.path/("union-aggregate-"+std::to_string(serial++)),
                {workers[0],workers[1]});
            const auto result=coordinator.execute_result(compiled.query, QueryResultDelivery::LocalFile);
            const auto actual = local_result_relation(result, expected);
            check(oracle.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+") "
                "(SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
                "UNION ALL to Aggregate/HAVING changed the independent NULL/empty/duplicate/native-payload bag");
            check(encode_plan(compiled.query,"union-aggregate-replay")==artifact,
                "UNION aggregate mutated its frozen artifact or native aggregate state bindings");
        }

        // UNION ALL -> upper Window. Reference SQL starts from the original
        // duplicate file bag. ROW_NUMBER peers expose only peer-invariant values.
        for(unsigned profile=0;profile<12;++profile)for(bool disable_cleanup:{false,true}) {
            const auto query=test::union_window_consumer_query(fixed,profile);
            auto conf=set_conf(false,false);
            if(disable_cleanup)conf->set_conf_string("spark.sql.optimizer.excludedRules",
                "org.apache.spark.sql.catalyst.optimizer.ConstantFolding,org.apache.spark.sql.catalyst.optimizer.CollapseProject,"
                "org.apache.spark.sql.catalyst.optimizer.NullPropagation,org.apache.spark.sql.catalyst.optimizer.PushFoldableIntoBranches,"
                "org.apache.spark.sql.catalyst.optimizer.RewritePredicateSubquery");
            const auto configured=[disable_cleanup](e::PlanningOwnerAccess &access) {
                NativeReadSessionOptions options;options.preparations.exchange_reuse=false;
                options.preparations.replace_hash_with_sort_aggregate=false;
                options.preparations.requirements.num_shuffle_partitions=2;
                options.preparations.requirements.default_num_shuffle_partitions=2;
                if(disable_cleanup) {
                    options.preparations.remove_redundant_projects=false;
                    options.preparations.ordering_aware_limit_offset=false;
                    options.preparations.remove_redundant_sorts=false;
                    options.preparations.remove_redundant_window_group_limits=false;
                    options.preparations.optimize_out_repartition=false;
                }
                return NativeReadPlanningConfiguration{std::move(options),NativeFixedSplitProvider::make(access,std::tuple<>{},
                    [](e::PlanningOwnerAccess &,const std::tuple<> &,p::SourcePartitionDomain domain){return p::fixed_source_domain_partitions(domain);})};
            };
            const auto plan_id=serial+10100;
            auto compiled=application.compile(query,{{"union_bridge",fixed}},conf,configured,
                {p::PlanId(plan_id),0},p::SessionId(plan_id+1000),[]{},scalar_storage_schema(query.native_blocks.back().output_schema));
            const auto branch=[&](bool right) {
                const auto window=std::string("sum(")+(profile==7?"CAST(NULL AS BIGINT)":"value")+
                    ") OVER ("+(profile==9?"":"PARTITION BY grp ")+"ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)";
                const auto value=right && profile==2?std::string("value"):
                    right && profile==4?std::string("CAST(NULL AS BIGINT)"):window;
                return "SELECT grp AS g,"+value+" AS w FROM "+scan+(profile==6?" WHERE FALSE":
                    right?(profile==5?" WHERE value>100000":" WHERE value>15"):"");
            };
            auto native="("+branch(false)+") UNION ALL ("+branch(true)+")";
            if(profile==3)native="("+native+") UNION ALL ("+branch(false)+")";
            const auto spec=profile==8?std::string("ORDER BY g NULLS FIRST RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW"):
                std::string((profile!=1 && profile<8) || profile==9?"PARTITION BY g ":"")+
                    "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING";
            const auto prefix=std::string("ORDER BY g NULLS FIRST ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW");
            const auto expected=std::string("SELECT g,")+(profile==11?
                "CAST(max(w) OVER () AS DECIMAL(38,0)),row_number() OVER ("+prefix+"),count(*) OVER ("+prefix+")":
                std::string("CAST(w AS DECIMAL(38,0)),")+(profile==10?
                    "rank() OVER ("+prefix+"),dense_rank() OVER ("+prefix+")":
                    "CAST(sum(w) OVER ("+spec+") AS DECIMAL(38,0)),CAST(max(w) OVER ("+spec+") AS DECIMAL(38,0)),"
                    "count(w) OVER ("+spec+"),count(*) OVER ("+spec+")"))+" FROM ("+native+") united";
            const auto artifact=encode_plan(compiled.query,"union-window-replay");
            test::RegisteredCoordinator coordinator(directory.path/("union-window-"+std::to_string(serial++)),
                {workers[0],workers[1]});
            const auto result=coordinator.execute_result(compiled.query, QueryResultDelivery::LocalFile);
            const auto actual=local_result_relation(result, expected);
            check(oracle.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+") "
                "(SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
                "UNION ALL upper Window changed independent native payload, NULL/empty/duplicate or peer semantics");
            check(encode_plan(compiled.query,"union-window-replay")==artifact,
                "upper Window mutated its frozen UNION artifact");
        }
    }
    if (cases == AggregateWindowCases::UnionJoin) {
        // UNION ALL -> ordinary Join over real Hash readers. Independent SQL
        // keeps each Union occurrence and applies public casts only after Join.
        for(bool hash:{false,true})for(unsigned profile=0;profile<12;++profile)
        for(auto kind:{NativeJoinKind::Inner,NativeJoinKind::Left,NativeJoinKind::Right,NativeJoinKind::Full})
        for(bool disable_cleanup:{false,true}) {
            if(profile!=0 && profile!=6 && profile!=7 && profile!=11 && kind!=NativeJoinKind::Inner)continue;
            if(disable_cleanup && profile!=0)continue;
            const auto query=test::union_join_consumer_query(fixed,profile,kind);
            auto conf=set_conf(false,false);
            if(disable_cleanup)conf->set_conf_string("spark.sql.optimizer.excludedRules",
                "org.apache.spark.sql.catalyst.optimizer.ConstantFolding,org.apache.spark.sql.catalyst.optimizer.CollapseProject,"
                "org.apache.spark.sql.catalyst.optimizer.NullPropagation,org.apache.spark.sql.catalyst.optimizer.PushFoldableIntoBranches");
            auto compiled=application.compile(query,{{"union_bridge",fixed}},conf,[hash,disable_cleanup](e::PlanningOwnerAccess &access) {
                NativeReadSessionOptions options;auto &join=options.planner.join_selection.join_selection;
                join.auto_broadcast_join_threshold=-1;join.num_shuffle_partitions=2;
                join.testing=hash;join.force_apply_shuffled_hash_join=hash?"true":"false";
                options.preparations.exchange_reuse=false;
                options.preparations.requirements.num_shuffle_partitions=2;
                options.preparations.requirements.default_num_shuffle_partitions=2;
                if(disable_cleanup) {
                    options.preparations.remove_redundant_projects=false;
                    options.preparations.ordering_aware_limit_offset=false;
                    options.preparations.remove_redundant_sorts=false;
                    options.preparations.remove_redundant_window_group_limits=false;
                    options.preparations.optimize_out_repartition=false;
                }
                return NativeReadPlanningConfiguration{std::move(options),NativeFixedSplitProvider::make(access,std::tuple<>{},
                    [](e::PlanningOwnerAccess &,const std::tuple<> &,p::SourcePartitionDomain domain){return p::fixed_source_domain_partitions(domain);})};
            },{p::PlanId(serial+12100),0},p::SessionId(serial+13100),[]{},scalar_storage_schema(query.native_blocks.back().output_schema));
            const auto side=[&](bool right) {
                if((profile==1 && right) || (profile==2 && !right))return "SELECT grp AS g,value AS w,key AS k FROM "+scan;
                const bool empty=(profile==6 && !right) || (profile==7 && right);
                const auto branch=[&](bool filtered) {
                    const auto window=std::string("sum(value) OVER (")+(profile==8?"":"PARTITION BY grp ")+
                        "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)";
                    const auto value=filtered && profile==3 && !right?std::string("value"):
                        filtered && profile==5 && right?std::string("CAST(NULL AS BIGINT)"):window;
                    return "SELECT grp AS g,"+value+" AS w,key AS k FROM "+scan+
                        (empty?" WHERE value>100000":filtered?" WHERE value>15":"");
                };
                auto result="("+branch(false)+") UNION ALL ("+branch(true)+")";
                if(profile==4 && !right)result="("+result+") UNION ALL ("+branch(false)+")";
                if(profile==10 && !right)result="SELECT w,k,g AS route FROM ("+result+") reordered";
                return result;
            };
            auto condition=std::string("l.")+(profile==10?"route":"g")+"=r.g";
            if(profile==9 || profile==10)condition+=" AND l.k=r.k";
            if(profile==11)condition+=" AND l.w<r.w";
            std::string columns;
            for(bool right:{false,true})for(const auto *name:profile==10 && !right?
                    std::initializer_list<const char *>{"w","k","route"}:std::initializer_list<const char *>{"g","w","k"}) {
                if(!columns.empty())columns+=",";
                const auto value=std::string(right?"r.":"l.")+name;
                const bool wide=std::string(name)=="w" && !((profile==1 && right) || (profile==2 && !right));
                columns+=wide?"CAST("+value+" AS DECIMAL(38,0))":value;
            }
            const auto join=kind==NativeJoinKind::Full?" FULL OUTER JOIN ":kind==NativeJoinKind::Right?" RIGHT OUTER JOIN ":
                kind==NativeJoinKind::Left?" LEFT OUTER JOIN ":" INNER JOIN ";
            const auto expected="SELECT "+columns+" FROM ("+side(false)+") l"+join+"("+side(true)+") r ON "+condition;
            const auto artifact=encode_plan(compiled.query,"union-join-replay");
            test::RegisteredCoordinator coordinator(directory.path/("union-join-"+std::to_string(serial++)),
                {workers[0],workers[1]});
            const auto result=coordinator.execute_result(compiled.query, QueryResultDelivery::LocalFile);
            const auto actual=local_result_relation(result, expected);
            check(oracle.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+") "
                "(SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
                "UNION Join changed independent duplicate/NULL/empty/outer/residual-ON semantics");
            check(encode_plan(compiled.query,"union-join-replay")==artifact,"Join mutated its frozen UNION artifact");
        }
    }
    if (cases == AggregateWindowCases::WindowJoin) {
        // Derived Window -> SHJ/SMJ. The oracle evaluates the original source
        // bags independently; it never consumes the compiler's chosen Join plan.
        for(bool hash:{false,true})for(unsigned profile=0;profile<11;++profile)
        for(auto kind:{NativeJoinKind::Inner,NativeJoinKind::Left,NativeJoinKind::Right,NativeJoinKind::Full}) {
            if(profile>3 && kind!=NativeJoinKind::Inner)continue;
            auto query=test::window_join_consumer_query(fixed,profile,kind);
            auto conf=sql::internal::SQLConf::create_native_safe();conf->set_conf_string("spark.sql.adaptive.enabled","false");
            conf->set_conf_string("spark.sql.autoBroadcastJoinThreshold","-1");conf->set_conf_string("spark.sql.shuffle.partitions","2");
            conf->set_conf_string("spark.sql.optimizer.excludedRules","org.apache.spark.sql.catalyst.optimizer.InferWindowGroupLimit");
            std::cerr << "NATIVE_WINDOW_JOIN hash=" << hash << " profile=" << profile << " kind=" << unsigned(kind) << '\n';
            auto compiled=application.compile(query,{{"window_join",fixed}},conf,[hash](e::PlanningOwnerAccess &access) {
                NativeReadSessionOptions options;auto &join=options.planner.join_selection.join_selection;
                join.auto_broadcast_join_threshold=-1;join.num_shuffle_partitions=2;
                join.testing=hash;join.force_apply_shuffled_hash_join=hash?"true":"false";
                options.preparations.requirements.num_shuffle_partitions=2;options.preparations.requirements.default_num_shuffle_partitions=2;
                return NativeReadPlanningConfiguration{std::move(options),NativeFixedSplitProvider::make(access,std::tuple<>{},
                    [](e::PlanningOwnerAccess &,const std::tuple<> &,p::SourcePartitionDomain domain){return p::fixed_source_domain_partitions(domain);})};
            },{p::PlanId(2100+serial),0},p::SessionId(3100+serial),[]{},scalar_storage_schema(query.native_blocks.back().output_schema));
            const auto partition=profile==2?"":profile==3?"PARTITION BY grp,key ":"PARTITION BY grp ";
            const auto window=profile==7?std::string("sum(value) OVER (PARTITION BY grp ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)"):
                std::string("row_number() OVER (")+partition+"ORDER BY grp NULLS FIRST,key NULLS FIRST,value NULLS FIRST)";
            const auto inner=std::string("SELECT ")+(profile==6?"value,key,grp AS route":"grp,key,value")+","+window+" AS w FROM "+scan;
            const auto raw="SELECT grp,key,value,value AS w FROM "+scan;
            auto left=profile==8?raw:inner,right=profile==1?raw:inner;
            if(profile==5)left="SELECT * FROM ("+left+") ranked WHERE w>100000";
            if(profile==10)right="SELECT * FROM ("+right+") ranked WHERE w>100000";
            const auto key=profile==4?"key":profile==6?"route":"grp";
            auto condition=std::string("l.")+key+"=r."+key;
            if(profile==3)condition+=" AND l.key=r.key";
            if(profile==9)condition+=" AND l.w<r.w";
            std::string columns;
            for(const auto *side:{"l","r"})for(const auto *column:profile==6?std::initializer_list<const char *>{"value","key","route","w"}:
                std::initializer_list<const char *>{"grp","key","value","w"}) {
                if(!columns.empty())columns+=",";
                const auto value=std::string(side)+"."+column;
                columns+=profile==7 && std::string(column)=="w"?"CAST("+value+" AS DECIMAL(38,0))":value;
            }
            const auto join=kind==NativeJoinKind::Full?" FULL OUTER JOIN ":kind==NativeJoinKind::Right?" RIGHT OUTER JOIN ":
                kind==NativeJoinKind::Left?" LEFT OUTER JOIN ":" INNER JOIN ";
            const auto expected="SELECT "+columns+" FROM ("+left+") l"+join+"("+right+") r ON "+condition;
            const auto artifact=encode_plan(compiled.query,"window-join-replay");
            test::RegisteredCoordinator coordinator(directory.path/("window-join-"+std::to_string(serial++)),{workers[0],workers[1]});
            const auto result=coordinator.execute_result(compiled.query, QueryResultDelivery::LocalFile);
            const auto actual=local_result_relation(result, expected);
            check(oracle.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+") "
                "(SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
                "Window Join changed its independent NULL/duplicate/empty/residual-ON or outer-unmatched bag");
            check(encode_plan(compiled.query,"window-join-replay")==artifact,"Join mutated its frozen Window artifact");
        }
    }
    if (cases == AggregateWindowCases::Composition) {
        // Same-block input composition, using the full native read application.
        // Expected bags are independent SQL over the original duplicate files.
        for(unsigned shape=0;shape<6;++shape) {
            auto query=test::window_child_query(fixed,shape);
            auto conf=sql::internal::SQLConf::create_native_safe();
            conf->set_conf_string("spark.sql.adaptive.enabled","false");
            conf->set_conf_string("spark.sql.autoBroadcastJoinThreshold","-1");
            conf->set_conf_string("spark.sql.optimizer.excludedRules","org.apache.spark.sql.catalyst.optimizer.InferWindowGroupLimit");
            auto compiled=application.compile(query,{{"window_child",fixed}},conf,[](e::PlanningOwnerAccess &access) {
                NativeReadSessionOptions options;
                options.planner.leaf_node_default_parallelism = 2;
                options.preparations.requirements.num_shuffle_partitions=2;
                options.preparations.requirements.default_num_shuffle_partitions=2;
                return NativeReadPlanningConfiguration{std::move(options),NativeFixedSplitProvider::make(access,std::tuple<>{},
                    [](e::PlanningOwnerAccess &,const std::tuple<> &,p::SourcePartitionDomain domain){return p::fixed_source_domain_partitions(domain);})};
            },{p::PlanId(800+shape),0},p::SessionId(900+shape),[]{},scalar_storage_schema(query.native_blocks[0].output_schema));
            std::string expected;
            if(shape==0)expected="SELECT l.grp k,l.key v,r.key r,row_number() OVER (PARTITION BY l.grp ORDER BY l.key NULLS FIRST,r.key NULLS FIRST) rn FROM "+scan+" l LEFT JOIN "+scan+" r ON l.grp=r.grp";
            else if(shape==5)expected="SELECT k,v,row_number() OVER (PARTITION BY k ORDER BY v NULLS FIRST) rn FROM (VALUES (1::BIGINT,2::BIGINT),(1,2),(2,1)) t(k,v)";
            else {
                const auto group=shape==3?"grp+1":"grp";
                const auto grouped=shape==4?"SELECT count(*) n FROM "+scan+" HAVING count(*)>3":
                    "SELECT "+std::string(group)+" k,count(*) n FROM "+scan+" GROUP BY "+group+" HAVING count(*)>3";
                expected=shape==4?"SELECT n,row_number() OVER (ORDER BY n NULLS FIRST) rn FROM ("+grouped+") g":
                    "SELECT k,n,row_number() OVER (PARTITION BY "+std::string(shape==2?"n":"k")+" ORDER BY "+
                        (shape==2?"k":"n")+" NULLS FIRST) rn FROM ("+grouped+") g";
            }
            const auto artifact=encode_plan(compiled.query,"window-child-replay");
            test::RegisteredCoordinator coordinator(directory.path/("window-child-"+std::to_string(shape)),{workers[0],workers[1]});
            const auto result=coordinator.execute_result(compiled.query, QueryResultDelivery::LocalFile);
            const auto actual=local_result_relation(result, expected);
            check(oracle.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+") "
                "(SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
                "same-block Window changed Join NULL/bag or Aggregate/HAVING/VALUES scope semantics");
            check(encode_plan(compiled.query,"window-child-replay")==artifact,"same-block Window mutated its frozen artifact");
        }

        for(unsigned profile=0;profile<8;++profile) {
            auto query=test::window_terminal_query(fixed,profile);
            auto conf=sql::internal::SQLConf::create_native_safe();conf->set_conf_string("spark.sql.adaptive.enabled","false");
            auto compiled=application.compile(query,{{"window_terminal",fixed}},conf,[profile](e::PlanningOwnerAccess &access) {
                NativeReadSessionOptions options;options.preparations.requirements.num_shuffle_partitions=2;
                options.preparations.requirements.default_num_shuffle_partitions=2;
                if(profile==7)options.planner.top_k_sort_fallback_threshold=1;
                return NativeReadPlanningConfiguration{std::move(options),NativeFixedSplitProvider::make(access,std::tuple<>{},
                    [](e::PlanningOwnerAccess &,const std::tuple<> &,p::SourcePartitionDomain domain){return p::fixed_source_domain_partitions(domain);})};
            },{p::PlanId(1000+profile),0},p::SessionId(1100+profile),[]{},scalar_storage_schema(query.native_blocks[0].output_schema));
            const auto spec=std::string(profile==1?"PARTITION BY grp ":"")+"ORDER BY grp NULLS FIRST,key NULLS LAST";
            const auto complete="SELECT grp k,key v,row_number() OVER ("+spec+") renamed_rank FROM "+scan;
            std::string expected="SELECT "+std::string(profile==2?"k,v":"*")+" FROM ("+complete+") ranked";
            if(!query.native_blocks[0].order.empty()) {
                expected+=" ORDER BY renamed_rank "+std::string(profile==1 || profile==2?"DESC":"ASC")+" NULLS LAST";
                if(profile==1)expected+=",k ASC NULLS FIRST,v ASC NULLS LAST";
            }
            const auto &block=query.native_blocks[0];
            if(block.limit)expected+=" LIMIT "+std::to_string(*block.limit);
            if(block.offset)expected+=" OFFSET "+std::to_string(block.offset);
            const auto artifact=encode_plan(compiled.query,"window-terminal-replay");
            test::RegisteredCoordinator coordinator(directory.path/("window-terminal-"+std::to_string(profile)),{workers[0],workers[1]});
            const auto result = coordinator.execute_result(compiled.query, QueryResultDelivery::LocalFile);
            const auto actual = local_result_relation(result, expected);
            if(profile==4 || profile==5) {
                // SQL without ORDER BY chooses no particular row identities/order.
                const auto total=oracle.query(complete).rows;
                const auto count=profile==4?std::min<uint64_t>(3,total>1?total-1:0):total>2?total-2:0;
                check(oracle.query(actual).rows==count && oracle.query("("+actual+") EXCEPT ALL ("+complete+")").rows==0,
                    "unordered Window slice changed cardinality or returned a foreign row bag");
            } else {
                // The ordered fixtures have a unique rank/group tie-breaker. Row
                // positions distinguish an ordered result from only the same bag.
                check(oracle.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+"),"
                    "ep AS (SELECT row_number() OVER () position,* FROM e),ap AS (SELECT row_number() OVER () position,* FROM a) "
                    "(SELECT * FROM ep EXCEPT ALL SELECT * FROM ap) UNION ALL (SELECT * FROM ap EXCEPT ALL SELECT * FROM ep)").rows==0,
                    "Window terminal changed ordered slice, NULLs or hidden/public output columns");
            }
            check(encode_plan(compiled.query,"window-terminal-replay")==artifact,"Window terminal mutated its frozen artifact");
        }

        // Keep the existing public SUM bridge above TopK with its optional
        // projection rule excluded. Only the qualified BIGINT grp is ordered.
        auto bridge=test::window_terminal_bridge_query(fixed,0);
        auto bridge_conf=sql::internal::SQLConf::create_native_safe();bridge_conf->set_conf_string("spark.sql.adaptive.enabled","false");
        bridge_conf->set_conf_string("spark.sql.optimizer.excludedRules","org.apache.spark.sql.catalyst.optimizer.PushProjectionThroughLimit");
        auto bridged=application.compile(bridge,{{"window_terminal",fixed}},bridge_conf,[](e::PlanningOwnerAccess &access) {
            NativeReadSessionOptions options;options.preparations.requirements.num_shuffle_partitions=2;
            options.preparations.requirements.default_num_shuffle_partitions=2;
            return NativeReadPlanningConfiguration{std::move(options),NativeFixedSplitProvider::make(access,std::tuple<>{},
                [](e::PlanningOwnerAccess &,const std::tuple<> &,p::SourcePartitionDomain domain){return p::fixed_source_domain_partitions(domain);})};
        },{p::PlanId(1200),0},p::SessionId(1201),[]{},scalar_storage_schema(bridge.native_blocks[0].output_schema));
        test::RegisteredCoordinator bridge_run(directory.path/"window-terminal-bridge",{workers[0],workers[1]});
        const auto bridge_result=bridge_run.execute(bridged.query);
        const auto expected="SELECT k,CAST(s AS DECIMAL(38,0)) s FROM (SELECT grp k,sum(key) OVER (PARTITION BY grp ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) s FROM "+scan+") w ORDER BY k NULLS FIRST LIMIT 3";
        const auto actual="SELECT * FROM read_parquet("+sql_string(bridge_result.string())+")";
        check(oracle.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+") "
            "(SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
            "SUM Window terminal lost the native result bridge with projection pushdown disabled");
    }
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
        check(plans.back().owner_closed && plans.back().runtime.expired(),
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
        check(built.maps==3 && built.owner_closed && built.runtime.expired(),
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
    run_hash(directory,oracle,first.endpoint(),second.endpoint());
    run_group_limit(directory,oracle,first.endpoint(),second.endpoint());
}
}
namespace {
void run_selected_window(const std::string &mode,const Directory &directory,test::SharedWorkerFixture *shared=nullptr) {
    if(mode.empty())run(directory);
    else if(mode=="--aggregate")run_aggregate(directory,AggregateWindowCases::Frames,shared);
    else if(mode=="--outer-aggregate")run_aggregate(directory,AggregateWindowCases::OuterAggregate,shared);
    else if(mode=="--window-sets")run_aggregate(directory,AggregateWindowCases::Sets,shared);
    else if(mode=="--union-join")run_aggregate(directory,AggregateWindowCases::UnionJoin,shared);
    else if(mode=="--window-join")run_aggregate(directory,AggregateWindowCases::WindowJoin,shared);
    else if(mode=="--window-composition")run_aggregate(directory,AggregateWindowCases::Composition,shared);
    else throw std::invalid_argument("unknown native Window fixture mode");
}
void run_shared_window_cases() {
    std::map<std::string,test::SharedWorkerCase> cases;
#define LEMO_IT_SHARED_CASE(family, binary, host_mode, name, selector) \
    if(std::string(#family)=="window")cases.emplace(#name,[](test::SharedWorkerFixture &fixture,const fs::path &root) { \
        Directory work(root);run_selected_window(selector,work,&fixture); \
    });
#include "../../../../tests/support/it_shared_cases.def"
#undef LEMO_IT_SHARED_CASE
    test::serve_shared_worker_cases([](test::SharedWorkerFixture &fixture) {prepare_window_inputs(fixture.oracle(),fixture.inputs);},cases);
}
} // namespace

int main(int argc,char **argv) {
    try {
        install_native_planning_sql_conf_runtime(internal::config::SystemProvider([](const std::string &key) {return internal::config::EnvProvider{}.get(key);}), lemo::TaskSchedulerImpl::is_current_scheduler_thread);
        auto root=util::ThreadContext::bind_root();
        if(argc>2)throw std::invalid_argument("unknown native Window fixture mode");
        const std::string mode=argc==2?argv[1]:"";
        if(mode=="--shared-window-cases") {run_shared_window_cases();return 0;}
        Directory directory;run_selected_window(mode,directory);
        directory.success=true;
        std::cout<<"Native global Window original RDD/Gather/Sort/native ranking and replay passed\n";return 0;
    }catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}
}
