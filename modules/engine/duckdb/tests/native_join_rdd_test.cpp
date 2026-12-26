#include "gtest_runner.hpp"
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include "lemo/execution/native_preparations.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include "lemo/native_planning/catalyst_ranking_window.hpp"
#include "lemo/catalyst/expressions/ranking_window_functions.hpp"
#include "lemo/catalyst/expressions/window_expressions.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/execution/joins/broadcast_nested_loop_join_exec.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include "native_rdd_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/execution/joins/full_outer_stage_exec.hpp"
#include "lemo/rdd/native_spark_context.hpp"
#include "lemo/rdd/coalesced_partitioner.hpp"
#include "lemo/rdd/dynamic_variable.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/execution/joins/broadcast_hash_join_exec.hpp"
#include "lemo/execution/exchange/broadcast_exchange_exec.hpp"
#include "lemo/catalyst/optimizer/join_selection_helper.hpp"
#include "lemo/execution/datasources/v2/batch_scan_exec.hpp"
#include "lemo/execution/datasources/v2/v2_scan_relation_push_down.hpp"
#include "lemo/catalyst/plans/logical/data_source_scan_relation.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/table/parquet.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/native_planning/fragment_compilation.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/native_planning/hash_contract.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <duckdb.hpp>
#include <unistd.h>
#include <atomic>
#include <iostream>
#include <cstdlib>
#include <exception>
namespace {
using namespace lemo;
namespace c = catalyst;
namespace e = execution;
namespace d = duckdb;
namespace fs = std::filesystem;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &text, int line = __builtin_LINE()) {
    try { action(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(text) != std::string::npos) return;
        throw std::runtime_error("line " + std::to_string(line) + ": expected Join rejection '" + text + "', got: " + error.what());
    }
    throw std::runtime_error("line " + std::to_string(line) + ": expected rejection: " + text);
}
struct Directory {
    fs::path path;
    Directory() {
        auto pattern=(fs::temp_directory_path()/"lemo-native-join-rdd-XXXXXX").string();
        std::vector<char> name(pattern.begin(),pattern.end());name.push_back('\0');
        const auto *created=::mkdtemp(name.data());
        if(!created)throw std::runtime_error("fixture directory");
        path=created;
    }
    ~Directory() {
        if(std::uncaught_exceptions() || ::testing::Test::HasFailure()) {
            std::cerr<<"Join fixture retained: "<<path<<'\n';return;
        }
        std::error_code error;fs::remove_all(path,error);
        if(error)ADD_FAILURE()<<"cannot remove Join fixture "<<path<<": "<<error.message();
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
        ++compilations;
        auto session = std::make_unique<Compile>();
        if (nocase) check(!session->connection().Query("SET SESSION default_collation='nocase'")->HasError(),
            "Join compile session collation fixture");
        return session;
    }
    bool nocase = false;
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
    auto logical = c::DataSourceRelation::create(access,table);
    auto optimized = test::native_rdd::make<e::datasources::v2::V2ScanRelationPushDown>()->apply(logical);
    auto scan = test::native_rdd::cast<c::DataSourceScanRelation>(optimized);
    check(bool(scan), "actual V2 builder did not produce ScanRelation");
    return test::native_rdd::make<e::datasources::v2::BatchScanExec>(scan->output(),scan->scan(),
        e::SparkPlan::Expressions{},std::optional<c::SortOrder::Ordering>{},table);
}
void exercise(const TableDefinition &fixed) {
    e::PlanningHeapHost heap;
    std::vector<std::function<void()>> native_actions;
    std::weak_ptr<NativeJoinRDD> weak_join;
    std::weak_ptr<NativeNarrowRDD> weak_narrow;
    heap.invoke([&](e::PlanningOwnerAccess &) {
        auto thread_root=util::ThreadContext::bind_root();
        auto host=NativeSparkContext::create_native_safe([] { return util::CallSite{"native Join test","actual zip lineage"}; },
            NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
        auto services=Services::create(host);
        auto backend=test::native_rdd::backend(services);
        auto splits=Counter::create();
        auto left_scan=physical_scan(fixed,splits),right_scan=physical_scan(fixed,splits);
        auto left_source=test::native_rdd::cast<NativeBatchPlanningRDD>(backend->data_source(left_scan));
        auto right_source=test::native_rdd::cast<NativeBatchPlanningRDD>(backend->data_source(right_scan));
        auto left_plan=test::native_rdd::make<e::exchange::ShuffleExchangeExec>(
            test::native_rdd::make<c::HashPartitioning>(c::Expression::Children{left_scan->output().at(0)},2),left_scan);
        auto right_plan=test::native_rdd::make<e::exchange::ShuffleExchangeExec>(
            test::native_rdd::make<c::HashPartitioning>(c::Expression::Children{right_scan->output().at(0)},2),right_scan);
        auto left=test::native_rdd::cast<NativeShuffledPlanningRDD>(backend->shuffle_exchange(left_plan,left_source));
        auto right=test::native_rdd::cast<NativeShuffledPlanningRDD>(backend->shuffle_exchange(right_plan,right_source));
        auto plan=test::native_rdd::make<e::joins::ShuffledHashJoinExec>(e::SparkPlan::Expressions{left_plan->output().at(0)},
            e::SparkPlan::Expressions{right_plan->output().at(0)},test::native_rdd::make<c::Inner>(),c::BuildRight,std::nullopt,left_plan,right_plan);
        auto join=test::native_rdd::cast<NativeJoinPlanningRDD>(backend->shuffled_hash_join(plan,left,right));
        check(join && join->left()==left && join->right()==right && join->dependencies() && join->dependencies()->size()==2,
            "native Join did not retain two actual RDD parents");
        for(unsigned i=0;i<2;++i) {
            auto dep=std::dynamic_pointer_cast<rdd::OneToOneDependency<d::DataChunk>>(join->dependencies()->at(i));
            check(dep && dep->rdd()==(i==0?left:right)->core() && dep->get_parents(1)==std::vector<int32_t>{1},
                "native Join lost true zip OneToOneDependency");
        }
        auto parts=join->partitions();check(parts && parts->size()==2,"Join partition count differs from both reducers");
        for(unsigned i=0;i<2;++i) {
            auto part=std::dynamic_pointer_cast<const NativeJoinRDDPartition>(parts->at(i));
            check(part && part->index()==int32_t(i) && part->left()==left->partitions()->at(i) &&
                part->right()==right->partitions()->at(i),"Join zipped partition lost actual parent partition identity");
        }
        auto leaves=join->task_inputs();
        check(leaves.size()==2 && leaves.at(0).owner==left && leaves.at(1).owner==right &&
            leaves.at(0).boundary==join->region()->children()[0] && leaves.at(1).boundary==join->region()->children()[1],
            "Join metadata cutoffs do not match detached physical leaf occurrences");
        rejects([&]{join->input_boundary();},"singular");rejects([&]{join->boundary_rdd();},"singular");
        rejects([&]{join->source_rdd();},"singular");rejects([&]{join->scan_boundary();},"singular");
        auto compiled=compile_native_rdd_region(*join);
        check(compiled.computation && compiled.source_port==0 && compiled.ports.size()==2 &&
            compiled.ports.at(0).physical_port==0 && compiled.ports.at(0).native_port==1 &&
            compiled.ports.at(1).physical_port==1 && compiled.ports.at(1).native_port==2 &&
            compiled.computation->fragment().sources.size()==2 &&
            compiled.computation->fragment().partitioning.scope==NativePartitionScope::HashJoin &&
            compiled.computation->fragment().partitioning.keys.size()==2 && splits.value()==2,
            "Join compilation did not preserve two fresh Task ports or resplit input");
        // Keep the two binary routes but change the late compiler's text comparison.
        {
            auto text_exchange = [](const auto &scan) {
                return test::native_rdd::make<e::exchange::ShuffleExchangeExec>(
                    test::native_rdd::make<c::HashPartitioning>(c::Expression::Children{scan->output().at(1)}, 2), scan);
            };
            auto l = text_exchange(left_scan), r = text_exchange(right_scan);
            auto lhs = test::native_rdd::cast<NativeShuffledPlanningRDD>(backend->shuffle_exchange(l, left_source));
            auto rhs = test::native_rdd::cast<NativeShuffledPlanningRDD>(backend->shuffle_exchange(r, right_source));
            auto text_plan = test::native_rdd::make<e::joins::ShuffledHashJoinExec>(
                e::SparkPlan::Expressions{l->output().at(1)}, e::SparkPlan::Expressions{r->output().at(1)},
                test::native_rdd::make<c::Inner>(), c::BuildRight, std::nullopt, l, r);
            auto text_join = test::native_rdd::cast<NativeJoinPlanningRDD>(backend->shuffled_hash_join(text_plan, lhs, rhs));
            check(compile_native_rdd_region(*text_join).ports.size() == 2, "binary text Join preserves both routes");
            services->nocase = true;
            rejects([&] { compile_native_rdd_region(*text_join); }, "prepared binary key");
            services->nocase = false;
        }
        auto projected=test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{
            test::native_rdd::make<c::Alias>(plan->output().at(0),"duplicate"),test::native_rdd::make<c::Alias>(plan->output().at(1),"duplicate")},plan);
        auto narrow=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->project(projected,join));
        check(narrow && narrow->task_inputs().size()==2 && narrow->partitions()->at(0)==parts->at(0),
            "narrow above Join lost real two-input lineage");
        const auto join_schema=prepare_native_rdd_output_schema(*join);
        NativeRDDRegionSelection local{narrow,{{narrow->region()->children()[0],join,join_schema}}};
        auto local_fragment=compile_native_rdd_region(local);
        check(local_fragment.computation->fragment().sources.size()==1 && local_fragment.ports.size()==1 &&
            local_fragment.computation->fragment().sources.at(0).schema==join_schema,
            "Local cutoff recompiled/duplicated Join instead of binding the actual Join output");
        auto whole=compile_native_rdd_region(*narrow);
        check(whole.computation->fragment().sources.size()==2 && whole.computation->fragment().output_schema.size()==2,
            "whole Join/Project native region lost input or output ordinals");
        auto foreign=test::native_rdd::cast<NativeBatchPlanningRDD>(backend->data_source(physical_scan(fixed,splits)));
        NativeRDDRegionSelection foreign_source{left_source,{{left_source->region(),foreign,{}}}};
        rejects([&]{compile_native_rdd_region(foreign_source);},"actual owner/physical child");
        auto fake=local;fake.inputs.at(0).owner=foreign;
        const auto prior=services->compilations;
        rejects([&]{compile_native_rdd_region(fake);},"actual owner/physical child");
        // Project reuses its parent's detached region. The original physical
        // plan is structurally equal but is not that cutoff occurrence.
        check(local.inputs.at(0).boundary == join->region() && plan != join->region() &&
            plan->fast_equals(*join->region()), "Join cutoff fixture requires a distinct equivalent plan");
        fake=local;fake.inputs.at(0).boundary=plan;
        rejects([&]{compile_native_rdd_region(fake);},"actual owner/physical child");
        fake=local;
        check(fake.inputs.at(0).storage_schema && !fake.inputs.at(0).storage_schema->empty(),"Join schema rejection fixture needs a complete nonempty schema");
        fake.inputs.at(0).storage_schema->pop_back();
        rejects([&]{compile_native_rdd_region(fake);},"width");
        check(services->compilations==prior,"foreign metadata cutoff opened a compile session");
        NativeRDDRegionSelection bad_shuffle{join,{{leaves.at(0).boundary,left,join_schema},{leaves.at(1).boundary,right,{}}}};
        rejects([&]{compile_native_rdd_region(bad_shuffle);},"sealed schema");
        plan->bind_rdd_backend(backend);
        rejects([&]{backend->shuffled_hash_join(plan,right,left);},"foreign RDD or changed output");
        auto outer=test::native_rdd::make<e::joins::ShuffledHashJoinExec>(plan->left_keys(),plan->right_keys(),
            test::native_rdd::make<c::LeftOuter>(),c::BuildRight,std::nullopt,left_plan,right_plan);
        auto outer_rdd=test::native_rdd::cast<NativeJoinPlanningRDD>(backend->shuffled_hash_join(outer,left,right));
        check(outer_rdd && outer_rdd->dependencies()->size()==2 && outer_rdd->get_num_partitions()==2,
            "LeftOuter lost the real zip dependency domain");
        const auto outer_fragment=compile_native_rdd_region(*outer_rdd);
        check(outer_fragment.computation->fragment().partitioning.scope==NativePartitionScope::HashJoin &&
            outer_fragment.computation->fragment().sources.size()==2,
            "LeftOuter did not retain the existing HashJoin Task capability");
        for(size_t i=left_plan->output().size();i<outer_rdd->region()->output().size();++i)
            check(outer_rdd->region()->output().at(i)->nullable(),"LeftOuter right output must be nullable");
        auto right_outer=test::native_rdd::make<e::joins::ShuffledHashJoinExec>(plan->left_keys(),plan->right_keys(),
            test::native_rdd::make<c::RightOuter>(),c::BuildLeft,std::nullopt,left_plan,right_plan);
        auto right_rdd=test::native_rdd::cast<NativeJoinPlanningRDD>(backend->shuffled_hash_join(right_outer,left,right));
        check(right_rdd && right_rdd->dependencies()->size()==2 && right_rdd->get_num_partitions()==2,
            "RightOuter lost zip dependency domain");
        const auto right_fragment=compile_native_rdd_region(*right_rdd);
        check(right_fragment.computation->fragment().partitioning.scope==NativePartitionScope::HashJoin &&
            right_fragment.computation->fragment().sources.size()==2,"RightOuter lost HashJoin capability");
        const auto right_output=right_rdd->region()->output();
        for(size_t i=0;i<left_plan->output().size();++i)
            check(right_output.at(i)->fast_equals(*left_plan->output().at(i)->with_nullability(true)),"RightOuter lost left NULL extension");
        for(size_t i=0;i<right_plan->output().size();++i)
            check(right_output.at(left_plan->output().size()+i)->fast_equals(*right_plan->output().at(i)),"RightOuter changed right identity");
        auto right_build=test::native_rdd::make<e::joins::ShuffledHashJoinExec>(plan->left_keys(),plan->right_keys(),
            test::native_rdd::make<c::RightOuter>(),c::BuildRight,std::nullopt,left_plan,right_plan);
        const auto right_build_rdd=test::native_rdd::cast<NativeJoinPlanningRDD>(
            backend->shuffled_hash_join(right_build,left,right));
        check(right_build_rdd && right_build_rdd->dependencies()->size()==2 &&
            right_build_rdd->get_num_partitions()==2 && right_build->output_ordering().empty() &&
            *right_build->output_partitioning()==*right_plan->output_partitioning(),
            "RightOuter BuildRight must zip the original inputs and preserve distribution without ordering");
        const auto right_build_fragment=compile_native_rdd_region(*right_build_rdd);
        check(right_build_fragment.computation->fragment().partitioning==
            right_fragment.computation->fragment().partitioning,
            "RightOuter BuildRight must keep the same two-input Hash computation contract");
        for(const auto type:{c::JoinType::Ptr(test::native_rdd::make<c::LeftSemi>()),c::JoinType::Ptr(test::native_rdd::make<c::LeftAnti>())}) {
            auto existence=test::native_rdd::make<e::joins::ShuffledHashJoinExec>(plan->left_keys(),plan->right_keys(),
                type,c::BuildRight,std::nullopt,left_plan,right_plan);
            auto rdd=test::native_rdd::cast<NativeJoinPlanningRDD>(backend->shuffled_hash_join(existence,left,right));
            check(rdd && rdd->dependencies()->size()==2 && rdd->get_num_partitions()==2,"existence Join lost zip domain");
            const auto fragment=compile_native_rdd_region(*rdd);
            check(fragment.computation->fragment().sources.size()==2 &&
                fragment.computation->fragment().output_schema.size()==left_plan->output().size(),"existence Join leaked right output");
            auto invalid=test::native_rdd::make<e::joins::ShuffledHashJoinExec>(plan->left_keys(),plan->right_keys(),
                type,c::BuildLeft,std::nullopt,left_plan,right_plan);
            rejects([&]{backend->shuffled_hash_join(invalid,left,right);},"native Join type/build side is outside its original qualified domain");
        }
        auto full=test::native_rdd::make<e::joins::ShuffledHashJoinExec>(plan->left_keys(),plan->right_keys(),
            test::native_rdd::make<c::FullOuter>(),c::BuildRight,std::nullopt,left_plan,right_plan);
        auto full_rdd=test::native_rdd::cast<NativeJoinPlanningRDD>(backend->shuffled_hash_join(full,left,right));
        check(full_rdd && full_rdd->dependencies()->size()==2 && full_rdd->get_num_partitions()==2,"FullOuter lost zip domain");
        check(bool(test::native_rdd::cast<c::UnknownPartitioning>(full->output_partitioning())) && full->output_ordering().empty(),
            "FullOuter cannot retain one-sided partitioning or ordering");
        const auto full_compiled=compile_native_rdd_region(*full_rdd);
        check(full_compiled.computation->fragment().partitioning.scope==NativePartitionScope::HashJoin &&
            full_compiled.computation->fragment().sources.size()==2,"FullOuter lost existing HashJoin capability");
        const auto full_attrs=full->output();
        for(size_t i=0;i<full_attrs.size();++i) {
            const auto original=i<left_plan->output().size()?left_plan->output().at(i):right_plan->output().at(i-left_plan->output().size());
            check(full_attrs.at(i)->fast_equals(*original->with_nullability(true)),"FullOuter lost NULL extension/identity");
        }
        auto full_left=test::native_rdd::make<e::joins::ShuffledHashJoinExec>(plan->left_keys(),plan->right_keys(),
            test::native_rdd::make<c::FullOuter>(),c::BuildLeft,std::nullopt,left_plan,right_plan);
        auto full_left_rdd=test::native_rdd::cast<NativeJoinPlanningRDD>(backend->shuffled_hash_join(full_left,left,right));
        check(full_left_rdd && full_left_rdd->left_input()==left && full_left_rdd->right_input()==right &&
            full_left_rdd->dependencies()->size()==2 && full_left_rdd->get_num_partitions()==2,"FullOuter BuildLeft changed logical parents/zip domain");
        const auto full_left_partitioning=test::native_rdd::cast<c::UnknownPartitioning>(full_left->output_partitioning());
        check(full_left_partitioning && full_left_partitioning->num_partitions()==2 && full_left->output_ordering().empty(),
            "FullOuter BuildLeft acquired one-sided partitioning/ordering");
        const auto full_left_compiled=compile_native_rdd_region(*full_left_rdd);
        check(full_left_compiled.computation->fragment().partitioning.scope==NativePartitionScope::HashJoin &&
            full_left_compiled.computation->fragment().sources.size()==2 &&
            full_left_compiled.computation->fragment().output_schema==full_compiled.computation->fragment().output_schema,
            "FullOuter BuildLeft changed existing HashJoin capability/output schema");
        const auto full_left_attrs=full_left->output();check(full_left_attrs.size()==full_attrs.size(),"FullOuter BuildLeft changed output width");
        for(size_t i=0;i<full_attrs.size();++i)check(full_left_attrs.at(i)->fast_equals(*full_attrs.at(i)),
            "FullOuter BuildLeft changed logical output identity/nullable");
        for (bool full_outer : {false, true}) {
            c::JoinType::Ptr type = full_outer ? c::JoinType::Ptr(test::native_rdd::make<c::FullOuter>()) :
                c::JoinType::Ptr(test::native_rdd::make<c::RightOuter>());
            auto candidate = test::native_rdd::make<e::joins::SortMergeJoinExec>(plan->left_keys(), plan->right_keys(),
                type, std::nullopt, left_plan, right_plan);
            const auto ordering = candidate->required_child_ordering();
            auto sorted_left = test::native_rdd::make<e::SortExec>(ordering.at(0), false, left_plan);
            auto sorted_right = test::native_rdd::make<e::SortExec>(ordering.at(1), false, right_plan);
            auto left_rdd = backend->sort(sorted_left, left), right_rdd = backend->sort(sorted_right, right);
            auto merge = test::native_rdd::make<e::joins::SortMergeJoinExec>(plan->left_keys(), plan->right_keys(),
                type, std::nullopt, sorted_left, sorted_right);
            auto merge_rdd = test::native_rdd::cast<NativeJoinPlanningRDD>(backend->sort_merge_join(merge, left_rdd, right_rdd));
            check(merge_rdd && merge_rdd->get_num_partitions() == 2 && merge_rdd->dependencies()->size() == 2,
                "Right/Full SMJ lost actual paired Hash reducers");
            const auto compiled = compile_native_rdd_region(*merge_rdd);
            const auto &fragment = compiled.computation->fragment();
            check(fragment.format_version == (full_outer ? 93u : 92u) && native_task_validation_class(fragment) == 104 &&
                fragment.partitioning.scope == NativePartitionScope::HashJoin && fragment.sources.size() == 2,
                "Right/Full SMJ lost its explicit Worker qualification");
            check(full_outer ? merge->output_ordering().empty() : !merge->output_ordering().empty(),
                "Right/Full SMJ declared the wrong output ordering contract");
        }
        // Same permanent Window parents, including semi/anti which have no
        // direct NativeQueryJoinKind descriptor. Spark ShuffledJoin keeps only
        // the left output for these types and requires BuildRight for SHJ.
        const auto with_window=[&](e::SparkPlan::Ptr input,NativeBatchPlanningRDD::Ptr parent) {
            auto session=services->open_compile_session();
            CatalystExpressionCompiler compiler(session->connection(),c::AttributeSeq(input->output()));
            const auto order=[&](size_t i){return compiler.bind_order(test::native_rdd::make<c::SortOrder>(input->output().at(i),
                c::SortDirection::ascending(),c::NullOrdering::nulls_first()));};
            c::SortOrder::Ordering orders{order(1)},full_order{order(0),orders.at(0)};
            c::Expression::Children partition{input->output().at(0)};
            auto function=bind_native_ranking_window(session->connection(),test::native_rdd::make<c::RowNumber>());
            auto spec=test::native_rdd::make<c::WindowSpecDefinition>(partition,orders,
                test::native_rdd::make<c::SpecifiedWindowFrame>(c::RowFrame,test::native_rdd::make<c::UnboundedPreceding>(),test::native_rdd::make<c::CurrentRow>()));
            auto alias=test::native_rdd::make<c::Alias>(test::native_rdd::make<c::WindowExpression>(function,spec),"rn");
            auto sorted=test::native_rdd::make<e::SortExec>(full_order,false,input);
            auto sorted_rdd=backend->sort(sorted,parent);
            auto window=test::native_rdd::make<e::window::WindowExec>(e::window::WindowExec::NamedList{alias},partition,orders,sorted);
            return test::native_rdd::cast<NativeBatchPlanningRDD>(backend->window(window,sorted_rdd));
        };
        const auto window_left=with_window(left_plan,left),window_right=with_window(right_plan,right);
        for(bool merge:{false,true})for(const auto type:{c::JoinType::Ptr(test::native_rdd::make<c::LeftSemi>()),
                c::JoinType::Ptr(test::native_rdd::make<c::LeftAnti>())}) {
            e::SparkPlan::Ptr physical;
            if(merge)physical=test::native_rdd::make<e::joins::SortMergeJoinExec>(plan->left_keys(),plan->right_keys(),type,
                std::nullopt,window_left->region(),window_right->region());
            else physical=test::native_rdd::make<e::joins::ShuffledHashJoinExec>(plan->left_keys(),plan->right_keys(),type,c::BuildRight,
                std::nullopt,window_left->region(),window_right->region());
            const auto actual = test::native_rdd::cast<NativeJoinPlanningRDD>(merge
                ? backend->sort_merge_join(test::native_rdd::cast<e::joins::SortMergeJoinExec>(physical), window_left, window_right)
                : backend->shuffled_hash_join(test::native_rdd::cast<e::joins::ShuffledHashJoinExec>(physical), window_left, window_right));
            const auto inputs=actual->task_inputs();
            check(inputs.size()==2 && inputs.at(0).owner==window_left && inputs.at(1).owner==window_right &&
                actual->computed_input(false) && actual->computed_input(true) && !actual->single_input_domain(),
                "semi/anti Window Join must cut its actual complete computed parents");
            const auto compiled=compile_native_rdd_region(*actual);
            check(compiled.computation->fragment().sources.size()==2 && compiled.computation->fragment().sources.at(0).schema.size()==3 &&
                compiled.computation->fragment().output_schema.size()==3,"semi/anti Window Join lost left payload or retained right output");
            auto projected=test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{
                test::native_rdd::make<c::Alias>(physical->output().at(0),"k"),test::native_rdd::make<c::Alias>(physical->output().at(2),"rn")},physical);
            const auto local=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->project(projected,actual));
            try {
                check(compile_native_rdd_region(*local).computation->fragment().output_schema.size()==2,
                    "whole P/F above Window Join must use the same actual child cutoffs");
            } catch (const std::exception &error) {
                throw std::runtime_error(std::string("compile Project above Window Join: ") + error.what());
            }
            NativeRDDRegionSelection invalid{actual,{{window_left->region()->clone(),window_left,prepare_native_rdd_output_schema(*window_left)},
                {inputs.at(1).boundary,window_right,prepare_native_rdd_output_schema(*window_right)}}};
            rejects([&]{compile_native_rdd_region(invalid);},"actual owner/physical child");
        }
        const auto probe_scan=physical_scan(fixed,splits),build_scan=physical_scan(fixed,splits);
        auto bhj=test::native_rdd::make<e::joins::BroadcastHashJoinExec>(e::SparkPlan::Expressions{probe_scan->output().at(0)},
            e::SparkPlan::Expressions{build_scan->output().at(0)},test::native_rdd::make<c::Inner>(),c::BuildRight,
            std::nullopt,probe_scan,build_scan);
        // Use the original required mode rather than inventing a broadcast property.
        const auto requirement=bhj->required_child_distribution();
        const auto distribution=test::native_rdd::cast<c::BroadcastDistribution>(requirement.at(1));
        auto exchange=test::native_rdd::make<e::exchange::BroadcastExchangeExec>(distribution->mode(),build_scan);
        bhj=test::native_rdd::make<e::joins::BroadcastHashJoinExec>(bhj->left_keys(),bhj->right_keys(),bhj->join_type(),
            c::BuildRight,std::nullopt,probe_scan,exchange);
        bhj->bind_rdd_backend(backend);
        auto broadcast=test::native_rdd::cast<NativeBroadcastJoinPlanningRDD>(bhj->execute());
        broadcast->validate();
        check(broadcast->dependencies()->size()==1 && *broadcast->partitions()==*broadcast->stream()->partitions() &&
            broadcast->declaration().parent()==broadcast->build()->native_core(),
            "BHJ lost actual streamed dependency or separate complete build declaration");
        check(bhj->right()->execute_broadcast_value().type()==typeid(NativeBroadcastBuild),
            "executeBroadcast did not cache the closed graph-free native build value");
        const auto broadcast_fragment=compile_native_rdd_region(*broadcast);
        check(broadcast_fragment.computation->fragment().partitioning.scope==NativePartitionScope::BroadcastJoin &&
            broadcast_fragment.computation->fragment().sources.size()==2,"BHJ did not retain the actual broadcast Task capability");
        rejects([&]{backend->broadcast_hash_join(bhj,broadcast->stream(),std::any(std::string("fake")));},"closed build declaration");
        auto foreign_scan=physical_scan(fixed,splits);
        auto foreign_exchange=test::native_rdd::make<e::exchange::BroadcastExchangeExec>(distribution->mode(),foreign_scan);
        foreign_exchange->bind_rdd_backend(backend);
        rejects([&]{backend->broadcast_hash_join(bhj,broadcast->stream(),foreign_exchange->execute_broadcast_value());},
            "native broadcast declaration changed its actual build");
        {
            // The probe's actual Shuffle survives the broadcast. The build
            // key is equivalent in Spark but lacks native bucket provenance.
            auto producer=test::native_rdd::make<e::joins::BroadcastHashJoinExec>(
                e::SparkPlan::Expressions{left_plan->output().at(0)},bhj->right_keys(),
                test::native_rdd::make<c::Inner>(),c::BuildRight,std::nullopt,left_plan,exchange);
            producer->bind_rdd_backend(backend);
            auto computed=test::native_rdd::cast<NativeBroadcastJoinPlanningRDD>(producer->execute());
            computed->validate();
            auto consumer=test::native_rdd::make<e::joins::ShuffledHashJoinExec>(
                e::SparkPlan::Expressions{producer->output().at(0)},e::SparkPlan::Expressions{right_plan->output().at(0)},
                test::native_rdd::make<c::Inner>(),c::BuildRight,std::nullopt,producer,right_plan);
            check(e::exchange::ValidateRequirements::validate_node(*consumer),
                "computed Broadcast fixture must first satisfy real Shuffle requirements");
            const auto dependency=computed->dependencies()->front()->rdd_node();
            auto paired=test::native_rdd::cast<NativeJoinPlanningRDD>(
                backend->shuffled_hash_join(consumer,computed,right));
            check(paired && paired->computed_input(false) && !paired->computed_input(true) &&
                paired->left_input()==computed && paired->right()==right &&
                paired->input_hash_binding(false)->hash().equals(right->hash_binding()->hash()),
                "computed Broadcast must retain the probe Hash and the actual input owners");
            auto check_unavailable = [&](auto candidate, auto input, auto partner, const char *reason) {
                check(e::exchange::ValidateRequirements::validate_node(*candidate),
                    "negative broadcast fixture must first satisfy the physical requirements");
                try { (void)backend->shuffled_hash_join(candidate,input,partner); }
                catch (const e::UnsupportedNativePreparation &error) {
                    if (std::string(error.what()).find(reason)!=std::string::npos) return;
                    throw;
                }
                throw std::runtime_error("unqualified computed Broadcast input was accepted");
            };
            auto unsupported_outer=test::native_rdd::make<e::joins::ShuffledHashJoinExec>(
                consumer->left_keys(),consumer->right_keys(),test::native_rdd::make<c::LeftOuter>(),
                c::BuildRight,std::nullopt,producer,right_plan);
            check_unavailable(unsupported_outer,computed,right,"qualified computed Broadcast input");
            auto extra_scan=physical_scan(fixed,splits);
            auto extra_plan=test::native_rdd::make<e::exchange::ShuffleExchangeExec>(
                test::native_rdd::make<c::HashPartitioning>(c::Expression::Children{extra_scan->output().at(0)},2),extra_scan);
            auto extra=backend->shuffle_exchange(extra_plan,backend->data_source(extra_scan));
            auto partner=test::native_rdd::make<e::joins::ShuffledHashJoinExec>(
                consumer->right_keys(),e::SparkPlan::Expressions{extra_plan->output().at(0)},
                test::native_rdd::make<c::LeftOuter>(),c::BuildRight,std::nullopt,right_plan,extra_plan);
            auto partner_input=backend->shuffled_hash_join(partner,right,extra);
            auto mixed=test::native_rdd::make<e::joins::ShuffledHashJoinExec>(
                consumer->left_keys(),consumer->right_keys(),test::native_rdd::make<c::Inner>(),
                c::BuildRight,std::nullopt,producer,partner);
            check_unavailable(mixed,computed,partner_input,"qualified computed partner");
            // A shared first key can satisfy Spark's relaxed clustering while
            // the native reader requires an exact two-column hash.
            const e::SparkPlan::Expressions lk{producer->output().at(0),producer->output().at(1)};
            const e::SparkPlan::Expressions rk{right_plan->output().at(0),right_plan->output().at(1)};
            auto unsorted=test::native_rdd::make<e::joins::SortMergeJoinExec>(
                lk,rk,consumer->join_type(),std::nullopt,producer,right_plan);
            const auto order=unsorted->required_child_ordering();
            auto sort_l=test::native_rdd::make<e::SortExec>(order.at(0),false,producer);
            auto sort_r=test::native_rdd::make<e::SortExec>(order.at(1),false,right_plan);
            auto partial=test::native_rdd::make<e::joins::SortMergeJoinExec>(
                lk,rk,consumer->join_type(),std::nullopt,sort_l,sort_r);
            check(e::exchange::ValidateRequirements::validate_node(*partial),
                "partial-key fixture must first satisfy relaxed physical clustering");
            auto lhs=backend->sort(sort_l,computed), rhs=backend->sort(sort_r,right);
            bool rejected=false;
            try { (void)backend->sort_merge_join(partial,lhs,rhs); }
            catch (const e::UnsupportedNativePreparation &error) {
                rejected=std::string(error.what()).find("complete ordered Hash tuple")!=std::string::npos;
            }
            check(rejected,"partial Hash proof must make the Broadcast candidate unavailable");
            auto expanded=test::native_rdd::make<e::joins::ShuffledHashJoinExec>(
                producer->right_keys(),consumer->right_keys(),test::native_rdd::make<c::Inner>(),
                c::BuildRight,std::nullopt,producer,right_plan);
            check_unavailable(expanded,computed,right,"actual Broadcast probe keys");
            auto key=test::native_rdd::make<c::Coalesce>(c::Expression::Children{
                left_plan->output().at(0),left_plan->output().at(0)});
            auto inner=test::native_rdd::make<e::joins::BroadcastHashJoinExec>(
                e::SparkPlan::Expressions{key},bhj->right_keys(),test::native_rdd::make<c::Inner>(),
                c::BuildRight,std::nullopt,left_plan,exchange);
            auto nested=test::native_rdd::make<e::joins::BroadcastHashJoinExec>(
                producer->left_keys(),e::SparkPlan::Expressions{foreign_scan->output().at(0)},
                test::native_rdd::make<c::Inner>(),c::BuildRight,std::nullopt,inner,foreign_exchange);
            nested->bind_rdd_backend(backend);
            auto nested_input=test::native_rdd::cast<NativeBroadcastJoinPlanningRDD>(nested->execute());
            auto nested_consumer=test::native_rdd::make<e::joins::ShuffledHashJoinExec>(
                consumer->left_keys(),consumer->right_keys(),test::native_rdd::make<c::Inner>(),
                c::BuildRight,std::nullopt,nested,right_plan);
            check_unavailable(nested_consumer,nested_input,right,"direct inner Broadcast lineage");
            check(computed->dependencies()->front()->rdd_node()==dependency &&
                computed->declaration().parent()==computed->build()->native_core(),
                "unqualified computed Broadcast input must reject the candidate without changing its producer");
        }
        auto right_hash=test::native_rdd::make<e::joins::BroadcastHashJoinExec>(bhj->left_keys(),bhj->right_keys(),
            test::native_rdd::make<c::RightOuter>(),c::BuildLeft,std::nullopt,probe_scan,build_scan);
        const auto right_requirements=right_hash->required_child_distribution();
        const auto left_distribution=test::native_rdd::cast<c::BroadcastDistribution>(right_requirements.at(0));
        check(bool(left_distribution),"RightOuter BHJ must broadcast logical left");
        auto left_exchange=test::native_rdd::make<e::exchange::BroadcastExchangeExec>(left_distribution->mode(),probe_scan);
        right_hash=test::native_rdd::make<e::joins::BroadcastHashJoinExec>(right_hash->left_keys(),right_hash->right_keys(),
            right_hash->join_type(),c::BuildLeft,std::nullopt,left_exchange,build_scan);
        right_hash->bind_rdd_backend(backend);
        auto right_broadcast=test::native_rdd::cast<NativeBroadcastJoinPlanningRDD>(right_hash->execute());
        right_broadcast->validate();
        check(right_broadcast->build_left() && right_broadcast->logical_input(false)==right_broadcast->build() &&
            right_broadcast->logical_input(true)==right_broadcast->stream() && right_broadcast->dependencies()->size()==1 &&
            *right_broadcast->partitions()==*right_broadcast->stream()->partitions(),"RightOuter BHJ lost right streamed dependency");
        check(right_broadcast->declaration().parent()==right_broadcast->build()->native_core(),"RightOuter BHJ lost actual left build");
        const auto right_bhj_output=right_hash->output(),right_bhj_left=probe_scan->output(),right_bhj_right=build_scan->output();
        check(*right_hash->output_partitioning()==*build_scan->output_partitioning(),"RightOuter BHJ changed right partitioning");
        for(size_t i=0;i<right_bhj_left.size();++i)check(right_bhj_output.at(i)->fast_equals(*right_bhj_left.at(i)->with_nullability(true)),"RightOuter BHJ lost left NULL extension");
        for(size_t i=0;i<right_bhj_right.size();++i)check(right_bhj_output.at(right_bhj_left.size()+i)->fast_equals(*right_bhj_right.at(i)),"RightOuter BHJ changed right identity");
        const auto right_compiled=compile_native_rdd_region(*right_broadcast);
        const auto &right_contract=right_compiled.computation->fragment().partitioning;
        check(right_contract.scope==NativePartitionScope::BroadcastJoin && right_contract.broadcast &&
            *right_contract.broadcast==NativeBroadcastJoin{1,2},"RightOuter BHJ lost logical left build/right probe Task ports");
        auto right_invalid=test::native_rdd::make<e::joins::BroadcastHashJoinExec>(bhj->left_keys(),bhj->right_keys(),
            test::native_rdd::make<c::RightOuter>(),c::BuildRight,std::nullopt,probe_scan,exchange);
        right_invalid->bind_rdd_backend(backend);
        rejects([&]{right_invalid->execute();},"RightOuter BuildLeft");
        rejects([&]{backend->broadcast_hash_join(right_hash,right_broadcast->stream(),exchange->execute_broadcast_value());},
            "native broadcast declaration changed its actual build");
        auto inner_left=test::native_rdd::make<e::joins::BroadcastHashJoinExec>(bhj->left_keys(),bhj->right_keys(),
            bhj->join_type(),c::BuildLeft,std::nullopt,left_exchange,build_scan);
        inner_left->bind_rdd_backend(backend);
        auto inner_left_rdd=test::native_rdd::cast<NativeBroadcastJoinPlanningRDD>(inner_left->execute());inner_left_rdd->validate();
        check(inner_left_rdd->sides().build_index==0 && inner_left_rdd->sides().stream_index==1 &&
            inner_left_rdd->logical_input(false)==inner_left_rdd->build() && inner_left_rdd->logical_input(true)==inner_left_rdd->stream() &&
            inner_left_rdd->dependencies()->size()==1 && inner_left_rdd->dependencies()->front()->rdd_node()==inner_left_rdd->stream()->native_core() &&
            *inner_left_rdd->partitions()==*inner_left_rdd->stream()->partitions(),"Inner BuildLeft BHJ lost actual right streamed dependency");
        const auto inner_left_output=inner_left->output();
        auto inner_expected=probe_scan->output();const auto inner_rhs=build_scan->output();inner_expected.insert(inner_expected.end(),inner_rhs.begin(),inner_rhs.end());
        for(size_t i=0;i<inner_expected.size();++i)check(inner_left_output.at(i)->fast_equals(*inner_expected.at(i)),"Inner BuildLeft BHJ changed logical output identity/nullable");
        const auto inner_left_fragment=compile_native_rdd_region(*inner_left_rdd).computation->fragment();
        check(inner_left_fragment.partitioning.scope==NativePartitionScope::BroadcastJoin && inner_left_fragment.partitioning.broadcast &&
            *inner_left_fragment.partitioning.broadcast==NativeBroadcastJoin{1,2},"Inner BuildLeft BHJ lost left build/right probe ports");
        rejects([&]{backend->broadcast_hash_join(inner_left,inner_left_rdd->stream(),exchange->execute_broadcast_value());},"native broadcast declaration changed its actual build");
        rejects([&]{backend->broadcast_hash_join(inner_left,inner_left_rdd->build(),left_exchange->execute_broadcast_value());},"native broadcast stream has a foreign RDD or changed output");
        auto broadcast_outer=test::native_rdd::make<e::joins::BroadcastHashJoinExec>(bhj->left_keys(),bhj->right_keys(),
            test::native_rdd::make<c::LeftOuter>(),c::BuildRight,std::nullopt,probe_scan,exchange);
        broadcast_outer->bind_rdd_backend(backend);
        auto outer_broadcast=test::native_rdd::cast<NativeBroadcastJoinPlanningRDD>(broadcast_outer->execute());
        outer_broadcast->validate();
        const auto attrs=outer_broadcast->region()->output(),left_attrs=probe_scan->output(),right_attrs=build_scan->output();
        check(attrs.size()==left_attrs.size()+right_attrs.size(),"LeftOuter BHJ output width changed");
        for(size_t i=0;i<left_attrs.size();++i)check(attrs.at(i)->fast_equals(*left_attrs.at(i)),"LeftOuter BHJ changed left identity");
        for(size_t i=0;i<right_attrs.size();++i)check(attrs.at(left_attrs.size()+i)->fast_equals(*right_attrs.at(i)->with_nullability(true)),
            "LeftOuter BHJ lost right NULL extension/identity");
        const auto outer_broadcast_fragment=compile_native_rdd_region(*outer_broadcast);
        check(outer_broadcast_fragment.computation->fragment().partitioning.scope==NativePartitionScope::BroadcastJoin &&
            outer_broadcast_fragment.computation->fragment().sources.size()==2,
            "LeftOuter BHJ lost existing broadcast Task capability");
        auto outer_left=test::native_rdd::make<e::joins::BroadcastHashJoinExec>(bhj->left_keys(),bhj->right_keys(),
            test::native_rdd::make<c::LeftOuter>(),c::BuildLeft,std::nullopt,probe_scan,exchange);
        outer_left->bind_rdd_backend(backend);
        rejects([&]{outer_left->execute();},"BuildRight");
        auto full_broadcast=test::native_rdd::make<e::joins::BroadcastHashJoinExec>(bhj->left_keys(),bhj->right_keys(),
            test::native_rdd::make<c::FullOuter>(),c::BuildRight,std::nullopt,probe_scan,exchange);
        full_broadcast->bind_rdd_backend(backend);
        rejects([&]{full_broadcast->execute();},"BuildRight");
        for(const auto type:{c::JoinType::Ptr(test::native_rdd::make<c::LeftSemi>()),c::JoinType::Ptr(test::native_rdd::make<c::LeftAnti>())}) {
            auto selected=test::native_rdd::make<e::joins::BroadcastHashJoinExec>(bhj->left_keys(),bhj->right_keys(),
                type,c::BuildRight,std::nullopt,probe_scan,exchange);
            selected->bind_rdd_backend(backend);
            auto rdd=test::native_rdd::cast<NativeBroadcastJoinPlanningRDD>(selected->execute());rdd->validate();
            const auto output=rdd->region()->output(),left_output=probe_scan->output();
            check(output.size()==left_output.size() && rdd->dependencies()->size()==1 &&
                *rdd->partitions()==*rdd->stream()->partitions(),"Semi/Anti BHJ changed left output or stream dependency");
            for(size_t i=0;i<output.size();++i)check(output.at(i)->fast_equals(*left_output.at(i)),"Semi/Anti BHJ changed left identity/type/nullable");
            const auto fragment=compile_native_rdd_region(*rdd);
            check(fragment.computation->fragment().partitioning.scope==NativePartitionScope::BroadcastJoin &&
                fragment.computation->fragment().sources.size()==2 &&
                fragment.computation->fragment().output_schema.size()==left_output.size(),"Semi/Anti BHJ leaked right output or lost broadcast role");
            auto invalid=test::native_rdd::make<e::joins::BroadcastHashJoinExec>(bhj->left_keys(),bhj->right_keys(),
                type,c::BuildLeft,std::nullopt,probe_scan,exchange);
            invalid->bind_rdd_backend(backend);rejects([&]{invalid->execute();},"BuildRight");
        }
        auto null_aware=test::native_rdd::make<e::joins::BroadcastHashJoinExec>(bhj->left_keys(),bhj->right_keys(),
            test::native_rdd::make<c::LeftAnti>(),c::BuildRight,std::nullopt,probe_scan,exchange,true);
        null_aware->bind_rdd_backend(backend);rejects([&]{null_aware->execute();},"native broadcast differs from its supported Join/mode/children");
        auto identity=test::native_rdd::make<e::exchange::BroadcastExchangeExec>(test::native_rdd::make<c::IdentityBroadcastMode>(),build_scan);
        identity->bind_rdd_backend(backend);
        check(identity->execute_broadcast_value().type()==typeid(NativeBroadcastBuild),"identity mode did not retain the native build declaration");
        auto predicate_inputs = probe_scan->output();
        const auto build_inputs = build_scan->output();
        predicate_inputs.insert(predicate_inputs.end(), build_inputs.begin(), build_inputs.end());
        auto predicate_session = services->open_compile_session();
        CatalystExpressionCompiler predicate_compiler(predicate_session->connection(), c::AttributeSeq(predicate_inputs));
        const auto condition = predicate_compiler.bind_comparison(
            test::native_rdd::make<c::LessThan>(probe_scan->output().at(0), build_inputs.at(0)));
        auto bnlj=test::native_rdd::make<e::joins::BroadcastNestedLoopJoinExec>(probe_scan,identity,c::BuildRight,
            test::native_rdd::make<c::Inner>(),condition);
        bnlj->bind_rdd_backend(backend);
        auto loop=test::native_rdd::cast<NativeBroadcastJoinPlanningRDD>(bnlj->execute());
        loop->validate();
        check(loop->is_nested_loop() && loop->dependencies()->size()==1 &&
            *loop->partitions()==*loop->stream()->partitions() && loop->declaration().parent()==loop->build()->native_core(),
            "BNLJ lost streamed narrow domain or complete broadcast declaration");
        const auto encoded=compile_native_rdd_region(*loop).computation->fragment();
        check(encoded.format_version==34 && encoded.partitioning.scope==NativePartitionScope::PartitionedNestedLoopJoin &&
            encoded.partitioning.keys.empty() && encoded.partitioning.broadcast &&
            encoded.partitioning.broadcast->build_port==2 && encoded.partitioning.broadcast->probe_port==1,
            ("BNLJ fabricated Hash keys or changed broadcast roles, format=" + std::to_string(encoded.format_version)).c_str());
        rejects([&]{backend->broadcast_nested_loop_join(bnlj,loop->stream(),std::any(std::string("fake")));},"closed build declaration");
        rejects([&]{backend->broadcast_nested_loop_join(bnlj,loop->stream(),foreign_exchange->execute_broadcast_value());},"native broadcast declaration changed its actual build");
        auto wrong_mode=test::native_rdd::make<e::joins::BroadcastNestedLoopJoinExec>(probe_scan,exchange,c::BuildRight,
            test::native_rdd::make<c::Inner>(),condition);
        wrong_mode->bind_rdd_backend(backend);rejects([&]{wrong_mode->execute();},"Join/mode/children");
        auto wrong_hash=test::native_rdd::make<e::joins::BroadcastHashJoinExec>(bhj->left_keys(),bhj->right_keys(),
            bhj->join_type(),c::BuildRight,std::nullopt,probe_scan,identity);
        wrong_hash->bind_rdd_backend(backend);rejects([&]{wrong_hash->execute();},"Join/mode/children");
        auto left_loop=test::native_rdd::make<e::joins::BroadcastNestedLoopJoinExec>(probe_scan,identity,c::BuildRight,
            test::native_rdd::make<c::LeftOuter>(),condition);
        left_loop->bind_rdd_backend(backend);
        auto left_rdd=test::native_rdd::cast<NativeBroadcastJoinPlanningRDD>(left_loop->execute());left_rdd->validate();
        const auto lhs=left_loop->left()->output(),rhs=left_loop->right()->output(),output=left_loop->output();
        check(*left_loop->output_partitioning()==*left_loop->left()->output_partitioning(),"LeftOuter BNLJ lost left partitioning");
        for(size_t i=0;i<lhs.size();++i)check(output.at(i)->fast_equals(*lhs.at(i)),"LeftOuter BNLJ changed left metadata");
        for(size_t i=0;i<rhs.size();++i)check(output.at(lhs.size()+i)->fast_equals(*rhs.at(i)->with_nullability(true)),
            "LeftOuter BNLJ lost NULL extension/identity");
        const auto left_fragment=compile_native_rdd_region(*left_rdd).computation->fragment();
        check(left_fragment.format_version==34 && left_fragment.partitioning.scope==NativePartitionScope::PartitionedNestedLoopJoin &&
            left_fragment.partitioning.keys.empty() && left_fragment.partitioning.broadcast &&
            left_fragment.partitioning.broadcast->build_port==2 && left_fragment.partitioning.broadcast->probe_port==1,
            "LeftOuter BNLJ changed existing extended non-equi codec/roles");
        for(const auto type:{c::JoinType::Ptr(test::native_rdd::make<c::LeftSemi>()),c::JoinType::Ptr(test::native_rdd::make<c::LeftAnti>())}) for(bool with_condition:{false,true}) {
            std::optional<c::Expression::Ptr> predicate;
            if(with_condition)predicate=condition;
            auto selected=test::native_rdd::make<e::joins::BroadcastNestedLoopJoinExec>(probe_scan,identity,c::BuildRight,type,predicate);
            selected->bind_rdd_backend(backend);
            auto rdd=test::native_rdd::cast<NativeBroadcastJoinPlanningRDD>(selected->execute());rdd->validate();
            const auto output=selected->output(),input=selected->left()->output();
            check(output.size()==input.size() && *selected->output_partitioning()==*selected->left()->output_partitioning(),
                "existence BNLJ lost left-only output/partitioning");
            for(size_t i=0;i<output.size();++i)check(output.at(i)->fast_equals(*input.at(i)),"existence BNLJ changed left metadata");
            const auto fragment=compile_native_rdd_region(*rdd).computation->fragment();
            check(fragment.format_version==34 && fragment.partitioning.scope==NativePartitionScope::PartitionedNestedLoopJoin &&
                fragment.partitioning.keys.empty() && fragment.partitioning.broadcast &&
                fragment.partitioning.broadcast->build_port==2 && fragment.partitioning.broadcast->probe_port==1 &&
                fragment.output_schema.size()==input.size(),"existence BNLJ changed codec/roles or leaked right output");
            auto unsupported=test::native_rdd::make<e::joins::BroadcastNestedLoopJoinExec>(identity,probe_scan,c::BuildLeft,type,condition);
            unsupported->bind_rdd_backend(backend);rejects([&]{unsupported->execute();},"BuildRight");
        }
        auto right_identity=test::native_rdd::make<e::exchange::BroadcastExchangeExec>(test::native_rdd::make<c::IdentityBroadcastMode>(),probe_scan);
        auto right_loop=test::native_rdd::make<e::joins::BroadcastNestedLoopJoinExec>(right_identity,build_scan,c::BuildLeft,
            test::native_rdd::make<c::RightOuter>(),condition);
        right_loop->bind_rdd_backend(backend);
        auto right_loop_rdd=test::native_rdd::cast<NativeBroadcastJoinPlanningRDD>(right_loop->execute());right_loop_rdd->validate();
        check(right_loop_rdd->build_left() && right_loop_rdd->logical_input(false)==right_loop_rdd->build() &&
            right_loop_rdd->logical_input(true)==right_loop_rdd->stream() && right_loop_rdd->dependencies()->size()==1 &&
            *right_loop_rdd->partitions()==*right_loop_rdd->stream()->partitions(),"RightOuter BNLJ lost right streamed dependency");
        check(right_loop_rdd->declaration().parent()==right_loop_rdd->build()->native_core(),"RightOuter BNLJ lost left build declaration");
        const auto right_loop_output=right_loop->output(),right_loop_lhs=probe_scan->output(),right_loop_rhs=build_scan->output();
        check(*right_loop->output_partitioning()==*build_scan->output_partitioning(),"RightOuter BNLJ lost right partitioning");
        for(size_t i=0;i<right_loop_lhs.size();++i)check(right_loop_output.at(i)->fast_equals(*right_loop_lhs.at(i)->with_nullability(true)),
            "RightOuter BNLJ lost left NULL extension");
        for(size_t i=0;i<right_loop_rhs.size();++i)check(right_loop_output.at(right_loop_lhs.size()+i)->fast_equals(*right_loop_rhs.at(i)),
            "RightOuter BNLJ changed right metadata");
        const auto right_loop_fragment=compile_native_rdd_region(*right_loop_rdd).computation->fragment();
        check(right_loop_fragment.format_version==34 && right_loop_fragment.partitioning.scope==NativePartitionScope::PartitionedNestedLoopJoin &&
            right_loop_fragment.partitioning.keys.empty() && right_loop_fragment.partitioning.broadcast &&
            *right_loop_fragment.partitioning.broadcast==NativeBroadcastJoin{1,2},"RightOuter BNLJ lost existing codec/left build/right probe");
        auto wrong_right_mode=test::native_rdd::make<e::joins::BroadcastNestedLoopJoinExec>(left_exchange,build_scan,c::BuildLeft,
            test::native_rdd::make<c::RightOuter>(),condition);
        wrong_right_mode->bind_rdd_backend(backend);rejects([&]{wrong_right_mode->execute();},"Join/mode/children");
        rejects([&]{backend->broadcast_nested_loop_join(right_loop,right_loop_rdd->stream(),identity->execute_broadcast_value());},"native broadcast declaration changed its actual build");
        auto outer_build_left=test::native_rdd::make<e::joins::BroadcastNestedLoopJoinExec>(identity,probe_scan,c::BuildLeft,
            test::native_rdd::make<c::LeftOuter>(),condition);
        outer_build_left->bind_rdd_backend(backend);rejects([&]{outer_build_left->execute();},"BuildRight");
        for(const auto type:{c::JoinType::Ptr(test::native_rdd::make<c::RightOuter>())}) {
            auto unsupported=test::native_rdd::make<e::joins::BroadcastNestedLoopJoinExec>(probe_scan,identity,c::BuildRight,type,condition);
            unsupported->bind_rdd_backend(backend);rejects([&]{unsupported->execute();},"requires Inner either build side");
        }
        auto inner_loop_left=test::native_rdd::make<e::joins::BroadcastNestedLoopJoinExec>(right_identity,build_scan,c::BuildLeft,
            test::native_rdd::make<c::Inner>(),condition);
        inner_loop_left->bind_rdd_backend(backend);
        auto inner_loop_rdd=test::native_rdd::cast<NativeBroadcastJoinPlanningRDD>(inner_loop_left->execute());inner_loop_rdd->validate();
        check(inner_loop_rdd->sides().build_index==0 && inner_loop_rdd->sides().stream_index==1 &&
            inner_loop_rdd->dependencies()->size()==1 && inner_loop_rdd->dependencies()->front()->rdd_node()==inner_loop_rdd->stream()->native_core() &&
            *inner_loop_rdd->partitions()==*inner_loop_rdd->stream()->partitions(),"Inner BuildLeft BNLJ lost right streamed domain");
        const auto inner_loop_output=inner_loop_left->output();
        for(size_t i=0;i<inner_expected.size();++i)check(inner_loop_output.at(i)->fast_equals(*inner_expected.at(i)),"Inner BuildLeft BNLJ changed logical output metadata");
        const auto inner_loop_fragment=compile_native_rdd_region(*inner_loop_rdd).computation->fragment();
        check(inner_loop_fragment.format_version==64 && inner_loop_fragment.partitioning.scope==NativePartitionScope::PartitionedNestedLoopJoin &&
            inner_loop_fragment.partitioning.broadcast && *inner_loop_fragment.partitioning.broadcast==NativeBroadcastJoin{1,2},
            "Inner BuildLeft BNLJ lost existing format64 and build/probe roles");
        auto inner_wrong_mode=test::native_rdd::make<e::joins::BroadcastNestedLoopJoinExec>(left_exchange,build_scan,c::BuildLeft,
            test::native_rdd::make<c::Inner>(),condition);
        inner_wrong_mode->bind_rdd_backend(backend);rejects([&]{inner_wrong_mode->execute();},"Join/mode/children");
        auto inner_wrong_hash=test::native_rdd::make<e::joins::BroadcastHashJoinExec>(bhj->left_keys(),bhj->right_keys(),
            bhj->join_type(),c::BuildLeft,std::nullopt,right_identity,build_scan);
        inner_wrong_hash->bind_rdd_backend(backend);rejects([&]{inner_wrong_hash->execute();},"Join/mode/children");
        rejects([&]{backend->broadcast_nested_loop_join(inner_loop_left,inner_loop_rdd->stream(),identity->execute_broadcast_value());},"native broadcast declaration changed its actual build");
        auto full_loop_left=test::native_rdd::make<e::joins::BroadcastNestedLoopJoinExec>(right_identity,build_scan,c::BuildLeft,
            test::native_rdd::make<c::FullOuter>(),condition);
        for(const auto full:{e::SparkPlan::Ptr(full_loop_left),e::SparkPlan::Ptr(
            test::native_rdd::make<e::joins::BroadcastNestedLoopJoinExec>(probe_scan,identity,c::BuildRight,
                test::native_rdd::make<c::FullOuter>(),condition))}) {
            full->bind_rdd_backend(backend);
            auto result=test::native_rdd::cast<NativeUnionPlanningRDD>(full->execute());
            check(result && result->parents().size()==2,"Full BNLJ must lower business and unmatched-build branches");
            const auto original=full->output(),actual=result->region()->output();
            check(actual.size()==original.size(),"Full BNLJ Union changed width");
            for(size_t i=0;i<original.size();++i)check(actual.at(i)->fast_equals(*original.at(i)) && actual.at(i)->nullable(),
                "Full BNLJ changed logical column order/identity/NULL extension");
        }
        auto core=test::native_rdd::export_core<NativeJoinRDD>(join);
        native_actions.push_back([core,services] {
            const auto compiled_count=services->compilations;
            auto context=std::make_shared<Context>();
            const auto parts=core->partitions();
            check(parts && parts->size()==2,"exported Join lost its actual reducer domain");
            rejects([&]{core->compute(*parts->at(0),*context);},"actual local Shuffle IO");
            check(services->compilations==compiled_count,"Join Task entered planning compilation");
    });
    auto execution=plan->clone();execution->bind_rdd_backend(backend);
    check(bool(test::native_rdd::cast<NativeJoinPlanningRDD>(execution->execute())),"SHJ doExecute did not delegate to actual zip RDD backend");
    weak_join=join->typed_core();weak_narrow=narrow->typed_core();
    });
    for(auto &action:native_actions)action();
    native_actions.clear();
    heap.collect();heap.close();
    check(weak_join.expired() && weak_narrow.expired(),"typed region selection/compiled bytes introduced an RDD ownership cycle");
}

}

static int run_contract() {
    try {
        auto binding = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        Directory fixture;const auto &directory=fixture.path;
        DuckDBExecutor writer((directory/"writer").string());
        auto a = directory/"a.parquet", b = directory/"b.parquet";
        writer.query("COPY (SELECT 1::BIGINT key, NULL::VARCHAR value) TO " + sql_string(a.string()) + " (FORMAT PARQUET)");
        writer.query("COPY (SELECT 2::BIGINT key, 'b'::VARCHAR value) TO " + sql_string(b.string()) + " (FORMAT PARQUET)");
        exercise(discover_parquet_table({a,b}));
        std::cout << "native Join zip RDD and typed native region cutoff contracts passed\n"; return 0;
    } catch (const std::exception &error) {
        ADD_FAILURE() << error.what() << '\n'; return 1;
    }
    return 0;
}

TEST(NativeJoinRdd, FixedInputJoinAndNativeCutoff) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
