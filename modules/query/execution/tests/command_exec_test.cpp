#include "lemo/catalyst/plans/logical/catalog_relation_descriptions.hpp"
#include "lemo/execution/command/alter_view_schema_binding_command.hpp"
#include "lemo/catalyst/plans/logical/v2_describe_commands.hpp"
#include "lemo/catalyst/plans/logical/v2_catalog_commands.hpp"
#include "lemo/catalyst/plans/logical/create_index.hpp"
#include "gtest_runner.hpp"
#include "lemo/catalyst/plans/logical/v2_commands.hpp"
#include "lemo/catalyst/plans/logical/set_variable.hpp"
#include "lemo/execution/sql_execution_rdd.hpp"
#include "lemo/execution/command/catalog_control_descriptions.hpp"
#include "lemo/execution/command/database_descriptions.hpp"
#include "lemo/execution/command/create_view_command.hpp"
#include "lemo/execution/command/resolve_view_commands.hpp"
#include "lemo/execution/command/create_sql_function_command.hpp"
#include "lemo/catalyst/plans/logical/v2_function_commands.hpp"
#include "lemo/catalyst/catalog/functions/v1_function.hpp"
#include "lemo/execution/command/legacy_function_descriptions.hpp"
#include "lemo/catalyst/plans/logical/resolved_function_plans.hpp"
#include "lemo/execution/hive/hive_table_scan_exec.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/execution/datasources/v2/data_source_v2_strategy.hpp"
#include "lemo/execution/command/table_listing_descriptions.hpp"
#include "lemo/execution/command/legacy_table_metadata_descriptions.hpp"
#include "lemo/execution/command/table_descriptions.hpp"
#include "lemo/catalyst/plans/logical/v2_show_commands.hpp"
#include "lemo/catalyst/plans/logical/v2_control_commands.hpp"
// Spark 4.0.1 commands.scala/DataWritingCommand.scala/V2CommandExec.scala.
// QueryExecutionSuite SPARK-35378 and SPARK-44145 supply eager/result boundaries.
#include "lemo/execution/command/executed_command_exec.hpp"
#include "lemo/execution/command/data_writing_command_exec.hpp"
#include "lemo/execution/command/explain_command.hpp"
#include "lemo/execution/command/external_command_executor.hpp"
#include "lemo/cli/native_command_string_result.hpp"
#include "lemo/catalyst/plans/logical/executable_during_analysis.hpp"
#include "lemo/catalyst/analysis/parameters.hpp"
#include "lemo/common/cancelled.hpp"
#include "lemo/execution/datasources/v2/v2_command_exec.hpp"
#include "lemo/execution/adaptive/insert_adaptive_spark_plan.hpp"
#include "lemo/execution/sample_exec.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/execution/columnar.hpp"
#include "lemo/execution/debug/debug_metric_lease.hpp"
#include "lemo/execution/debug/debug_column_metrics.hpp"
#include "lemo/execution/debug/debug_exec.hpp"
#include "lemo/execution/data_source_scan_exec.hpp"
#include "lemo/execution/file_source_scan_exec.hpp"
#include "lemo/execution/command/v2/create_variable_exec.hpp"
#include "lemo/execution/command/v2/set_variable_exec.hpp"
#include "lemo/execution/command/v2/drop_variable_exec.hpp"
#include "lemo/execution/datasources/v2/append_data_exec_v1.hpp"
#include "lemo/execution/datasources/v2/overwrite_by_expression_exec_v1.hpp"
#include "lemo/catalyst/connector/metric/custom_metric.hpp"
#include "lemo/catalyst/connector/metric/custom_task_metric.hpp"
#include "lemo/catalyst/connector/write/physical_write_info_impl.hpp"
#include "lemo/catalyst/connector/write/batch_write.hpp"
#include "lemo/catalyst/catalog/byte_array.hpp"
#include "lemo/catalyst/connector/write/data_writer_factory.hpp"
#include "lemo/execution/datasources/v2/stream_writer_commit_progress.hpp"
#include "lemo/execution/datasources/v2/data_writing_spark_task_result.hpp"
#include "lemo/execution/datasources/v2/data_writing_spark_task.hpp"
#include "lemo/execution/datasources/v2/v2_table_write_exec.hpp"
#include "lemo/execution/datasources/v2/v2_existing_table_write_exec.hpp"
#include "lemo/execution/datasources/v2/existing_table_write_execs.hpp"
#include "lemo/catalyst/plans/logical/v2_write_commands.hpp"
#include "lemo/catalyst/plans/logical/v2_create_table_commands.hpp"
#include "lemo/catalyst/plans/logical/v2_alter_table_commands.hpp"
#include "lemo/catalyst/plans/logical/v2_column_commands.hpp"
#include "lemo/catalyst/plans/logical/v2_column_identity_commands.hpp"
#include "lemo/catalyst/analysis/unresolved_catalog_relations.hpp"
#include "lemo/catalyst/plans/logical/v2_create_table_as_select.hpp"
#include "lemo/catalyst/plans/logical/v2_partition_commands.hpp"
#include "lemo/execution/datasources/v2/partition_execs.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/execution/whole_stage_codegen_exec.hpp"
#include <limits>
#include "lemo/cli/native_subquery_result.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/native_planning/runtime.hpp"
#include "lemo/rdd/native_spark_context.hpp"
#include "lemo/execution/empty_relation_exec.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "../../catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/execution/datasources/v2/describe_table_exec.hpp"
#include "lemo/execution/datasources/v2/show_columns_exec.hpp"
#include "lemo/execution/datasources/v2/show_create_table_exec.hpp"
#include "lemo/execution/datasources/v2/show_functions_exec.hpp"
#include "lemo/execution/datasources/v2/show_namespaces_exec.hpp"
#include "lemo/execution/datasources/v2/show_tables_exec.hpp"
#include "lemo/execution/datasources/v2/show_tables_extended_exec.hpp"
#include "lemo/execution/datasources/v2/describe_column_exec.hpp"
#include "lemo/execution/datasources/v2/show_table_properties_exec.hpp"
#include "lemo/execution/datasources/v2/drop_namespace_exec.hpp"
#include "lemo/catalyst/catalog/namespace_change.hpp"
#include "lemo/execution/datasources/v2/alter_namespace_set_properties_exec.hpp"
#include "lemo/execution/datasources/v2/create_namespace_exec.hpp"
#include "lemo/execution/datasources/v2/describe_namespace_exec.hpp"
#include "lemo/execution/datasources/v2/refresh_table_exec.hpp"
#include "lemo/execution/datasources/v2/drop_table_exec.hpp"
#include "lemo/execution/datasources/v2/truncate_table_exec.hpp"
#include "lemo/execution/datasources/v2/set_catalog_and_namespace_exec.hpp"
#include "lemo/execution/datasources/v2/drop_index_exec.hpp"
#include "lemo/execution/datasources/v2/create_index_exec.hpp"
#include "lemo/execution/datasources/v2/delete_from_table_exec.hpp"
#include "lemo/execution/datasources/v2/rename_table_exec.hpp"
#include "lemo/execution/datasources/v2/alter_table_exec.hpp"
#include "lemo/execution/datasources/v2/create_table_exec.hpp"
#include "lemo/execution/datasources/v2/replace_table_exec.hpp"
#include "lemo/execution/datasources/v2/atomic_replace_table_exec.hpp"
#include "lemo/execution/datasources/v2/create_table_as_select_exec.hpp"
#include "lemo/execution/datasources/v2/atomic_create_table_as_select_exec.hpp"
#include "lemo/execution/datasources/v2/replace_table_as_select_exec.hpp"
#include "lemo/execution/datasources/v2/atomic_replace_table_as_select_exec.hpp"
#include "lemo/catalyst/current_user_context.hpp"
#include "lemo/catalyst/connector/expressions/filter/always_true.hpp"
#include "lemo/catalyst/connector/expressions/filter/always_false.hpp"
#include "lemo/catalyst/plans/plan_schema.hpp"
#include "lemo/rdd/thread_context.hpp"
#include <filesystem>
#include <type_traits>
#include <utility>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <unistd.h>
namespace {
namespace c=lemo::catalyst;
namespace e=lemo::execution;
namespace cmd=e::command;
namespace d=duckdb;
namespace fs=std::filesystem;
template<class T> using Borrow=e::PlanningBorrow<const T>;
template<class T,class...Args> Borrow<T> make(Args&&...args) {
    auto access=e::CurrentAccess::get();return c::NodeFactory<T>::make(access,std::forward<Args>(args)...);
}
template<class T, class U> Borrow<T> cast(const e::PlanningBorrow<U> &value) {
    return e::CurrentAccess::get().cast<const T>(value);
}
class CatalogAnalyzer final : public c::Analyzer {
    friend struct c::NodeFactory<CatalogAnalyzer>;
    using GCArgs = BaseGCArgs;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Borrow<c::CatalogManager> manager) {
        return prepare_base(access, manager);
    }
public:
    CatalogAnalyzer(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Analyzer(access, std::move(args)) {}
    bool is_view(const std::vector<std::string> &) const override { return false; }
};
void check(bool ok,const char *message) {if(!ok)throw std::runtime_error(message);}
template<class Error,class F> void rejects(F action) {
    try {action();} catch(const Error &) {return;}throw std::runtime_error("command accepted invalid operation");
}
lemo::util::CallSite command_call_site() {return {"command fixture","command fixture source"};}
e::CollectedPlanResult::Ptr collect(const lemo::NativePlanningConnection &connection,const std::string &sql) {
    auto result=connection.get()->Query(sql);check(!result->HasError(),"native command fixture query failed");
    std::vector<d::unique_ptr<d::DataChunk>> owned;std::vector<std::reference_wrapper<d::DataChunk>> chunks;
    while(auto batch=result->Fetch())owned.push_back(std::move(batch));
    for(auto &batch:owned)chunks.emplace_back(*batch);
    return lemo::collected_native_subquery_result(std::make_shared<lemo::NativeLocalRelationData>(connection,result->GetTypes(),chunks));
}
class ViewCommandFixture final : public cmd::ViewCommandHost {
    struct GCArgs {};
    friend struct c::NodeFactory<ViewCommandFixture>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    ViewCommandFixture(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : ViewCommandHost(access) {}
    void create_view(const cmd::CreateViewCommand &command) const override {
        check(command.is_analyzed() && command.plan()->resolved(), "view host receives the analyzed CREATE definition");
        ++creates;
        if (creates == 1) throw std::domain_error("view publication failed");
    }
    void alter_view_as(const cmd::AlterViewAsCommand &command) const override {
        check(command.is_analyzed() && command.query()->resolved(), "view host receives the analyzed ALTER definition");
        if (command.name().catalog)
            check_cyclic_view_reference(command.query(), command.name());
        ++alters;
    }
    mutable int creates = 0;
    mutable int alters = 0;
};
class Session final:public e::QueryExecutionSession {
    using GCArgs=std::tuple<c::QualifiedNative<c::NativeSQLConfLease>,cppgc::Member<const e::SparkPlanRDDBackend>,
        cppgc::Member<const cmd::ViewCommandHost>, cppgc::Member<const c::Analyzer>,
        cppgc::Member<const cmd::CommandStringResultRuntime>, cppgc::Member<const e::CacheManagerHost>>;
    friend struct c::NodeFactory<Session>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Borrow<e::SparkPlanRDDBackend> backend,
            Borrow<cmd::ViewCommandHost> view_host = {}, Borrow<c::Analyzer> analyzer = {},
            Borrow<cmd::CommandStringResultRuntime> string_result = {}, Borrow<e::CacheManagerHost> cache_host = {}) {
        return {c::qualify_native(c::NativeSQLConfLease::create()), access.member(backend), access.member(view_host),
            access.member(analyzer), access.member(string_result), access.member(cache_host)};
    }
public:
    Session(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:QueryExecutionSession(access),fields_(std::move(args)){}
    std::shared_ptr<const lemo::sql::internal::SQLConf> sql_conf()const override{return fields_.get<0>().get().get();}
    e::QueryExecution::Ptr execute_plan(LogicalPtr logical,e::CommandExecutionMode mode)const override{
        ++execute_plan_calls;last_mode=mode;observed_plan_=e::CurrentAccess::get().member(logical);
        return QueryExecutionSession::execute_plan(logical,mode);
    }
    std::shared_ptr<lemo::SparkContext> spark_context() const override {
        ++spark_context_calls; if (fail_context) throw std::runtime_error("fixture SparkContext failure");
        return QueryExecutionSession::spark_context();
    }
    mutable int spark_context_calls = 0; mutable bool fail_context = false;
    mutable int execute_plan_calls=0;mutable e::CommandExecutionMode last_mode=e::CommandExecutionMode::All;
    LogicalPtr observed_plan()const{return e::CurrentAccess::get().local(observed_plan_);}
    Borrow<e::SparkPlanRDDBackend> native_rdd_backend()const override{return e::CurrentAccess::get().local(fields_.get<1>());}
    Borrow<cmd::ViewCommandHost> view_command_host() const override { return e::CurrentAccess::get().local(fields_.get<2>()); }
    Borrow<cmd::CommandStringResultRuntime> command_string_result_runtime() const override {
        return e::CurrentAccess::get().local(fields_.get<4>());
    }
    Borrow<e::CacheManagerHost> cache_manager_host() const override {
        return e::CurrentAccess::get().local(fields_.get<5>());
    }
    struct Scope final:ActiveScope {
        explicit Scope(std::shared_ptr<lemo::sql::internal::SQLConf> conf):scope(std::move(conf)){}
        lemo::sql::internal::SQLConf::ExistingScope scope;
    };
    std::unique_ptr<ActiveScope> activate()const override{return std::make_unique<Scope>(fields_.get<0>().get().get());}
    Borrow<c::Analyzer> analyzer() const override {
        const auto analyzer = e::CurrentAccess::get().local(fields_.get<3>());
        if (!analyzer) throw std::logic_error("command run does not enter Analyzer");
        return analyzer;
    }
    Borrow<c::Optimizer> optimizer()const override{throw std::logic_error("command run does not enter Optimizer");}
    Borrow<e::SparkPlanner> planner()const override{throw std::logic_error("command fixture has no relation planning");}
    LogicalRules plan_normalization_rules()const override{return {};}
    LogicalPtr use_cached_data(LogicalPtr p)const override{return p;}
    bool unsupported_operation_check_enabled()const override{return false;}
    void check_for_batch(LogicalPtr)const override{}
    void analysis_error(e::QueryExecution::Ptr,c::PlanningFailure::Ptr)const override{throw std::logic_error("no fixture analysis");}
    void Trace(cppgc::Visitor *v)const override{QueryExecutionSession::Trace(v);fields_.Trace(v);v->Trace(observed_plan_);}
private:
    c::PlanningFields<c::QualifiedNative<c::NativeSQLConfLease>,cppgc::Member<const e::SparkPlanRDDBackend>,
        cppgc::Member<const cmd::ViewCommandHost>, cppgc::Member<const c::Analyzer>,
        cppgc::Member<const cmd::CommandStringResultRuntime>, cppgc::Member<const e::CacheManagerHost>> fields_;
    mutable cppgc::Member<const c::LogicalPlan> observed_plan_;
};
class State final:public e::PlanningHeapObject {
    using GCArgs=std::tuple<cppgc::Member<const e::CollectedPlanResult>,std::vector<cppgc::Member<const c::Attribute>>>;
    friend struct c::NodeFactory<State>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,e::CollectedPlanResult::Ptr rows) {
        std::vector<cppgc::Member<const c::Attribute>> output;
        for(size_t i=0;i<rows->types().size();++i)output.push_back(access.member(make<c::AttributeReference>("value",rows->types()[i])));
        return {access.member(rows),std::move(output)};
    }
public:
    State(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args)){}
    e::SparkPlan::Attributes output()const {auto access=e::CurrentAccess::get();return c::FieldRead<std::vector<cppgc::Member<const c::Attribute>>>::read(access,fields_.get<1>());}
    e::CollectedPlanResult::Ptr run(e::QueryExecutionSession::Ptr session,e::SparkPlan::Ptr child={})const {
        ++calls;check(session->sql_conf()==lemo::sql::internal::SQLConf::get(),"command requires its actual query Session scope");
        if(failures>0){--failures;throw std::runtime_error("actual command run failure");}
        observed_child_=e::CurrentAccess::get().member(child);return e::CurrentAccess::get().local(fields_.get<0>());
    }
    void result(e::CollectedPlanResult::Ptr rows)const{fields_.get<0>()=e::CurrentAccess::get().member(rows);}
    e::SparkPlan::Ptr observed_child()const{return e::CurrentAccess::get().local(observed_child_);}
    mutable int calls=0,failures=0;
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);fields_.Trace(v);v->Trace(observed_child_);}
private:
    mutable c::PlanningFields<cppgc::Member<const e::CollectedPlanResult>,std::vector<cppgc::Member<const c::Attribute>>> fields_;
    mutable cppgc::Member<const e::SparkPlan> observed_child_;
};
class Run final:public cmd::LeafRunnableCommand {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;cppgc::Member<const State> state;};
    friend struct c::NodeFactory<Run>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Borrow<State> state){return {capture_origin(),prepare_children(access,{}),access.member(state)};}
public:
    Run(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafRunnableCommand(access,std::move(args.origin),std::move(args.children)),state_(args.state){}
    Borrow<State> state()const{return e::CurrentAccess::get().local(state_);}
    Attributes output()const override{return state()->output();}
    e::CollectedPlanResult::Ptr run(e::QueryExecutionSession::Ptr session)const override{return state()->run(session);}
    std::string node_name()const override{return "FixtureCommand";}
    std::string arg_string(int32_t)const override{return "fixture-args";}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
    void Trace(cppgc::Visitor *v)const override{LeafRunnableCommand::Trace(v);v->Trace(state_);}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.empty(),"leaf command arity");return make<Run>(state());}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"command has no expressions");return copy_with_children({});}
    bool same_parameters(const c::LogicalPlan &other)const override{return state()==static_cast<const Run&>(other).state();}
    size_t parameter_hash()const override{return std::hash<const void*>{}(&*state());}
private:cppgc::Member<const State> state_;
};
class UnaryRun final:public cmd::UnaryRunnableCommand {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;cppgc::Member<const State> state;};
    friend struct c::NodeFactory<UnaryRun>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Borrow<State> state,c::LogicalPlan::Ptr child){return {capture_origin(),prepare_children(access,{child}),access.member(state)};}
public:
    UnaryRun(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:UnaryRunnableCommand(access,std::move(args.origin),std::move(args.children)),state_(args.state){}
    Borrow<State> state()const{return e::CurrentAccess::get().local(state_);}
    Attributes output()const override{return state()->output();}
    e::CollectedPlanResult::Ptr run(e::QueryExecutionSession::Ptr session)const override{return state()->run(session);}
    std::string node_name()const override{return "FixtureUnaryCommand";}
    std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
    void Trace(cppgc::Visitor *v)const override{UnaryRunnableCommand::Trace(v);v->Trace(state_);}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.size()==1,"unary command arity");return make<UnaryRun>(state(),children[0]);}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"command has no expressions");return copy_with_children({child()});}
    bool same_parameters(const c::LogicalPlan &other)const override{return state()==static_cast<const UnaryRun&>(other).state();}
    size_t parameter_hash()const override{return std::hash<const void*>{}(&*state());}
private:cppgc::Member<const State> state_;
};
class Write final:public cmd::DataWritingCommand {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;cppgc::Member<const State> state;};
    friend struct c::NodeFactory<Write>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Borrow<State> state,c::LogicalPlan::Ptr query){return {capture_origin(),prepare_children(access,{query}),access.member(state)};}
public:
    Write(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:DataWritingCommand(access,std::move(args.origin),std::move(args.children)),state_(args.state){}
    Borrow<State> state()const{return e::CurrentAccess::get().local(state_);}
    Attributes output()const override{return state()->output();}
    std::vector<std::string> output_column_names()const override{return {"renamed"};}
    e::CollectedPlanResult::Ptr run(e::QueryExecutionSession::Ptr session,e::SparkPlan::Ptr child)const override{return state()->run(session,child);}
    std::string node_name()const override{return "FixtureWrite";}
    std::string arg_string(int32_t)const override{return "write-args";}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
    void Trace(cppgc::Visitor *v)const override{DataWritingCommand::Trace(v);v->Trace(state_);}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.size()==1,"write command arity");return make<Write>(state(),children[0]);}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"write command has no expressions");return copy_with_children({child()});}
    bool same_parameters(const c::LogicalPlan &other)const override{return state()==static_cast<const Write&>(other).state();}
    size_t parameter_hash()const override{return std::hash<const void*>{}(&*state());}
private:cppgc::Member<const State> state_;
};
class V2 final:public e::datasources::v2::LeafV2CommandExec {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;PreparedSession session;cppgc::Member<const State> state;};
    friend struct c::NodeFactory<V2>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Borrow<State> state,e::QueryExecutionSession::Ptr session){return {capture_origin(),prepare_children(access,{}),prepare_session(access,session),access.member(state)};}
public:
    V2(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafV2CommandExec(access,std::move(args.children),std::move(args.origin),args.session),state_(args.state){}
    Borrow<State> state()const{return e::CurrentAccess::get().local(state_);}
    Attributes output()const override{return state()->output();}
    std::string node_name()const override{return "FixtureV2";}
    std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
    e::CollectedPlanResult::Ptr adapt_row(e::CollectedPlanResult::Ptr row)const{return to_catalyst_row(row);}
    void Trace(cppgc::Visitor *v)const override{LeafV2CommandExec::Trace(v);v->Trace(state_);}
protected:
    e::CollectedPlanResult::Ptr run()const override{return state()->run(session());}
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.empty(),"V2 command arity");return make<V2>(state(),session());}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"V2 has no expressions");return copy_with_children({});}
    bool same_parameters(const e::SparkPlan &other)const override{return state()==static_cast<const V2&>(other).state();}
    size_t parameter_hash()const override{return std::hash<const void*>{}(&*state());}
private:cppgc::Member<const State> state_;
};
class Staged final:public c::LeafLike<c::ExecutableDuringAnalysis> {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;cppgc::Member<const c::LogicalPlan> plan;};
    friend struct c::NodeFactory<Staged>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,c::LogicalPlan::Ptr plan){return {capture_origin(),prepare_children(access,{}),access.member(plan)};}
public:
    Staged(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafLike(access,std::move(args.origin),std::move(args.children)),plan_(args.plan){}
    c::LogicalPlan::Ptr staged()const{return e::CurrentAccess::get().local(plan_);}
    c::LogicalPlan::Ptr stage_for_explain()const override{++calls;return staged();}
    mutable int calls=0;
    Attributes output()const override{return staged()->output();}
    std::string node_name()const override{return "StageForExplain";}
    std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
    void Trace(cppgc::Visitor *v)const override{LeafLike::Trace(v);v->Trace(plan_);}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.empty(),"staged node is leaf");return make<Staged>(staged());}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"staged node has no expressions");return copy_with_children({});}
    bool same_parameters(const c::LogicalPlan &other)const override{return staged()->fast_equals(*static_cast<const Staged&>(other).staged());}
    size_t parameter_hash()const override{return staged()->hash_code();}
private:cppgc::Member<const c::LogicalPlan> plan_;
};
class Formatter final:public cmd::ExplainFormatter {
    using GCArgs=std::tuple<>;friend struct c::NodeFactory<Formatter>;static GCArgs prepare(e::PlanningOwnerAccess &){return {};}
public:
    Formatter(e::PlanningOwnerAccess &access,GCArgs&&)noexcept:ExplainFormatter(access){}
    mutable int calls=0;mutable bool fail=false,cancel=false;
    std::string explain(e::QueryExecution::Ptr query,e::ExplainMode mode)const override{
        ++calls;check(query&&query->command_execution_mode()==e::CommandExecutionMode::Skip&&mode==e::ExplainMode::Extended,"Explain formatter receives actual SKIP query and mode");
        if(cancel)throw lemo::Cancelled();if(fail)throw std::runtime_error("format failure\nsecond line");
        return query->logical()->tree_string();
    }
};
class Runner final:public cmd::ExternalCommandRunner {
    using GCArgs=std::tuple<>;friend struct c::NodeFactory<Runner>;static GCArgs prepare(e::PlanningOwnerAccess &){return {};}
public:
    Runner(e::PlanningOwnerAccess &access,GCArgs&&)noexcept:ExternalCommandRunner(access){}
    mutable int calls=0;
    std::vector<std::string> execute_command(const std::string &command,const c::CaseInsensitiveStringMap &options)const override{
        ++calls;check(command=="external"&&options.get("format")=="test","external runner receives exact command and case-insensitive options");return {"one","two"};
    }
};
class Registry final:public cmd::ExternalCommandRunnerRegistry {
    using GCArgs=std::tuple<cppgc::Member<const Runner>>;friend struct c::NodeFactory<Registry>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Borrow<Runner> runner){return {access.member(runner)};}
public:
    Registry(e::PlanningOwnerAccess &access,GCArgs&&args)noexcept:ExternalCommandRunnerRegistry(access),runner_(std::get<0>(args)){}
    cmd::ExternalCommandRunner::Ptr lookup(const std::string &name,const lemo::sql::internal::SQLConf &)const override{
        return name=="actual"?e::CurrentAccess::get().local(runner_):Borrow<Runner>{};
    }
    void Trace(cppgc::Visitor *v)const override{ExternalCommandRunnerRegistry::Trace(v);v->Trace(runner_);}
private:cppgc::Member<const Runner> runner_;
};
void text_commands(Borrow<Session> session,const lemo::NativePlanningConnection &connection){
    auto text=make<lemo::NativeCommandStringResultRuntime>(connection);auto formatter=make<Formatter>();
    auto leaf=make<c::OneRowRelation>();auto staged=make<Staged>(leaf);
    auto explain=make<cmd::ExplainCommand>(staged,e::ExplainMode::Extended,text,formatter);
    auto result=explain->run(session);
    check(result->row_count()==1&&session->last_mode==e::CommandExecutionMode::Skip&&session->observed_plan()==leaf&&staged->calls==1,
        "Explain stages ExecutableDuringAnalysis and uses actual executePlan(SKIP), without running its supervised command");
    auto transformed=explain->with_transformed_supervised_plan([&](const c::LogicalPlan::Ptr &){return leaf;});
    auto access=e::CurrentAccess::get();auto copied=access.cast<const cmd::ExplainCommand>(transformed);
    check(copied&&copied->logical_plan()==leaf&&copied->children().empty(),"Explain preserves supervising-leaf transform role");
    auto parameterized=make<c::NameParameterizedQuery>(copied,std::vector<std::string>{"p"},c::Expression::Children{make<c::Literal>(d::Value::INTEGER(3))});
    auto moved=access.cast<const cmd::ExplainCommand>(make<c::MoveParameterizedQueriesDown>()->apply(parameterized));
    check(moved&&access.cast<const c::NameParameterizedQuery>(moved->logical_plan()),"existing parameter consumer recognizes composable Explain supervising role");
    formatter->fail=true;check(explain->run(session)->row_count()==3,"Explain returns original planning failure split into diagnostic rows");formatter->fail=false;
    formatter->cancel=true;rejects<lemo::Cancelled>([&]{explain->run(session);});formatter->cancel=false;
    check(e::explain_mode_from_string("ExTeNdEd")==e::ExplainMode::Extended,"ExplainMode preserves source case-insensitive names");
    rejects<std::invalid_argument>([]{e::explain_mode_from_string("unknown");});
    auto runner=make<Runner>();auto registry=make<Registry>(runner);
    auto external=cmd::ExternalCommandExecutor::create(access,session,"actual","external",{{"FORMAT","test"}},text,registry);
    auto exec=make<cmd::ExecutedCommandExec>(external,session);
    check(exec->execute_collect()->row_count()==2&&exec->execute_take(1)->row_count()==1&&runner->calls==1,
        "external command invokes the actual typed plugin once and caches native final rows");
    rejects<c::AnalysisException>([&]{cmd::ExternalCommandExecutor::create(access,session,"missing","external",{},text,registry);});
}
uint64_t count_iterator(const e::CollectedPlanResult::IteratorPtr &rows){uint64_t count=0;while(rows->has_next())count+=rows->next()->size();rows->close();return count;}
void shared_entry_points(e::SparkPlan::Ptr plan,Borrow<State> state,Borrow<e::SparkPlanRDDBackend> backend){
    state->failures=1;rejects<std::runtime_error>([&]{plan->execute_collect();});check(state->calls==1,"first run failed once");
    auto completed=plan->execute_collect();check(completed->row_count()==3&&state->calls==2,"ordinary lazy command result retries failures and caches success");
    check(plan->execute_collect()==completed&&plan->execute_take(1)->row_count()==1&&plan->execute_tail(2)->row_count()==2&&
        plan->execute_take(-1)->row_count()==0&&plan->execute_tail(-1)->row_count()==0&&count_iterator(plan->execute_to_iterator())==3&&state->calls==2,
        "collect/take/tail/iterator share one real completed command result");
    plan->bind_rdd_backend(backend);
    const auto conf = lemo::sql::internal::SQLConf::get();
    auto rdd = e::export_execution_rdd(make<e::SQLPlanningRDD>(plan->execute(), *conf));
    check(rdd->get_num_partitions()==1&&state->calls==2,"command RDD reuses completed result in exactly one partition");
    auto context=std::make_shared<lemo::TaskContextImpl>(1,0,0,1,0,1,nullptr,std::make_shared<lemo::LocalProperties>(),nullptr,nullptr,1);
    uint64_t count=0;auto iterator=rdd->iterator(*rdd->partitions()->at(0),*context);
    while(iterator->has_next())count+=iterator->next()->size();context->mark_task_completed();
    check(count==3&&state->calls==2,"single-partition native RDD consumes exact command rows without rerunning side effects");
}
// Metadata and real completed DuckDB results exercise the public composition
// boundary. These are test fixtures, not additional production PP nodes.
template<class Base> class ComposedV2 final : public e::datasources::v2::V2CommandExecNode<Base> {
    using Shape = e::datasources::v2::V2CommandExecNode<Base>;
    using BaseGC = typename Base::GCBase;
    using PreparedSession = typename Shape::PreparedSession;
    struct GCArgs { BaseGC base; PreparedSession session; cppgc::Member<const State> state; };
    friend struct c::NodeFactory<ComposedV2<Base>>;
public:
    using Ptr = e::SparkPlan::Ptr;
    using Children = e::SparkPlan::Children;
    using Attributes = e::SparkPlan::Attributes;
    using Expressions = e::SparkPlan::Expressions;
    using JsonFields = e::SparkPlan::JsonFields;
private:
    static GCArgs prepare(e::PlanningOwnerAccess &access, Borrow<State> state,
            e::QueryExecutionSession::Ptr session, Children children) {
        auto prepared_session = Shape::prepare_session(access, session);
        if constexpr (std::is_same_v<Base, e::LeafExecNode>) {
            if (!children.empty()) throw std::invalid_argument("composed leaf arity");
            return {Base::prepare_base(access), prepared_session, access.member(state)};
        } else {
            if (children.size() != 1) throw std::invalid_argument("composed unary arity");
            return {Base::prepare_base(access, children[0]), prepared_session, access.member(state)};
        }
    }
public:
    ComposedV2(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, args.session, std::move(args.base)), state_(args.state) {}
    Borrow<State> state() const { return e::CurrentAccess::get().local(state_); }
    Attributes output() const override { return state()->output(); }
    std::string node_name() const override { return "ComposedV2Fixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); visitor->Trace(state_); }
protected:
    e::CollectedPlanResult::Ptr run() const override {
        return state()->run(this->session(), this->children().empty() ? Ptr{} : this->children()[0]);
    }
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        return make<ComposedV2<Base>>(state(), this->session(), std::move(children));
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("composed V2 has no expressions");
        Children children;
        for (auto child : this->children()) children.push_back(child);
        return copy_with_children(std::move(children));
    }
    bool same_parameters(const e::SparkPlan &other) const override {
        return state() == static_cast<const ComposedV2<Base> &>(other).state();
    }
    size_t parameter_hash() const override { return e::CurrentAccess::get().identity_hash(state()); }
private:
    cppgc::Member<const State> state_;
};
void v2_composition_definition(Borrow<Session> session, e::CollectedPlanResult::Ptr rows,
        Borrow<e::SparkPlanRDDBackend> backend) {
    using Role = e::datasources::v2::V2CommandExec;
    using Leaf = ComposedV2<e::LeafExecNode>;
    using Unary = ComposedV2<e::UnaryExecNode>;
    using SourceLeaf = e::datasources::v2::LeafV2CommandExec;
    static_assert(!std::is_base_of_v<e::SparkPlan, Role> && !std::is_convertible_v<const Role *, const e::SparkPlan *>);
    static_assert(!std::is_base_of_v<e::PlanningHeapObject, Role> && std::is_abstract_v<Role>);
    static_assert(!std::is_copy_constructible_v<Role>);
    static_assert(std::is_base_of_v<e::LeafExecNode, Leaf> && std::is_base_of_v<Role, Leaf>);
    static_assert(std::is_base_of_v<e::UnaryExecNode, Unary> && std::is_base_of_v<Role, Unary>);
    static_assert(std::is_convertible_v<const Leaf *, const e::SparkPlan *> && std::is_convertible_v<const Unary *, const e::SparkPlan *>);
    static_assert(std::is_convertible_v<const Leaf *, const e::PlanningHeapObject *> && std::is_convertible_v<const Unary *, const e::PlanningHeapObject *>);
    static_assert(std::is_base_of_v<c::LeafLike<e::SparkPlan>, SourceLeaf> && !std::is_base_of_v<e::LeafExecNode, SourceLeaf>);
    auto access = e::CurrentAccess::get();
    auto leaf_state = make<State>(rows);
    auto leaf = make<Leaf>(leaf_state, session, e::SparkPlan::Children{});
    auto leaf_role = access.cast<const Role>(leaf);
    check(leaf_role && leaf_role->spark_plan() == leaf && access.cast<const e::LeafExecNode>(leaf_role) == leaf,
        "V2 leaf role has the same actual plan and tree family, not another root/wrapper");
    check(leaf->produced_attributes() == leaf->output_set() && leaf_role->produced_attributes() == leaf->output_set(),
        "role and SparkPlan dispatch share source produced attributes");
    shared_entry_points(leaf, leaf_state, backend);
    check(leaf_role->execute_collect() == leaf->execute_collect() && leaf_state->calls == 2,
        "direct role and plan collection share one lazy success cache");
    auto unary_state = make<State>(rows);
    auto unary = make<Unary>(unary_state, session, e::SparkPlan::Children{leaf});
    auto unary_role = access.cast<const Role>(unary);
    check(unary_role && unary_role->spark_plan() == unary && access.cast<const e::UnaryExecNode>(unary_role)->child() == leaf,
        "V2 unary retains its exact executable family, actual child and unique root");
    shared_entry_points(unary, unary_state, backend);
    check(unary_state->observed_child() == leaf && unary_role->execute_collect() == unary->execute_collect(),
        "unary run observes the exact child and direct role reuses the same result");
    auto unbound_state = make<State>(rows);
    auto unbound = make<Leaf>(unbound_state, session, e::SparkPlan::Children{});
    rejects<std::logic_error>([&] { unbound->execute(); });
    check(unbound_state->calls == 1 && unbound->execute_collect() == rows,
        "default V2 doExecute preserves native result-before-backend order and does not lose successful command effects");
    auto other = make<Session>(backend);
    {
        auto active = other->activate_query();
        const auto previous_conf = lemo::sql::internal::SQLConf::get();
        auto clone = access.cast<const Unary>(unary->clone());
        check(clone && clone != unary && clone->session() == session && clone->fast_equals(*unary) &&
            clone->hash_code() == unary->hash_code(), "composition copy preserves source fields and existing explicit Session attachment");
        check(clone->execute_collect() == rows && unary_state->calls == 3,
            "a reconstructed command has a cold result cache, rather than copying completed state");
        check(unary->with_new_children({leaf->clone()}) == unary, "structurally equal child retains source withNewChildren identity");
        auto changed_leaf = make<Leaf>(make<State>(rows), session, e::SparkPlan::Children{});
        auto replacement = access.cast<const Unary>(unary->with_new_children({changed_leaf}));
        check(replacement && replacement != unary && access.cast<const Role>(replacement)->spark_plan() == replacement &&
            replacement->session() == session, "child replacement retains command role and Session on its one new plan");
        check(e::QueryExecutionSession::active_session() == other && lemo::sql::internal::SQLConf::get() == previous_conf,
            "successful command result scope restores the actual caller Session and SQLConf");
        auto failing_state = make<State>(rows);
        auto failing = make<Leaf>(failing_state, session, e::SparkPlan::Children{});
        failing_state->failures = 1;
        rejects<std::runtime_error>([&] { access.cast<const Role>(failing)->execute_collect(); });
        check(e::QueryExecutionSession::active_session() == other && lemo::sql::internal::SQLConf::get() == previous_conf,
            "failed command role result scope restores caller context without publishing success");
        check(failing->execute_collect() == rows && failing_state->calls == 2, "role failure remains retryable through actual plan dispatch");
    }
    {
        // forceApply plus valid logical links makes a missed command role enter
        // the controller factory; throwing there is a counterexample, not a fake
        // successful AQE plan. Both commands must take the source command branch.
        auto aqe_session = make<Session>(backend);
        auto active = aqe_session->activate_query();
        auto conf = lemo::sql::internal::SQLConf::get();
        conf->set_conf_string("spark.sql.adaptive.enabled", "true");
        conf->set_conf_string("spark.sql.adaptive.forceApply", "true");
        auto logical = make<c::LocalRelation>(leaf->output());
        leaf->set_logical_link(logical);
        unary->set_logical_link(logical);
        using Insert = e::adaptive::InsertAdaptiveSparkPlan;
        auto context = make<e::adaptive::AdaptiveExecutionContext>(aqe_session, make<e::QueryExecution>(aqe_session, logical));
        auto factory = Insert::Factory::make(access, std::tuple<>{},
            [](e::PlanningOwnerAccess &, const std::tuple<> &, e::SparkPlan::Ptr,
                    e::adaptive::AdaptiveExecutionContext::Ptr, Insert::Rules, bool)
                    -> Borrow<e::adaptive::AdaptiveSparkPlanExec> {
                throw std::logic_error("V2 command must not enter the adaptive controller factory");
            });
        auto rule = make<Insert>(context, factory);
        check(rule->apply(leaf) == leaf && rule->apply(unary) == unary,
            "actual AQE insertion recognizes executable V2 leaf/unary roles and recurses via the same plan view");
    }
    rejects<std::invalid_argument>([&] { make<Leaf>(leaf_state, e::QueryExecutionSession::Ptr{}, e::SparkPlan::Children{}); });
    rejects<std::invalid_argument>([&] { make<Leaf>(leaf_state, session, e::SparkPlan::Children{leaf}); });
    rejects<std::invalid_argument>([&] { make<Unary>(unary_state, session, e::SparkPlan::Children{}); });
}
class DefinitionTable final : public c::Table {
    using GCArgs = std::tuple<std::string>;
    friend struct c::NodeFactory<DefinitionTable>;
    static GCArgs prepare(e::PlanningOwnerAccess &, std::string name) { return {std::move(name)}; }
public:
    DefinitionTable(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Table(access), fields_(std::move(args)) {}
    std::string name() const override { return fields_.get<0>(); }
    c::PlanSchema schema() const override {
        ++schema_reads;
        return with_key ? c::PlanSchema{{{"key", d::LogicalType::INTEGER, true, {}, {}}}} : c::PlanSchema{};
    }
    std::map<std::string, std::string> properties() const override { ++property_reads; return {}; }
    std::set<c::TableCapability> capabilities() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { Table::Trace(visitor); fields_.Trace(visitor); }
    mutable bool with_key = false;
    mutable int schema_reads = 0;
    mutable int property_reads = 0;
private:
    c::PlanningFields<std::string> fields_;
};
void describe_table_definition(Borrow<Session> session) {
    using Describe = e::datasources::v2::DescribeTableExec;
    auto attribute = make<c::AttributeReference>("description", d::LogicalType::VARCHAR, true);
    auto table = make<DefinitionTable>("definition_table");
    auto plan = make<Describe>(session, e::SparkPlan::Attributes{attribute, attribute}, table, true);
    const auto output = plan->output();
    check(plan->children().empty() && plan->inner_children().empty() && output.size() == 2 &&
        output[0]->expr_id() == attribute->expr_id() && output[1]->expr_id() == attribute->expr_id() &&
        output[0]->nullable() && output[0]->data_type() == d::LogicalType::VARCHAR,
        "DescribeTable is a V2 leaf retaining the declared output slots, type, nullability and identity");
    check(plan->table() == table && plan->is_extended() && plan->session() == session &&
        plan->produced_attributes() == plan->output_set() && plan->references().empty() && plan->expressions().size() == 2,
        "DescribeTable retains its three source parameters and inherited Session/output roles");
    auto access = e::CurrentAccess::get();
    auto copied = access.cast<const Describe>(plan->clone());
    check(copied && copied->table() == table && copied->session() == session && copied->is_extended() &&
        copied->fast_equals(*plan) && copied->hash_code() == plan->hash_code(),
        "DescribeTable copy preserves source fields and borrowed catalog identity");
    auto basic = make<Describe>(session, plan->output(), table, false);
    auto same_name = make<Describe>(session, plan->output(), make<DefinitionTable>("definition_table"), true);
    check(!basic->fast_equals(*plan) && !same_name->fast_equals(*plan),
        "DescribeTable equality includes extended mode and actual table identity rather than display name");
    auto renamed = access.cast<const Describe>(plan->map_expressions([&](const c::Expression::Ptr &) {
        return c::Expression::Ptr(attribute->with_name("renamed"));
    }));
    check(renamed && renamed->output().size() == 2 && renamed->output()[0]->name() == "renamed" &&
        renamed->output()[0]->expr_id() == attribute->expr_id() && renamed->table() == table && renamed->is_extended(),
        "DescribeTable expression rewriting replaces output attributes without losing other parameters");
    bool unsupported = false;
    try { plan->execute_collect(); }
    catch (const std::logic_error &error) {
        unsupported = std::string(error.what()).find("DescribeTableExec execution is not implemented") != std::string::npos;
    }
    check(unsupported && table->schema_reads == 0, "DescribeTable mock does not read schema or fabricate metadata rows");
    rejects<std::invalid_argument>([&] { make<Describe>(session, plan->output(), Borrow<c::Table>{}, false); });
    rejects<std::invalid_argument>([&] { make<Describe>(e::QueryExecutionSession::Ptr{}, plan->output(), table, false); });
}
void describe_column_definition(Borrow<Session> session) {
    using Describe = e::datasources::v2::DescribeColumnExec;
    auto output = make<c::AttributeReference>("description", d::LogicalType::VARCHAR, true);
    auto column = make<c::AttributeReference>("target_column", d::LogicalType::INTEGER, false);
    auto table = make<DefinitionTable>("column_definition_table");
    auto plan = make<Describe>(session, e::SparkPlan::Attributes{output, output}, column, true, table);
    check(plan->children().empty() && plan->output().size() == 2 && plan->output()[0]->expr_id() == output->expr_id() &&
        plan->output()[1]->expr_id() == output->expr_id() && plan->column() == column &&
        plan->column()->data_type() == d::LogicalType::INTEGER && !plan->column()->nullable() &&
        plan->table() == table && plan->is_extended() && plan->session() == session,
        "DescribeColumn retains all four source fields and separates the target from output attributes");
    check(plan->expressions().size() == 3 && plan->references() == c::AttributeSet(column) &&
        plan->produced_attributes() == plan->output_set(),
        "DescribeColumn includes the target in expressions without marking it as a produced result field");
    auto access = e::CurrentAccess::get();
    auto copied = access.cast<const Describe>(plan->clone());
    check(copied && copied->fast_equals(*plan) && copied->hash_code() == plan->hash_code() &&
        copied->column() == column && copied->table() == table && copied->session() == session,
        "DescribeColumn copy preserves column/table identities and inherited context");
    auto renamed = column->with_name("renamed_column");
    auto rewritten = access.cast<const Describe>(plan->map_expressions([&](const c::Expression::Ptr &expression) {
        return expression->fast_equals(*column) ? c::Expression::Ptr(renamed) : expression;
    }));
    check(rewritten && rewritten->output()[0]->expr_id() == output->expr_id() &&
        rewritten->column()->name() == "renamed_column" && rewritten->column()->expr_id() == column->expr_id() &&
        rewritten->table() == table && rewritten->is_extended(), "DescribeColumn rewrites its target without shifting output slots");
    rejects<std::invalid_argument>([&] {
        plan->map_expressions([&](const c::Expression::Ptr &expression) {
            return expression->fast_equals(*column) ? c::Expression::Ptr(make<c::Literal>(d::Value::INTEGER(1))) : expression;
        });
    });
    auto basic = make<Describe>(session, plan->output(), column, false, table);
    auto different_column = make<Describe>(session, plan->output(), output, true, table);
    auto same_name_table = make<Describe>(session, plan->output(), column, true, make<DefinitionTable>(table->name()));
    check(!basic->fast_equals(*plan) && !different_column->fast_equals(*plan) && !same_name_table->fast_equals(*plan),
        "DescribeColumn equality includes target attribute, extended mode and actual table identity");
    bool unsupported = false;
    try { plan->execute_collect(); }
    catch (const std::logic_error &error) {
        unsupported = std::string(error.what()).find("DescribeColumnExec execution is not implemented") != std::string::npos;
    }
    check(unsupported && table->schema_reads == 0, "DescribeColumn mock does not load metadata or generate result rows");
    rejects<std::invalid_argument>([&] { make<Describe>(session, plan->output(), c::AttributePtr{}, true, table); });
    rejects<std::invalid_argument>([&] { make<Describe>(session, plan->output(), column, true, Borrow<c::Table>{}); });
}
void show_table_properties_definition(Borrow<Session> session) {
    using Show = e::datasources::v2::ShowTablePropertiesExec;
    auto attribute = make<c::AttributeReference>("property_value", d::LogicalType::VARCHAR, true);
    auto table = make<DefinitionTable>("actual_catalog_table");
    auto plan = make<Show>(session, e::SparkPlan::Attributes{attribute, attribute}, table, "visible_table", std::nullopt);
    check(plan->children().empty() && plan->output().size() == 2 &&
        plan->output()[0]->expr_id() == attribute->expr_id() && plan->output()[1]->expr_id() == attribute->expr_id() &&
        plan->catalog_table() == table && plan->table_name() == "visible_table" && !plan->property_key() &&
        plan->produced_attributes() == plan->output_set() && plan->references().empty(),
        "ShowTableProperties retains output, actual table, independent display name and absent key");
    auto empty_key = make<Show>(session, plan->output(), table, plan->table_name(), std::optional<std::string>{""});
    auto named_key = make<Show>(session, e::SparkPlan::Attributes{attribute}, table, plan->table_name(), std::optional<std::string>{"owner_key"});
    check(empty_key->property_key() && empty_key->property_key()->empty() && !empty_key->fast_equals(*plan) &&
        named_key->output().size() == 1 && *named_key->property_key() == "owner_key",
        "ShowTableProperties distinguishes None, Some(empty) and named keys without changing the requested output shape");
    auto access = e::CurrentAccess::get();
    auto copied = access.cast<const Show>(empty_key->clone());
    check(copied && copied->fast_equals(*empty_key) && copied->hash_code() == empty_key->hash_code() &&
        copied->catalog_table() == table && copied->session() == session && copied->property_key()->empty(),
        "ShowTableProperties clone preserves the optional-key state and table/context identities");
    auto other_name = make<Show>(session, plan->output(), table, "another_visible_name", std::nullopt);
    auto same_name_table = make<Show>(session, plan->output(), make<DefinitionTable>(table->name()), plan->table_name(), std::nullopt);
    check(!other_name->fast_equals(*plan) && !same_name_table->fast_equals(*plan),
        "ShowTableProperties equality includes both the supplied name and actual table identity");
    auto rewritten = access.cast<const Show>(named_key->map_expressions([&](const c::Expression::Ptr &) {
        return c::Expression::Ptr(attribute->with_name("renamed_value"));
    }));
    check(rewritten && rewritten->output()[0]->name() == "renamed_value" && rewritten->catalog_table() == table &&
        rewritten->table_name() == named_key->table_name() && rewritten->property_key() == named_key->property_key(),
        "ShowTableProperties output rewriting leaves the table/name/key fields unchanged");
    bool unsupported = false;
    try { named_key->execute_collect(); }
    catch (const std::logic_error &error) {
        unsupported = std::string(error.what()).find("ShowTablePropertiesExec execution is not implemented") != std::string::npos;
    }
    check(unsupported && table->schema_reads == 0 && table->property_reads == 0,
        "ShowTableProperties mock neither reads metadata nor fabricates property rows");
    rejects<std::invalid_argument>([&] { make<Show>(session, plan->output(), Borrow<c::Table>{}, "name", std::nullopt); });
}
// CatalogPlugin deliberately has no SupportsNamespaces mixin: the source PP
// accepts the general catalog and checks the capability only inside run().
class DefinitionCatalog final : public c::CatalogPlugin {
    using GCArgs = std::tuple<std::string>;
    friend struct c::NodeFactory<DefinitionCatalog>;
    static GCArgs prepare(e::PlanningOwnerAccess &, std::string name) { return {std::move(name)}; }
public:
    DefinitionCatalog(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : CatalogPlugin(access), fields_(std::move(args)) {}
    void initialize(std::string, c::CaseInsensitiveStringMap) const override { ++initialize_calls; }
    std::string name() const override { ++name_reads; return fields_.get<0>(); }
    std::vector<std::string> default_namespace() const override { ++default_namespace_reads; return {}; }
    void Trace(cppgc::Visitor *visitor) const override { CatalogPlugin::Trace(visitor); fields_.Trace(visitor); }
    mutable int initialize_calls = 0, name_reads = 0, default_namespace_reads = 0;
private:
    c::PlanningFields<std::string> fields_;
};
void drop_namespace_definition(Borrow<Session> session) {
    using Drop = e::datasources::v2::DropNamespaceExec;
    static_assert(std::is_base_of_v<e::datasources::v2::LeafV2CommandExec, Drop>);
    auto catalog = make<DefinitionCatalog>("catalog");
    const std::vector<std::string> parts{"a.b", "MixedCase", "a.b"};
    auto plan = make<Drop>(session, catalog, parts, false, false);
    check(plan->catalog() == catalog && plan->namespace_parts() == parts && !plan->if_exists() && !plan->cascade() &&
        plan->children().empty() && plan->output().empty() && plan->expressions().empty() &&
        plan->produced_attributes().empty() && plan->references().empty(),
        "DropNamespace preserves general CatalogPlugin, ordered namespace parts and empty leaf/output/expression contracts");
    auto access = e::CurrentAccess::get();
    auto copied = access.cast<const Drop>(plan->clone());
    check(copied && copied->fast_equals(*plan) && copied->hash_code() == plan->hash_code() &&
        copied->catalog() == catalog && copied->namespace_parts() == parts && copied->session() == session,
        "DropNamespace clone preserves source parameters, catalog identity and inherited Session");
    auto same_parameters = make<Drop>(session, catalog, parts, false, false);
    check(same_parameters->fast_equals(*plan) && same_parameters->hash_code() == plan->hash_code(),
        "DropNamespace separately constructed equivalent source fields have equal hashes");
    auto other_catalog = make<Drop>(session, make<DefinitionCatalog>("catalog"), parts, false, false);
    auto reordered = make<Drop>(session, catalog, std::vector<std::string>{"MixedCase", "a.b", "a.b"}, false, false);
    auto split_part = make<Drop>(session, catalog, std::vector<std::string>{"a", "b", "MixedCase", "a.b"}, false, false);
    check(!other_catalog->fast_equals(*plan) && !reordered->fast_equals(*plan) && !split_part->fast_equals(*plan),
        "DropNamespace retains catalog identity, namespace order, case and part boundaries");
    for (bool if_exists : {false, true}) for (bool cascade : {false, true}) {
        auto variant = make<Drop>(session, catalog, parts, if_exists, cascade);
        check(variant->if_exists() == if_exists && variant->cascade() == cascade &&
            variant->fast_equals(*plan) == (!if_exists && !cascade),
            "DropNamespace keeps ifExists and cascade as independent explicit parameters");
        rejects<c::UnsupportedMetadataOperation>([&] { (void)variant->execute_collect(); });
    }
    check(catalog->initialize_calls == 0 && catalog->name_reads == 0 && catalog->default_namespace_reads == 0,
        "DropNamespace construction, equality, clone and mock do not invoke the catalog");
    auto empty_namespace = make<Drop>(session, catalog, std::vector<std::string>{}, false, true);
    check(empty_namespace->namespace_parts().empty(), "DropNamespace keeps the supplied sequence without adding analyzer validation");
    int expression_visits = 0;
    auto mapped = plan->map_expressions([&](const c::Expression::Ptr &expression) { ++expression_visits; return expression; });
    check(expression_visits == 0 && mapped->fast_equals(*plan), "DropNamespace exposes no expressions to rewrite");
    rejects<std::invalid_argument>([&] { make<Drop>(session, Borrow<c::CatalogPlugin>{}, parts, false, false); });
}
class DefinitionNamespaceCatalog final : public c::CatalogPlugin, public c::SupportsNamespaces {
    using GCArgs = std::tuple<std::string>;
    friend struct c::NodeFactory<DefinitionNamespaceCatalog>;
    static GCArgs prepare(e::PlanningOwnerAccess &, std::string name) { return {std::move(name)}; }
public:
    DefinitionNamespaceCatalog(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : CatalogPlugin(access), fields_(std::move(args)) {}
    void initialize(std::string, c::CaseInsensitiveStringMap) const override { ++calls; }
    std::string name() const override { ++calls; return fields_.get<0>(); }
    std::vector<Namespace> list_namespaces() const override { ++calls; return {}; }
    std::vector<Namespace> list_namespaces(const Namespace &) const override { ++calls; return {}; }
    Properties load_namespace_metadata(const Namespace &) const override { ++calls; return {}; }
    bool namespace_exists(const Namespace &) const override { ++calls; return exists; }
    void create_namespace(const Namespace &parts, const Properties &properties) const override {
        ++calls;
        ++create_calls;
        if (reject_create)
            throw c::AnalysisException("PERMISSION_DENIED", "42501", {}, c::Origin{}, "fixture permission failure");
        if (concurrent_create)
            throw c::AnalysisException("SCHEMA_ALREADY_EXISTS", "42P06", {}, c::Origin{}, "concurrent creation");
        last_namespace = parts;
        last_properties = properties;
        exists = true;
    }
    mutable bool exists = false;
    mutable bool concurrent_create = false;
    mutable bool reject_create = false;
    mutable int create_calls = 0;
    void alter_namespace(const Namespace &parts,
            const std::vector<std::shared_ptr<const c::NamespaceChange>> &changes) const override {
        ++calls;
        last_namespace = parts;
        last_properties.clear();
        removed_properties.clear();
        for (const auto &change : changes) {
            if (const auto *remove = dynamic_cast<const c::NamespaceChange::RemoveProperty *>(change.get())) {
                removed_properties.push_back(remove->property());
            } else {
                const auto &set = dynamic_cast<const c::NamespaceChange::SetProperty &>(*change);
                last_properties.emplace(set.property(), set.value());
            }
        }
    }
    mutable std::vector<std::string> removed_properties;
    mutable Namespace last_namespace;
    mutable Properties last_properties;
    bool drop_namespace(const Namespace &parts, bool cascade) const override {
        ++calls;
        ++drop_calls;
        last_namespace = parts;
        last_cascade = cascade;
        exists = false;
        return true;
    }
    mutable int drop_calls = 0;
    mutable bool last_cascade = false;
    void Trace(cppgc::Visitor *visitor) const override {
        CatalogPlugin::Trace(visitor); SupportsNamespaces::Trace(visitor); fields_.Trace(visitor);
    }
    mutable int calls = 0;
private:
    c::PlanningFields<std::string> fields_;
};
void unset_namespace_properties_command_execution(Borrow<Session> session) {
    const auto active = session->activate_query();
    const auto catalog = make<DefinitionNamespaceCatalog>("managed");
    const std::vector<std::string> parts{"with.dot", "MixedCase"};
    const std::vector<std::string> keys{"Key", "missing", "Key"};
    const auto target = make<c::ResolvedNamespace>(catalog, parts);
    const auto command = make<cmd::UnsetNamespacePropertiesCommand>(target, keys);
    const auto strategy = make<e::BasicOperators>();
    const auto physical = strategy->apply(command).at(0);
    check(catalog->calls == 0, "planning UNSET PROPERTIES does not query or update the catalog");
    const auto result = physical->execute_collect();
    check(result->row_count() == 0 && physical->execute_collect() == result &&
        catalog->calls == 1 && catalog->last_namespace == parts && catalog->removed_properties == keys,
        "UNSET PROPERTIES supplies all removals in one catalog call, without checking for existing keys");

    const auto unresolved = make<cmd::UnsetNamespacePropertiesCommand>(make<c::OneRowRelation>(), keys);
    const auto unresolved_physical = strategy->apply(unresolved).at(0);
    rejects<e::UnsupportedQueryExecutionPath>([&] { (void)unresolved_physical->execute_collect(); });
}
void alter_namespace_set_properties_definition(Borrow<Session> session) {
    using Alter = e::datasources::v2::AlterNamespaceSetPropertiesExec;
    using Properties = std::map<std::string, std::string>;
    static_assert(std::is_base_of_v<e::datasources::v2::LeafV2CommandExec, Alter>);
    auto access = e::CurrentAccess::get();
    auto catalog = make<DefinitionNamespaceCatalog>("catalog");
    auto capability = access.cast<const c::SupportsNamespaces>(catalog);
    const std::vector<std::string> parts{"a.b", "MixedCase", "a.b"};
    Properties props{{"Key", ""}, {"key", "value"}};
    auto plan = make<Alter>(session, capability, parts, props);
    props["key"] = "changed outside the plan";
    check(access.same_identity(plan->catalog(), catalog) && plan->namespace_parts() == parts &&
        plan->props().size() == 2 && plan->props().at("Key").empty() && plan->props().at("key") == "value" &&
        plan->children().empty() && plan->output().empty() && plan->expressions().empty() &&
        plan->produced_attributes().empty() && plan->references().empty(),
        "AlterNamespaceSetProperties keeps its capability view, ordered namespace and immutable case-sensitive map fields");
    auto copied = access.cast<const Alter>(plan->clone());
    check(copied && copied->fast_equals(*plan) && copied->hash_code() == plan->hash_code() &&
        access.same_identity(copied->catalog(), catalog) && copied->session() == session && copied->props() == plan->props(),
        "AlterNamespaceSetProperties clone keeps catalog identity, inherited Session and all source parameters");
    Properties reordered;
    reordered.emplace("key", "value"); reordered.emplace("Key", "");
    auto same_map = make<Alter>(session, capability, parts, reordered);
    check(same_map->fast_equals(*plan) && same_map->hash_code() == plan->hash_code(),
        "AlterNamespaceSetProperties map equality/hash do not depend on insertion history");
    auto other_catalog = make<DefinitionNamespaceCatalog>("catalog");
    auto other_identity = make<Alter>(session, access.cast<const c::SupportsNamespaces>(other_catalog), parts, reordered);
    auto other_namespace = make<Alter>(session, capability, std::vector<std::string>{"MixedCase", "a.b", "a.b"}, reordered);
    auto other_properties = make<Alter>(session, capability, parts, Properties{{"key", "value"}});
    auto other_value = make<Alter>(session, capability, parts, Properties{{"Key", ""}, {"key", "different"}});
    check(!other_identity->fast_equals(*plan) && !other_namespace->fast_equals(*plan) &&
        !other_properties->fast_equals(*plan) && !other_value->fast_equals(*plan),
        "AlterNamespaceSetProperties structural equality includes catalog identity, namespace sequence, map keys and values");
    auto empty = make<Alter>(session, capability, std::vector<std::string>{}, Properties{});
    check(empty->namespace_parts().empty() && empty->props().empty(),
        "AlterNamespaceSetProperties retains supplied empty collections without introducing parser validation");
    int expression_visits = 0;
    auto mapped = plan->map_expressions([&](const c::Expression::Ptr &expression) { ++expression_visits; return expression; });
    check(expression_visits == 0 && mapped->fast_equals(*plan), "namespace and properties are not expression fields");
    check(catalog->calls == 0 && other_catalog->calls == 0, "definition does not call the catalog");
    const auto result = plan->execute_collect();
    check(result->row_count() == 0 && plan->execute_collect() == result && catalog->calls == 1 &&
        catalog->last_namespace == parts && catalog->last_properties.size() == 2 &&
        catalog->last_properties.at("Key").empty() && catalog->last_properties.at("key") == "value",
        "AlterNamespace dispatches case-sensitive property changes once");
    check(empty->execute_collect()->row_count() == 0 && catalog->calls == 2 &&
        catalog->last_namespace.empty() && catalog->last_properties.empty() && other_catalog->calls == 0,
        "empty change set still reaches its original catalog");
    rejects<std::invalid_argument>([&] { make<Alter>(session, Borrow<c::SupportsNamespaces>{}, parts, Properties{}); });
}
template<class T, class = void> struct HasPublicProperties : std::false_type {};
template<class T> struct HasPublicProperties<T, std::void_t<decltype(std::declval<const T &>().properties())>> : std::true_type {};
void create_namespace_definition(Borrow<Session> session) {
    using Create = e::datasources::v2::CreateNamespaceExec;
    using Properties = std::map<std::string, std::string>;
    static_assert(std::is_base_of_v<e::datasources::v2::LeafV2CommandExec, Create>);
    static_assert(!HasPublicProperties<Create>::value, "source private var properties must not acquire a public getter");
    auto access = e::CurrentAccess::get();
    auto catalog = make<DefinitionNamespaceCatalog>("catalog");
    auto capability = access.cast<const c::SupportsNamespaces>(catalog);
    const std::vector<std::string> parts{"a.b", "MixedCase", "a.b"};
    Properties properties{{"Key", ""}, {"key", "value"}, {"owner", "supplied_owner"}};
    auto plan = make<Create>(session, capability, parts, false, properties);
    properties["key"] = "changed outside the node";
    auto same_input = make<Create>(session, capability, parts, false,
        Properties{{"owner", "supplied_owner"}, {"key", "value"}, {"Key", ""}});
    check(access.same_identity(plan->catalog(), catalog) && plan->namespace_parts() == parts && !plan->if_not_exists() &&
        plan->children().empty() && plan->output().empty() && plan->expressions().empty() &&
        plan->produced_attributes().empty() && plan->references().empty(),
        "CreateNamespace preserves capability identity, namespace sequence, flag and empty command contracts");
    check(same_input->fast_equals(*plan) && same_input->hash_code() == plan->hash_code(),
        "CreateNamespace private properties are a value-copied case-sensitive structural map independent of insertion order");
    auto copied = access.cast<const Create>(plan->clone());
    check(copied && copied->fast_equals(*plan) && copied->hash_code() == plan->hash_code() &&
        access.same_identity(copied->catalog(), catalog) && copied->namespace_parts() == parts && copied->session() == session,
        "CreateNamespace clone retains private properties, public parameters, catalog identity and inherited Session");
    auto other_catalog = make<DefinitionNamespaceCatalog>("catalog");
    auto other_identity = make<Create>(session, access.cast<const c::SupportsNamespaces>(other_catalog), parts, false,
        Properties{{"Key", ""}, {"key", "value"}, {"owner", "supplied_owner"}});
    auto other_namespace = make<Create>(session, capability, std::vector<std::string>{"MixedCase", "a.b", "a.b"}, false,
        Properties{{"Key", ""}, {"key", "value"}, {"owner", "supplied_owner"}});
    auto changed_value = make<Create>(session, capability, parts, false, properties);
    auto changed_case = make<Create>(session, capability, parts, false,
        Properties{{"KEY", ""}, {"key", "value"}, {"owner", "supplied_owner"}});
    auto changed_owner = make<Create>(session, capability, parts, false,
        Properties{{"Key", ""}, {"key", "value"}, {"owner", "different_owner"}});
    auto if_not_exists = make<Create>(session, capability, parts, true,
        Properties{{"Key", ""}, {"key", "value"}, {"owner", "supplied_owner"}});
    check(!other_identity->fast_equals(*plan) && !other_namespace->fast_equals(*plan) &&
        !changed_value->fast_equals(*plan) && !changed_case->fast_equals(*plan) && !changed_owner->fast_equals(*plan) &&
        if_not_exists->if_not_exists() && !if_not_exists->fast_equals(*plan),
        "CreateNamespace equality includes every source parameter and does not inject ownership at construction");
    auto empty = make<Create>(session, capability, std::vector<std::string>{}, true, Properties{});
    check(empty->namespace_parts().empty() && empty->if_not_exists(),
        "CreateNamespace preserves empty supplied collections without extra analyzer constraints");
    int expression_visits = 0;
    auto mapped = plan->map_expressions([&](const c::Expression::Ptr &expression) { ++expression_visits; return expression; });
    check(expression_visits == 0 && mapped->fast_equals(*plan), "CreateNamespace exposes no expressions to rewrite");
    check(catalog->calls == 0 && other_catalog->calls == 0, "definition does not access providers");
    c::CurrentUserContext::Scope owner(std::string("pg_owner"));
    const auto result = plan->execute_collect();
    check(result->row_count() == 0 && plan->execute_collect() == result && catalog->create_calls == 1 &&
        catalog->last_namespace == parts && catalog->last_properties.at("owner") == "pg_owner" &&
        catalog->last_properties.at("key") == "value" && catalog->last_properties.at("Key").empty(),
        "creation uses the current owner and preserves case-sensitive properties");
    check(if_not_exists->execute_collect()->row_count() == 0 && catalog->create_calls == 1,
        "an existing namespace with IF NOT EXISTS does not invoke create");
    rejects<c::AnalysisException>([&] { (void)same_input->execute_collect(); });
    catalog->exists = false;
    catalog->concurrent_create = true;
    check(empty->execute_collect()->row_count() == 0 && catalog->create_calls == 2,
        "IF NOT EXISTS accepts the structured concurrent creation conflict");
    rejects<c::AnalysisException>([&] { (void)other_namespace->execute_collect(); });
    check(catalog->create_calls == 3 && other_catalog->calls == 0,
        "concurrent creation conflict propagates without IF NOT EXISTS");
    const auto denied_catalog = make<DefinitionNamespaceCatalog>("denied");
    denied_catalog->reject_create = true;
    const auto denied = make<Create>(session, access.cast<const c::SupportsNamespaces>(denied_catalog), parts, true, Properties{});
    try {
        denied->execute_collect();
        throw std::runtime_error("IF NOT EXISTS swallowed an unrelated catalog error");
    } catch (const c::AnalysisException &error) {
        check(error.condition == "PERMISSION_DENIED" && error.sql_state == "42501",
            "IF NOT EXISTS ignores only the exact concurrent schema-exists condition");
    }
    check(!denied_catalog->exists && denied_catalog->create_calls == 1,
        "failed namespace creation does not publish provider state");
    denied_catalog->reject_create = false;
    const auto retried = denied->execute_collect();
    check(retried->row_count() == 0 && denied->execute_collect() == retried && denied_catalog->create_calls == 2,
        "unrelated error is not cached as successful namespace creation");
    using Drop = e::datasources::v2::DropNamespaceExec;
    auto missing = make<Drop>(session, catalog, parts, false, false);
    rejects<c::NoSuchNamespaceException>([&] { (void)missing->execute_collect(); });
    auto ignore_missing = make<Drop>(session, catalog, parts, true, false);
    check(ignore_missing->execute_collect()->row_count() == 0 && catalog->drop_calls == 0,
        "missing namespace never reaches the drop provider");
    catalog->exists = true;
    auto drop = make<Drop>(session, catalog, parts, false, true);
    const auto dropped = drop->execute_collect();
    check(dropped->row_count() == 0 && drop->execute_collect() == dropped && catalog->drop_calls == 1 &&
        catalog->last_namespace == parts && catalog->last_cascade,
        "DropNamespace delegates exact parts and cascade once");
    rejects<std::invalid_argument>([&] { make<Create>(session, Borrow<c::SupportsNamespaces>{}, parts, false, Properties{}); });
}
void describe_namespace_definition(Borrow<Session> session) {
    using Describe = e::datasources::v2::DescribeNamespaceExec;
    static_assert(std::is_base_of_v<e::datasources::v2::LeafV2CommandExec, Describe>);
    auto access = e::CurrentAccess::get();
    auto catalog = make<DefinitionNamespaceCatalog>("catalog");
    auto capability = access.cast<const c::SupportsNamespaces>(catalog);
    const std::vector<std::string> parts{"a.b", "MixedCase", "a.b"};
    auto name = make<c::AttributeReference>("info_name", d::LogicalType::VARCHAR, true);
    auto value = make<c::AttributeReference>("info_value", d::LogicalType::VARCHAR, true);
    auto plan = make<Describe>(session, e::SparkPlan::Attributes{name, value, name}, capability, parts, true);
    check(access.same_identity(plan->catalog(), catalog) && plan->namespace_parts() == parts && plan->is_extended() &&
        plan->children().empty() && plan->output().size() == 3 && plan->expressions().size() == 3 &&
        plan->output()[0] == name && plan->output()[1] == value && plan->output()[2] == name &&
        plan->produced_attributes() == plan->output_set() && plan->references().empty(),
        "DescribeNamespace preserves four source fields, duplicate output slots, expression traversal and produced attributes");
    auto copied = access.cast<const Describe>(plan->clone());
    check(copied && copied->fast_equals(*plan) && copied->hash_code() == plan->hash_code() &&
        access.same_identity(copied->catalog(), catalog) && copied->session() == session && copied->output() == plan->output(),
        "DescribeNamespace clone preserves source fields, output identities and inherited Session");
    auto same = make<Describe>(session, plan->output(), capability, parts, true);
    auto other_catalog = make<DefinitionNamespaceCatalog>("catalog");
    auto other_identity = make<Describe>(session, plan->output(), access.cast<const c::SupportsNamespaces>(other_catalog), parts, true);
    auto other_namespace = make<Describe>(session, plan->output(), capability, std::vector<std::string>{"a", "b", "MixedCase", "a.b"}, true);
    auto other_flag = make<Describe>(session, plan->output(), capability, parts, false);
    auto other_output = make<Describe>(session, e::SparkPlan::Attributes{value, name, name}, capability, parts, true);
    check(same->fast_equals(*plan) && same->hash_code() == plan->hash_code() &&
        !other_identity->fast_equals(*plan) && !other_namespace->fast_equals(*plan) &&
        !other_flag->fast_equals(*plan) && !other_output->fast_equals(*plan),
        "DescribeNamespace equality includes catalog identity, namespace boundaries, extended flag and output order");
    auto rewritten = access.cast<const Describe>(plan->map_expressions([&](const c::Expression::Ptr &expression) {
        auto attribute = access.cast<const c::Attribute>(expression);
        return c::Expression::Ptr(attribute->with_name("renamed_" + attribute->name()));
    }));
    check(rewritten && rewritten->output().size() == 3 && rewritten->output()[0]->name() == "renamed_info_name" &&
        rewritten->output()[0]->expr_id() == name->expr_id() && rewritten->output()[2]->expr_id() == name->expr_id() &&
        access.same_identity(rewritten->catalog(), catalog) && rewritten->namespace_parts() == parts && rewritten->is_extended(),
        "DescribeNamespace expression rewriting changes output attributes and retains all non-expression fields");
    auto legacy_name = name->with_name("database_description_item");
    auto legacy_value = value->with_name("database_description_value");
    auto legacy = make<Describe>(session, e::SparkPlan::Attributes{legacy_name, legacy_value}, capability, parts, false);
    check(legacy->output()[0]->name() == "database_description_item" && legacy->output()[1]->name() == "database_description_value",
        "DescribeNamespace keeps caller-provided legacy output names instead of rebuilding a schema");
    auto empty = make<Describe>(session, e::SparkPlan::Attributes{}, capability, std::vector<std::string>{}, false);
    check(empty->output().empty() && empty->namespace_parts().empty(), "DescribeNamespace adds no analyzer constraints to supplied sequences");
    for (auto candidate : {plan, other_flag, empty}) {
        bool unsupported = false;
        try { candidate->execute_collect(); }
        catch (const std::logic_error &error) {
            unsupported = std::string(error.what()).find("DescribeNamespaceExec execution is not implemented") != std::string::npos;
        }
        check(unsupported, "DescribeNamespace mock does not generate normal or extended description rows");
    }
    check(catalog->calls == 0 && other_catalog->calls == 0, "DescribeNamespace definition operations and mock do not call catalog metadata");
    rejects<std::invalid_argument>([&] { make<Describe>(session, plan->output(), Borrow<c::SupportsNamespaces>{}, parts, false); });
    rejects<std::invalid_argument>([&] { make<Describe>(session, e::SparkPlan::Attributes{c::AttributePtr{}}, capability, parts, false); });
}
class DefinitionTableCatalog final : public c::CatalogPlugin, public c::TableCatalog {
    using GCArgs = std::tuple<std::string>;
    friend struct c::NodeFactory<DefinitionTableCatalog>;
    static GCArgs prepare(e::PlanningOwnerAccess &, std::string name) { return {std::move(name)}; }
public:
    DefinitionTableCatalog(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : CatalogPlugin(access), fields_(std::move(args)) {}
    void initialize(std::string, c::CaseInsensitiveStringMap) const override { ++calls; }
    std::string name() const override { ++calls; return fields_.get<0>(); }
    std::vector<std::shared_ptr<const c::Identifier>> list_tables(const std::vector<std::string> &) const override { ++calls; return {}; }
    TablePtr load_table(const c::Identifier &id) const override {
        ++calls;
        ++load_calls;
        if (load_named_table) return make<DefinitionTable>(id.name());
        return {};
    }
    mutable int load_calls = 0;
    mutable bool load_named_table = false;
    void invalidate_table(const c::Identifier &) const override { ++calls; if (reject_invalidate) throw std::domain_error("fixture invalidation failure"); }
    mutable bool reject_invalidate = false;
    TablePtr alter_table(const c::Identifier &, const std::vector<c::TableChange::Ptr> &changes) const override {
        ++calls;
        if (reject_alter_structured) throw c::AnalysisException("PERMISSION_DENIED", "42501", {{"operation", "alter"}}, c::Origin{}, "fixture structured alter failure");
        if (reject_alter) throw std::invalid_argument("unsupported fixture change");
        ++alter_calls;
        last_change_count = changes.size();
        return {};
    }
    mutable bool reject_alter = false;
    mutable bool reject_alter_structured = false;
    mutable size_t last_change_count = 0;
    mutable int alter_calls = 0;
    bool table_exists(const c::Identifier &) const override { ++calls; return exists_for_drop; }
    bool drop_table(const c::Identifier &) const override { ++calls; ++drop_calls; return true; }
    bool purge_table(const c::Identifier &) const override { ++calls; ++purge_calls; return true; }
    mutable bool exists_for_drop = false;
    mutable int drop_calls = 0, purge_calls = 0;
    void rename_table(const c::Identifier &, const c::Identifier &target) const override {
        ++calls;
        renamed_namespace = target.name_space();
        renamed_name = target.name();
    }
    mutable std::vector<std::string> renamed_namespace;
    mutable std::string renamed_name;
    void Trace(cppgc::Visitor *visitor) const override {
        CatalogPlugin::Trace(visitor); TableCatalog::Trace(visitor); fields_.Trace(visitor);
    }
    mutable int calls = 0;
private:
    c::PlanningFields<std::string> fields_;
};
class DefinitionUnitFunction final : public e::UnitFunction0 {
    using GCArgs = std::tuple<cppgc::Member<const DefinitionTableCatalog>>;
    friend struct c::NodeFactory<DefinitionUnitFunction>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Borrow<DefinitionTableCatalog> captured) { return {access.member(captured)}; }
public:
    DefinitionUnitFunction(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnitFunction0(access), fields_(std::move(args)) {}
    void apply() const override { ++calls; if (reject_apply) throw std::domain_error("fixture callback failure"); }
    mutable bool reject_apply = false;
    Borrow<DefinitionTableCatalog> captured_catalog() const { return e::CurrentAccess::get().local(fields_.get<0>()); }
    void Trace(cppgc::Visitor *visitor) const override { UnitFunction0::Trace(visitor); fields_.Trace(visitor); }
    mutable int calls = 0;
private:
    c::PlanningFields<cppgc::Member<const DefinitionTableCatalog>> fields_;
};
void show_columns_definition(Borrow<Session> session) {
    using Resolved = c::ResolvedTable;
    using Show = e::datasources::v2::ShowColumnsExec;
    using Role = e::datasources::v2::V2CommandExec;
    static_assert(std::is_base_of_v<c::LeafNodeWithoutStats, Resolved> && std::is_final_v<Resolved>);
    static_assert(std::is_base_of_v<Role, Show> && std::is_base_of_v<e::LeafExecNode, Show>);
    static_assert(!std::is_base_of_v<e::datasources::v2::LeafV2CommandExec, Show>);
    static_assert(std::is_convertible_v<const Show *, const e::SparkPlan *> && std::is_convertible_v<const Show *, const e::PlanningHeapObject *>);
    auto access = e::CurrentAccess::get();
    auto plugin = make<DefinitionTableCatalog>("Cat.name");
    auto catalog = access.cast<const c::TableCatalog>(plugin);
    auto table = make<DefinitionTable>("underlying table, not identifier");
    auto ident = c::Identifier::of({"", "a.b", "ti`ck"}, "Ta.ble");
    auto raw = make<c::AttributeReference>("payload", d::LogicalType::INTEGER, false)->with_qualifier({"old"});
    auto other = make<c::AttributeReference>("nullable", d::LogicalType::VARCHAR, true);
    e::SparkPlan::Attributes fields{raw, raw, other};
    auto resolved = make<Resolved>(catalog, ident, table, fields);
    check(plugin->calls == 0 && table->schema_reads == 0 && table->property_reads == 0,
        "ResolvedTable construction stores four source fields without provider/schema/qualifier lookup");
    check(resolved->catalog() == catalog && resolved->identifier()->equals(*ident) && resolved->table() == table &&
        resolved->output_attributes() == fields && resolved->children().empty() && resolved->resolved(),
        "ResolvedTable raw outputAttributes retain original identity, duplicates and independent table/catalog/identifier");
    const auto qualified = resolved->output();
    const std::vector<std::string> qualifier{"Cat.name", "", "a.b", "ti`ck", "Ta.ble"};
    check(plugin->calls == 1 && qualified.size() == 3 && qualified[0]->qualifier() == qualifier &&
        qualified[1]->qualifier() == qualifier && qualified[2]->qualifier() == qualifier && raw->qualifier() == std::vector<std::string>{"old"},
        "output computes the full raw qualifier once and does not mutate raw case fields");
    for (size_t i = 0; i < qualified.size(); ++i) check(qualified[i]->expr_id() == fields[i]->expr_id() &&
        qualified[i]->data_type() == fields[i]->data_type() && qualified[i]->nullable() == fields[i]->nullable() &&
        qualified[i]->metadata() == fields[i]->metadata(), "withQualifier preserves source field identity/type/nullability/metadata");
    check(resolved->name() == "`Cat.name`.``.`a.b`.`ti``ck`.`Ta.ble`", "multipart name uses conditional quoting and backtick escaping");
    check(resolved->stats({}) == c::Statistics::dummy() && resolved->stats({}) == c::Statistics::dummy(),
        "LeafNodeWithoutStats returns DUMMY independently of catalog/provider and statistics cache");
    auto copy = access.cast<const Resolved>(resolved->clone());
    auto same = make<Resolved>(catalog, c::Identifier::of({"", "a.b", "ti`ck"}, "Ta.ble"), table, fields);
    check(copy && copy != resolved && copy->output_attributes() == fields && copy->fast_equals(*resolved) &&
        same->fast_equals(*resolved) && same->hash_code() == resolved->hash_code(), "ResolvedTable copies four raw fields and Identifier equality is by value");
    check(!make<Resolved>(access.cast<const c::TableCatalog>(make<DefinitionTableCatalog>("Cat.name")), ident, table, fields)->fast_equals(*resolved) &&
        !make<Resolved>(catalog, c::Identifier::of({}, "different"), table, fields)->fast_equals(*resolved) &&
        !make<Resolved>(catalog, ident, make<DefinitionTable>(table->name()), fields)->fast_equals(*resolved) &&
        !make<Resolved>(catalog, ident, table, e::SparkPlan::Attributes{other, raw, raw})->fast_equals(*resolved),
        "catalog identity, identifier, table identity and ordered raw attributes independently enter the source key");
    size_t visits = 0;
    auto rewritten = access.cast<const Resolved>(resolved->map_expressions([&](const c::Expression::Ptr &expr) -> c::Expression::Ptr {
        ++visits; auto attribute = access.cast<const c::Attribute>(expr); return attribute->with_name(attribute->name() + "_new");
    }));
    check(visits == 3 && rewritten && rewritten->output_attributes()[0]->qualifier() == raw->qualifier() &&
        rewritten->output()[0]->qualifier() == qualifier && rewritten->output_attributes()[0]->name() == "payload_new" &&
        rewritten->catalog() == catalog && rewritten->table() == table, "typed expression mapping rewrites raw attrs, not derived qualified output or provider fields");
    rejects<std::invalid_argument>([&] { resolved->map_expressions([&](const c::Expression::Ptr &) -> c::Expression::Ptr { return make<c::Literal>(d::Value::INTEGER(1)); }); });
    auto empty = make<Resolved>(access.cast<const c::TableCatalog>(make<DefinitionTableCatalog>("plain")), c::Identifier::of({}, "_table1"), table, e::SparkPlan::Attributes{});
    check(empty->output().empty() && empty->name() == "plain._table1" && empty->resolved(), "zero fields and empty namespace are legal, simple identifiers stay unquoted");
    const int before_factory = plugin->calls;
    rejects<std::invalid_argument>([&] { (void)Resolved::create(access, Borrow<const c::TableCatalog>{}, ident, table); });
    check(plugin->calls == before_factory && table->schema_reads == 0,
        "invalid factory dependencies fail before provider callbacks; valid column conversion is covered by LP contracts");
    auto result_attr = make<c::AttributeReference>("col_name", d::LogicalType::VARCHAR, false);
    auto plan = make<Show>(session, e::SparkPlan::Attributes{result_attr, result_attr}, resolved);
    auto role = access.cast<const Role>(plan);
    check(role && role->spark_plan() == plan && plan->resolved_table() == resolved && plan->children().empty() &&
        plan->output() == e::SparkPlan::Attributes({result_attr, result_attr}) && plan->expressions().size() == 2 &&
        plan->produced_attributes() == plan->output_set() && plan->references().empty(),
        "ShowColumns source output and ResolvedTable are separate fields; metadata plan is not an execution child/expression");
    check(plan->required_child_distribution().empty() && plan->required_child_ordering().empty() && plan->output_ordering().empty() &&
        plan->metrics().empty() && !plan->supports_columnar() && access.cast<const c::UnknownPartitioning>(plan->output_partitioning())->num_partitions() == 0,
        "ShowColumns keeps source inherited leaf defaults");
    auto cloned = access.cast<const Show>(plan->clone());
    auto equivalent = make<Show>(session, plan->output(), same);
    check(cloned && cloned != plan && cloned->resolved_table() == resolved && cloned->session() == session &&
        cloned->fast_equals(*plan) && equivalent->fast_equals(*plan) && equivalent->hash_code() == plan->hash_code(),
        "PP clone retains nonchild metadata plan; structurally equal ResolvedTable participates by source equality");
    check(!make<Show>(session, e::SparkPlan::Attributes{result_attr}, resolved)->fast_equals(*plan) &&
        !make<Show>(session, plan->output(), empty)->fast_equals(*plan), "both PP case fields independently enter equality");
    size_t pp_visits = 0;
    auto mapped = access.cast<const Show>(plan->map_expressions([&](const c::Expression::Ptr &) -> c::Expression::Ptr {
        ++pp_visits; return result_attr->with_name("renamed_result");
    }));
    check(pp_visits == 2 && mapped->resolved_table() == resolved && mapped->output()[0]->name() == "renamed_result" &&
        resolved->output_attributes() == fields, "PP expression rewriting does not descend into the independent logical metadata field");
    check(make<Show>(session, e::SparkPlan::Attributes{}, empty)->output().empty(), "definition does not impose a runtime result-schema arity check");
    const int before_run = plugin->calls;
    for (int attempt = 0; attempt < 2; ++attempt) {
        bool mock = false;
        try { (void)role->execute_collect(); }
        catch (const std::logic_error &error) { mock = std::string(error.what()) == "ShowColumnsExec execution is not implemented (definition-only translation)"; }
        check(mock, "ShowColumns mock is explicit and failed run never becomes a cached success");
    }
    check(plugin->calls == before_run && table->schema_reads == 0 && table->property_reads == 0,
        "run mock does not read provider columns/schema/properties or produce fake rows");
    rejects<std::invalid_argument>([&] { make<Show>(session, plan->output(), Borrow<Resolved>{}); });
    rejects<std::invalid_argument>([&] { make<Resolved>(catalog, ident, Borrow<c::Table>{}, fields); });
    rejects<std::invalid_argument>([&] { plan->with_new_children({plan}); });
}
void show_create_table_definition(Borrow<Session> session) {
    using Show = e::datasources::v2::ShowCreateTableExec;
    using Columns = e::datasources::v2::ShowColumnsExec;
    using Role = e::datasources::v2::V2CommandExec;
    static_assert(std::is_final_v<Show> && std::is_base_of_v<e::LeafExecNode, Show> && std::is_base_of_v<Role, Show>);
    static_assert(!std::is_base_of_v<Columns, Show> && !std::is_base_of_v<e::datasources::v2::LeafV2CommandExec, Show>);
    static_assert(std::is_convertible_v<const Show *, const e::SparkPlan *> && std::is_convertible_v<const Show *, const e::PlanningHeapObject *>);
    auto access = e::CurrentAccess::get();
    auto plugin = make<DefinitionTableCatalog>("catalog");
    auto catalog = access.cast<const c::TableCatalog>(plugin);
    auto table = make<DefinitionTable>("provider identity");
    auto raw = make<c::AttributeReference>("real_table_column", d::LogicalType::INTEGER, false);
    auto ident = c::Identifier::of({"ns.with.dot"}, "table`name");
    auto resolved = make<c::ResolvedTable>(catalog, ident, table, e::SparkPlan::Attributes{raw});
    auto result_attr = make<c::AttributeReference>("createtab_stmt", d::LogicalType::VARCHAR, true);
    auto plan = make<Show>(session, e::SparkPlan::Attributes{result_attr, result_attr}, resolved);
    auto role = access.cast<const Role>(plan);
    check(plugin->calls == 0 && table->schema_reads == 0 && table->property_reads == 0,
        "ShowCreateTable constructor stores source fields without formatting/provider/schema access");
    check(role && role->spark_plan() == plan && plan->children().empty() && plan->resolved_table() == resolved &&
        plan->output() == e::SparkPlan::Attributes({result_attr, result_attr}) && plan->expressions().size() == 2 &&
        plan->references().empty() && plan->produced_attributes() == plan->output_set(),
        "independent result output and nonchild ResolvedTable retain exact source roles and expression boundary");
    check(plan->required_child_distribution().empty() && plan->required_child_ordering().empty() && plan->output_ordering().empty() &&
        !plan->supports_columnar() && plan->metrics().empty() && access.cast<const c::UnknownPartitioning>(plan->output_partitioning())->num_partitions() == 0,
        "ShowCreateTable inherits leaf requirements and SparkPlan defaults");
    auto clone = access.cast<const Show>(plan->clone());
    auto same_table = access.cast<const c::ResolvedTable>(resolved->clone());
    auto equivalent = make<Show>(session, plan->output(), same_table);
    check(clone && clone != plan && clone->resolved_table() == resolved && clone->session() == session &&
        clone->fast_equals(*plan) && equivalent->fast_equals(*plan) && equivalent->hash_code() == plan->hash_code(),
        "source two-field copy retains nonchild metadata and compares it by structure");
    auto changed_table = make<c::ResolvedTable>(catalog, c::Identifier::of({}, "changed"), table, e::SparkPlan::Attributes{raw});
    check(!make<Show>(session, e::SparkPlan::Attributes{result_attr}, resolved)->fast_equals(*plan) &&
        !make<Show>(session, plan->output(), changed_table)->fast_equals(*plan) &&
        !make<Columns>(session, plan->output(), resolved)->fast_equals(*plan),
        "both fields and concrete PP identity are independent, even when sibling node fields match");
    size_t visits = 0;
    auto renamed = access.cast<const Show>(plan->map_expressions([&](const c::Expression::Ptr &) -> c::Expression::Ptr {
        ++visits; return result_attr->with_name("renamed_statement");
    }));
    check(visits == 2 && renamed && renamed->output()[0]->name() == "renamed_statement" && renamed->resolved_table() == resolved &&
        resolved->output_attributes()[0] == raw, "typed result expression rewrite leaves logical metadata attributes unchanged");
    rejects<std::invalid_argument>([&] { plan->map_expressions([&](const c::Expression::Ptr &) -> c::Expression::Ptr { return make<c::Literal>(d::Value::INTEGER(1)); }); });
    check(make<Show>(session, e::SparkPlan::Attributes{}, resolved)->output().empty(),
        "definition does not coerce empty/duplicate output into a guessed one-column schema");
    auto other = make<Session>(session->native_rdd_backend());
    check(make<Show>(other, plan->output(), resolved)->fast_equals(*plan), "inherited Session is not a source case field");
    const int names_before = plugin->calls;
    for (int attempt = 0; attempt < 2; ++attempt) {
        bool mock = false;
        try { (void)role->execute_collect(); }
        catch (const std::logic_error &error) { mock = std::string(error.what()) == "ShowCreateTableExec execution is not implemented (definition-only translation)"; }
        check(mock, "ShowCreateTable rejects before building DDL and never caches a fake success");
    }
    check(plugin->calls == names_before && table->schema_reads == 0 && table->property_reads == 0,
        "run mock does not read provider fields, columns, options or generate a fake CREATE string");
    rejects<std::invalid_argument>([&] { make<Show>(session, plan->output(), Borrow<c::ResolvedTable>{}); });
    rejects<std::invalid_argument>([&] { make<Show>(e::QueryExecutionSession::Ptr{}, plan->output(), resolved); });
    rejects<std::invalid_argument>([&] { plan->with_new_children({plan}); });
}
class DefinitionFunctionCatalog final : public c::CatalogPlugin, public c::FunctionCatalog {
    using GCArgs = std::tuple<std::string>;
    friend struct c::NodeFactory<DefinitionFunctionCatalog>;
    static GCArgs prepare(e::PlanningOwnerAccess &, std::string name) { return {std::move(name)}; }
public:
    DefinitionFunctionCatalog(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : CatalogPlugin(access), fields_(std::move(args)) {}
    void initialize(std::string, c::CaseInsensitiveStringMap) const override { ++calls; }
    std::string name() const override { ++calls; return fields_.get<0>(); }
    std::vector<std::shared_ptr<const c::Identifier>> list_functions(const std::vector<std::string> &) const override {
        ++calls; throw std::logic_error("definition fixture has no function listing provider");
    }
    Borrow<c::UnboundFunction> load_function(const c::Identifier &) const override {
        ++calls; throw std::logic_error("definition fixture has no function loader");
    }
    void Trace(cppgc::Visitor *visitor) const override { CatalogPlugin::Trace(visitor); FunctionCatalog::Trace(visitor); fields_.Trace(visitor); }
    mutable int calls = 0;
private:
    c::PlanningFields<std::string> fields_;
};
void show_functions_definition(Borrow<Session> session) {
    using Show = e::datasources::v2::ShowFunctionsExec;
    using Role = e::datasources::v2::V2CommandExec;
    static_assert(std::is_final_v<Show> && std::is_base_of_v<Role, Show> && std::is_base_of_v<e::LeafExecNode, Show>);
    static_assert(!std::is_base_of_v<e::datasources::v2::LeafV2CommandExec, Show>);
    static_assert(std::is_convertible_v<const Show *, const e::SparkPlan *> && std::is_convertible_v<const Show *, const e::PlanningHeapObject *>);
    auto access = e::CurrentAccess::get();
    auto plugin = make<DefinitionFunctionCatalog>("functions");
    auto catalog = access.cast<const c::FunctionCatalog>(plugin);
    auto attr = make<c::AttributeReference>("function", d::LogicalType::VARCHAR, false);
    const e::SparkPlan::Attributes output{attr, attr};
    const std::vector<std::string> ns{"MiXed", "", "a.b"};
    auto plan = make<Show>(session, output, catalog, ns, true, true, std::nullopt);
    auto role = access.cast<const Role>(plan);
    check(plugin->calls == 0 && plan->output() == output && plan->catalog() == catalog && plan->name_space() == ns &&
        plan->user_scope() && plan->system_scope() && !plan->pattern(), "six raw source fields retain identity/order/case/duplicates and None");
    check(role && role->spark_plan() == plan && plan->children().empty() && plan->expressions().size() == 2 &&
        plan->produced_attributes() == plan->output_set() && plan->references().empty(), "ShowFunctions retains real source leaf/command roles and output-only expressions");
    check(plan->output_ordering().empty() && plan->required_child_distribution().empty() && plan->required_child_ordering().empty() &&
        plan->metrics().empty() && !plan->supports_columnar() && access.cast<const c::UnknownPartitioning>(plan->output_partitioning())->num_partitions() == 0,
        "listing definition preserves inherited leaf requirements and SparkPlan defaults");
    auto clone = access.cast<const Show>(plan->clone());
    auto same = make<Show>(session, output, catalog, ns, true, true, std::nullopt);
    check(clone && clone != plan && clone->catalog() == catalog && clone->session() == session && clone->name_space() == ns &&
        clone->user_scope() && clone->system_scope() && !clone->pattern() && clone->fast_equals(*plan) &&
        same->fast_equals(*plan) && same->hash_code() == plan->hash_code(), "clone and same fields retain concrete type, six-field key and inherited Session");
    check(!make<Show>(session, e::SparkPlan::Attributes{attr}, catalog, ns, true, true, std::nullopt)->fast_equals(*plan) &&
        !make<Show>(session, output, access.cast<const c::FunctionCatalog>(make<DefinitionFunctionCatalog>("functions")), ns, true, true, std::nullopt)->fast_equals(*plan) &&
        !make<Show>(session, output, catalog, std::vector<std::string>{"a.b", "", "MiXed"}, true, true, std::nullopt)->fast_equals(*plan) &&
        !make<Show>(session, output, catalog, ns, false, true, std::nullopt)->fast_equals(*plan) &&
        !make<Show>(session, output, catalog, ns, true, false, std::nullopt)->fast_equals(*plan) &&
        !make<Show>(session, output, catalog, ns, true, true, std::string{})->fast_equals(*plan), "each of six source case fields independently participates in equality");
    auto empty_pattern = make<Show>(session, output, catalog, ns, true, true, std::string{});
    auto star_pattern = make<Show>(session, output, catalog, ns, true, true, std::string("*"));
    check(empty_pattern->pattern() && empty_pattern->pattern()->empty() && !empty_pattern->fast_equals(*star_pattern) &&
        !star_pattern->fast_equals(*plan), "None, Some(empty) and Some(star) remain distinct until the source runtime filter");
    size_t visits = 0;
    auto renamed = access.cast<const Show>(plan->map_expressions([&](const c::Expression::Ptr &) -> c::Expression::Ptr {
        ++visits; return attr->with_name("renamed_function");
    }));
    check(visits == 2 && renamed->output()[0]->name() == "renamed_function" && renamed->catalog() == catalog && renamed->name_space() == ns &&
        renamed->user_scope() && renamed->system_scope() && !renamed->pattern(), "typed expression reconstruction changes only source output slots");
    rejects<std::invalid_argument>([&] { plan->map_expressions([&](const c::Expression::Ptr &) -> c::Expression::Ptr { return make<c::Literal>(d::Value::INTEGER(1)); }); });
    auto other = make<Session>(session->native_rdd_backend());
    check(make<Show>(other, output, catalog, ns, true, true, std::nullopt)->fast_equals(*plan), "actual inherited Session stays outside the case key");
    for (bool user : {false, true}) for (bool system : {false, true}) {
        auto scoped = make<Show>(session, e::SparkPlan::Attributes{}, catalog, std::vector<std::string>{}, user, system, std::string(" a*|B "));
        check(scoped->user_scope() == user && scoped->system_scope() == system && scoped->output().empty() && scoped->name_space().empty() &&
            scoped->pattern() == std::optional<std::string>(" a*|B "), "all source scope combinations and empty fields preserve unnormalized pattern");
        for (int attempt = 0; attempt < 2; ++attempt) {
            bool mock = false;
            try { (void)scoped->execute_collect(); }
            catch (const std::logic_error &error) { mock = std::string(error.what()) == "ShowFunctionsExec execution is not implemented (definition-only translation)"; }
            check(mock, "run is explicit mock even for no scopes; failed run never becomes a fake successful empty result");
        }
    }
    check(plugin->calls == 0, "construction/copy/rewrite/mock never name/list/load the function provider");
    rejects<std::invalid_argument>([&] { make<Show>(session, output, Borrow<c::FunctionCatalog>{}, ns, true, true, std::nullopt); });
    rejects<std::invalid_argument>([&] { plan->with_new_children({plan}); });
}
void show_namespaces_definition(Borrow<Session> session) {
    using Show = e::datasources::v2::ShowNamespacesExec;
    using Role = e::datasources::v2::V2CommandExec;
    static_assert(std::is_final_v<Show> && std::is_base_of_v<Role, Show> && std::is_base_of_v<e::LeafExecNode, Show>);
    static_assert(!std::is_base_of_v<e::datasources::v2::LeafV2CommandExec, Show>);
    static_assert(std::is_convertible_v<const Show *, const e::SparkPlan *> && std::is_convertible_v<const Show *, const e::PlanningHeapObject *>);
    auto access = e::CurrentAccess::get();
    auto plugin = make<DefinitionNamespaceCatalog>("namespaces");
    auto catalog = access.cast<const c::SupportsNamespaces>(plugin);
    auto attr = make<c::AttributeReference>("namespace", d::LogicalType::VARCHAR, false);
    const e::SparkPlan::Attributes output{attr, attr};
    const std::vector<std::string> ns{"MiXed", "", "a.b", "MiXed"};
    auto plan = make<Show>(session, output, catalog, ns, std::nullopt);
    auto role = access.cast<const Role>(plan);
    check(plugin->calls == 0 && plan->output() == output && plan->catalog() == catalog && plan->name_space() == ns && !plan->pattern(),
        "four raw fields retain duplicate output, exact catalog and namespace sequence, and None pattern without provider reads");
    check(role && role->spark_plan() == plan && plan->children().empty() && plan->expressions().size() == 2 &&
        plan->produced_attributes() == plan->output_set() && plan->references().empty(), "ShowNamespaces is the actual V2 executable leaf, with output-only expressions");
    check(plan->output_ordering().empty() && plan->required_child_distribution().empty() && plan->required_child_ordering().empty() &&
        plan->metrics().empty() && !plan->supports_columnar() && access.cast<const c::UnknownPartitioning>(plan->output_partitioning())->num_partitions() == 0,
        "namespace listing retains source inherited leaf/default properties");
    auto clone = access.cast<const Show>(plan->clone());
    auto same = make<Show>(session, output, catalog, ns, std::nullopt);
    check(clone && clone != plan && clone->session() == session && clone->catalog() == catalog && clone->name_space() == ns && !clone->pattern() &&
        clone->fast_equals(*plan) && same->fast_equals(*plan) && same->hash_code() == plan->hash_code(), "clone retains four fields and actual native Session, with equal structural hash");
    check(!make<Show>(session, e::SparkPlan::Attributes{attr}, catalog, ns, std::nullopt)->fast_equals(*plan) &&
        !make<Show>(session, output, access.cast<const c::SupportsNamespaces>(make<DefinitionNamespaceCatalog>("namespaces")), ns, std::nullopt)->fast_equals(*plan) &&
        !make<Show>(session, output, catalog, std::vector<std::string>{"MiXed", "a.b", "", "MiXed"}, std::nullopt)->fast_equals(*plan) &&
        !make<Show>(session, output, catalog, ns, std::string{})->fast_equals(*plan), "all four source case fields independently affect equality");
    auto empty_pattern = make<Show>(session, output, catalog, ns, std::string{});
    auto star_pattern = make<Show>(session, output, catalog, ns, std::string("*"));
    check(empty_pattern->pattern() && empty_pattern->pattern()->empty() && !empty_pattern->fast_equals(*star_pattern) && !star_pattern->fast_equals(*plan),
        "None/no filter, empty and star patterns stay distinct definition values");
    size_t visits = 0;
    auto legacy = access.cast<const Show>(plan->map_expressions([&](const c::Expression::Ptr &) -> c::Expression::Ptr {
        ++visits; return attr->with_name("databaseName");
    }));
    check(visits == 2 && legacy && legacy->output()[0]->name() == "databaseName" && legacy->catalog() == catalog && legacy->name_space() == ns && !legacy->pattern(),
        "typed output rewrite preserves the source legacy discriminator without evaluating it or changing other fields");
    rejects<std::invalid_argument>([&] { plan->map_expressions([&](const c::Expression::Ptr &) -> c::Expression::Ptr { return make<c::Literal>(d::Value::INTEGER(1)); }); });
    auto other = make<Session>(session->native_rdd_backend());
    check(make<Show>(other, output, catalog, ns, std::nullopt)->fast_equals(*plan), "inherited Session is not a source case field");
    auto root = make<Show>(session, e::SparkPlan::Attributes{}, catalog, std::vector<std::string>{}, std::string(" 123*|A "));
    check(root->output().empty() && root->name_space().empty() && root->pattern() == std::optional<std::string>(" 123*|A "),
        "empty output/root namespace and raw pattern are legal definitions, not an eager output.head or catalog fallback");
    for (const auto &candidate : std::vector<Borrow<Show>>{plan, legacy, root, empty_pattern}) {
        for (int attempt = 0; attempt < 2; ++attempt) {
            bool mock = false;
            try { (void)candidate->execute_collect(); }
            catch (const std::logic_error &error) { mock = std::string(error.what()) == "ShowNamespacesExec execution is not implemented (definition-only translation)"; }
            check(mock, "namespace run remains explicit unsupported for all definition shapes and never caches empty success");
        }
    }
    check(plugin->calls == 0, "construction/copy/legacy rewrite/mock do not name/list/load the namespace provider");
    rejects<std::invalid_argument>([&] { make<Show>(session, output, Borrow<c::SupportsNamespaces>{}, ns, std::nullopt); });
    rejects<std::invalid_argument>([&] { plan->with_new_children({plan}); });
}
void hive_projection_planning(Borrow<Session> session) {
    auto access = e::CurrentAccess::get();
    const auto active = session->activate_query();
    c::PlanSchema schema;
    for (const auto *name : {"value", "unused", "part"})
        schema.fields.push_back({name, d::LogicalType::INTEGER, true, {}, {}});
    const c::CatalogTable table(c::TableIdentifier("t", "db", "spark_catalog"),
        c::CatalogTableType::EXTERNAL, c::CatalogStorageFormat{}, schema, std::string("hive"),
        {"part"}, {}, "", 0, 0, "", {}, {}, {}, {}, {}, {}, false, true, {}, {});
    const auto value = make<c::AttributeReference>("value", d::LogicalType::INTEGER, true);
    const auto unused = make<c::AttributeReference>("unused", d::LogicalType::INTEGER, true);
    const auto part = make<c::AttributeReference>("part", d::LogicalType::INTEGER, true);
    const auto relation = make<c::HiveTableRelation>(table,
        c::LogicalPlan::Attributes{value, unused}, c::LogicalPlan::Attributes{part});
    const auto condition = make<c::IsNotNull>(part);
    const auto filter = make<c::Filter>(condition, relation);
    const auto project = make<c::Project>(c::Project::ProjectList{value}, filter);
    const auto strategy = make<e::BasicOperators>();
    const auto physical = access.cast<const e::ProjectExec>(strategy->apply(project).at(0));
    check(physical && physical->output() == project->output(), "Hive projection preserves the original output identity");
    const auto residual = access.cast<const e::FilterExec>(physical->child());
    check(residual && residual->condition() == condition, "Hive pruning retains the original outer filter");
    const auto scan = access.cast<const e::hive::HiveTableScanExec>(residual->child());
    check(scan && scan->relation() == relation && scan->spark_session() == session &&
        scan->requested_attributes() == c::LogicalPlan::Attributes{value, part} &&
        scan->partition_pruning_pred() == e::SparkPlan::Expressions{condition},
        "Hive scan keeps required columns in source order and receives the partition predicate");

    const auto foreign = make<c::AttributeReference>("foreign", d::LogicalType::INTEGER, true);
    const auto incomplete = make<c::Project>(c::Project::ProjectList{value, foreign}, filter);
    const auto unpruned = access.cast<const e::ProjectExec>(strategy->apply(incomplete).at(0));
    check(unpruned && access.cast<const e::PlanLater>(unpruned->child()),
        "a missing projection reference cannot produce a pruned Hive scan candidate");
}
void describe_function_planning(Borrow<Session> original, const lemo::NativePlanningConnection &connection) {
    const auto text = make<lemo::NativeCommandStringResultRuntime>(connection);
    const auto session = make<Session>(original->native_rdd_backend(), Borrow<cmd::ViewCommandHost>{},
        Borrow<c::Analyzer>{}, text);
    auto access = e::CurrentAccess::get();
    const auto active = session->activate_query();
    const auto strategy = make<e::datasources::v2::DataSourceV2Strategy>();
    const auto info = make<c::ExpressionInfo>(std::optional<std::string>{"example.Function"}, std::string{"f"});
    const auto function = make<c::V1Function>(info);
    const auto name = c::Identifier::of({"db"}, "f");
    const auto persistent = [&](const std::string &catalog) {
        return make<c::ResolvedPersistentFunc>(
            access.cast<const c::FunctionCatalog>(make<DefinitionFunctionCatalog>(catalog)), name, function);
    };
    const auto check_description = [&](c::LogicalPlan::Ptr target, bool extended) {
        const auto plan = make<c::DescribeFunction>(target, extended);
        const auto physical = access.cast<const cmd::ExecutedCommandExec>(strategy->apply(plan).at(0));
        check(physical && physical->session() == session, "function description uses the active command session");
        const auto command = access.cast<const cmd::DescribeFunctionCommand>(physical->cmd());
        check(command && command->info() == info && command->is_extended() == extended,
            "function description preserves resolved V1 metadata and the extended flag");
        const auto result = physical->execute_collect();
        check(result->row_count() == (extended ? 4 : 3) && physical->execute_collect() == result,
            "function description emits its expected number of completed text rows");
        auto cursor = result->to_iterator();
        const auto batch = cursor->next();
        check(batch->GetValue(0, 0) == d::Value("Function: f") &&
            batch->GetValue(0, 1) == d::Value("Class: example.Function") &&
            batch->GetValue(0, 2) == d::Value("Usage: N/A."),
            "function description reads name, class and usage from ExpressionInfo");
        cursor->close();
    };
    check_description(make<c::ResolvedNonPersistentFunc>("f", function), true);
    check_description(persistent("spark_catalog"), false);

    const auto qualified_info = make<c::ExpressionInfo>(std::optional<std::string>{}, std::optional<std::string>{"Reporting"},
        std::string{"MixedCase"}, std::optional<std::string>{"_FUNC_()"}, std::string{"Details for _FUNC_."});
    const auto qualified = make<cmd::DescribeFunctionCommand>(qualified_info, true);
    const auto verify_qualified = [&](const std::string &display) {
        auto cursor = qualified->run(session)->to_iterator();
        const auto batch = cursor->next();
        check(batch->size() == 3 && batch->GetValue(0, 0) == d::Value(display) &&
            batch->GetValue(0, 1) == d::Value("Usage: MixedCase()") &&
            batch->GetValue(0, 2) == d::Value("Extended Usage:Details for MixedCase."),
            "qualified function description respects naming policy and omits the absent class");
        cursor->close();
    };
    verify_qualified("Function: spark_catalog.reporting.mixedcase");
    lemo::sql::internal::SQLConf::get()->set_conf_string("spark.sql.legacy.v1IdentifierNoCatalog", "true");
    verify_qualified("Function: reporting.mixedcase");
    rejects<e::UnsupportedQueryExecutionPath>([&] {
        strategy->apply(make<c::DescribeFunction>(persistent("external"), false));
    });
}
void resolved_sql_function_planning(Borrow<Session> session) {
    auto access = e::CurrentAccess::get();
    const auto active = session->activate_query();
    const auto strategy = make<e::datasources::v2::DataSourceV2Strategy>();
    const auto name = c::Identifier::of({"MiXed"}, "function");
    const auto declaration = [&](const std::string &catalog) {
        return make<c::CreateUserDefinedFunction>(
            make<c::ResolvedIdentifier>(make<DefinitionCatalog>(catalog), name),
            std::optional<std::string>{"x INT"}, "INT", std::optional<std::string>{"x"}, std::nullopt,
            std::optional<std::string>{"identity"}, std::optional<bool>{false}, std::optional<bool>{true},
            c::RoutineLanguage::SQL, false, true, false);
    };
    const auto physical = access.cast<const cmd::ExecutedCommandExec>(strategy->apply(declaration("spark_catalog")).at(0));
    check(bool(physical), "resolved SQL function planning uses ExecutedCommandExec");
    const auto command = access.cast<const cmd::CreateSQLFunctionCommand>(physical->cmd());
    check(command && physical->session() == session &&
        command->name().name_parts() == std::vector<std::string>{"spark_catalog", "MiXed", "function"} &&
        command->input_param_text() == std::optional<std::string>{"x INT"} && command->return_type_text() == "INT" &&
        command->expr_text() == std::optional<std::string>{"x"} && !command->query_text() &&
        command->comment() == std::optional<std::string>{"identity"} &&
        command->is_deterministic() == std::optional<bool>{false} && command->contains_sql() == std::optional<bool>{true} &&
        !command->is_temp() && !command->is_table_func() && command->ignore_if_exists() && !command->replace(),
        "resolved SQL function planning preserves its declaration metadata and activity scope");
    rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(declaration("external")); });
}
void create_view_resolution() {
    auto access = e::CurrentAccess::get();
    const auto rule = make<cmd::ResolveViewCommands>();
    const auto query = make<c::OneRowRelation>();
    const c::CreateView::UserSpecifiedColumns columns{{"col", std::string{"column comment"}}};
    const c::CreateView::Properties properties{{"key", "value"}};
    const auto declaration = [&](const std::string &catalog, std::vector<std::string> names) {
        return make<c::CreateView>(make<c::ResolvedIdentifier>(make<DefinitionCatalog>(catalog),
            c::Identifier::of(std::move(names), "v")), columns, std::optional<std::string>{"comment"},
            std::optional<std::string>{"UTF8_BINARY"}, properties, std::optional<std::string>{"SELECT 1"},
            query, false, true, c::ViewSchemaMode::Binding);
    };
    const auto original = declaration("spark_catalog", {"db"});
    const auto rewritten = rule->apply(original);
    const auto command = access.cast<const cmd::CreateViewCommand>(rewritten);
    check(command && command->name() == c::TableIdentifier("v", "db", "spark_catalog") &&
        command->user_specified_columns() == columns && command->properties() == properties &&
        command->comment() == original->comment() && command->collation() == original->collation() &&
        command->original_text() == original->original_text() && command->plan() == query &&
        !command->allow_existing() && command->replace() && command->view_type() == c::ViewType::PersistedView &&
        command->view_schema_mode() == c::ViewSchemaMode::Binding && !command->is_analyzed(),
        "CREATE VIEW resolution retains the original declaration and leaves analysis to HandleSpecialCommand");
    check(rule->apply(rewritten) == rewritten, "CREATE VIEW resolution is idempotent");
    rejects<c::AnalysisException>([&] { rule->apply(declaration("external", {"db"})); });
    rejects<c::AnalysisException>([&] { rule->apply(declaration("spark_catalog", {"db", "nested"})); });
}
void alter_view_as_resolution() {
    auto access = e::CurrentAccess::get();
    const auto rule = make<cmd::ResolveViewCommands>();
    const auto query = make<c::OneRowRelation>();
    const c::CatalogTable metadata(c::TableIdentifier("v"), c::CatalogTableType::VIEW,
        c::CatalogStorageFormat{}, c::PlanSchema{}, {}, {}, {}, "owner", 0, 0, "", {}, {}, {}, {}, {}, {}, false, true, {}, {});
    const auto catalog = make<DefinitionCatalog>("spark_catalog");
    const auto persistent = make<c::ResolvedPersistentView>(catalog, c::Identifier::of({"db"}, "v"), metadata);
    const auto temporary = make<c::ResolvedTempView>(c::Identifier::of({}, "v"), metadata);
    const auto check_resolution = [&](c::LogicalPlan::Ptr view, const c::TableIdentifier &name) {
        const auto original = make<c::AlterViewAs>(view, "SELECT 1", query);
        const auto command = access.cast<const cmd::AlterViewAsCommand>(rule->apply(original));
        check(command && command->name() == name && command->query() == query &&
            command->original_text() == "SELECT 1" && !command->is_analyzed(),
            "ALTER VIEW AS carries the original query and resolved view identity into command analysis");
    };
    check_resolution(persistent, c::TableIdentifier("v", "db", "spark_catalog"));
    check_resolution(temporary, c::TableIdentifier("v"));
}
void analyzed_view_command_planning(Borrow<Session> session) {
    const auto view_host = make<ViewCommandFixture>();
    session = make<Session>(session->native_rdd_backend(), view_host);
    auto access = e::CurrentAccess::get();
    const auto active = session->activate_query();
    const auto strategy = make<e::BasicOperators>();
    const auto name = c::TableIdentifier("v", "db");
    const auto query = make<c::OneRowRelation>();
    const auto context = make<c::AnalysisContext>();
    context->values().referred_temp_function_names->insert("temporary_function");
    const auto create = make<cmd::CreateViewCommand>(name, cmd::CreateViewCommand::UserColumns{},
        std::nullopt, std::nullopt, std::map<std::string, std::string>{},
        std::optional<std::string>{"SELECT 1"}, query, false, false, c::ViewType::PersistedView);
    const auto alter = make<cmd::AlterViewAsCommand>(name, "SELECT 1", query);
    for (const auto &command : {c::LogicalPlan::Ptr(create), c::LogicalPlan::Ptr(alter)}) {
        rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(command); });
        const auto analysis_only = access.cast<const c::AnalysisOnlyCommand>(command);
        const auto analyzed = analysis_only->mark_as_analyzed(*context);
        const auto physical = access.cast<const cmd::ExecutedCommandExec>(strategy->apply(analyzed).at(0));
        check(physical && physical->cmd() == analyzed && physical->session() == session &&
            physical->output() == analyzed->output(), "analyzed view command reaches the existing command executor");
        if (access.cast<const cmd::CreateViewCommand>(analyzed))
            rejects<std::domain_error>([&] { physical->execute_collect(); });
        const auto result = physical->execute_collect();
        check(result->row_count() == 0 && result->types().empty() && physical->execute_collect() == result,
            "successful view publication returns the existing cached empty command result");
    }
    check(view_host->creates == 2 && view_host->alters == 1, "view execution retries failure and caches each success");
    const auto target = c::TableIdentifier("v", "db", "spark_catalog");
    const auto metadata = [](c::TableIdentifier name) {
        return c::CatalogTable(std::move(name), c::CatalogTableType::VIEW, c::CatalogStorageFormat{},
            c::PlanSchema{}, {}, {}, {}, "owner", 0, 0, "", {}, {}, {}, {}, {}, {}, false, true, {}, {});
    };
    const auto recursive_view = make<c::View>(metadata(target), false, query);
    const auto dependency = make<c::View>(metadata(c::TableIdentifier("dependency", "db", "spark_catalog")),
        false, recursive_view);
    const auto cyclic = make<cmd::AlterViewAsCommand>(target, "SELECT * FROM dependency", dependency, true);
    const auto cyclic_exec = access.cast<const cmd::ExecutedCommandExec>(strategy->apply(cyclic).at(0));
    check(bool(cyclic_exec), "cyclic definition must reach the host validation boundary");
    try {
        cyclic_exec->execute_collect();
        throw std::runtime_error("recursive view must reject before replacing the definition");
    } catch (const c::AnalysisException &failure) {
        check(failure.condition == "RECURSIVE_VIEW" &&
            failure.parameters.at("viewIdent") == target.quoted_string() &&
            failure.parameters.at("newPath") == target.quoted_string() + " -> " +
                c::TableIdentifier("dependency", "db", "spark_catalog").quoted_string() + " -> " + target.quoted_string(),
            "recursive view error preserves the catalog cycle");
    }
    check(view_host->alters == 1, "a recursive definition cannot replace the original view");

}
void resolved_view_command_planning(Borrow<Session> session) {
    auto access = e::CurrentAccess::get();
    const auto active = session->activate_query();
    const auto strategy = make<e::datasources::v2::DataSourceV2Strategy>();
    const auto catalog = make<DefinitionCatalog>("spark_catalog");
    const auto ns = make<c::ResolvedNamespace>(catalog, std::vector<std::string>{"MiXed"},
        c::ResolvedNamespace::Properties{});
    const auto show = make<c::ShowViews>(ns, std::optional<std::string>{"a*"});
    const auto show_pp = access.cast<const cmd::ExecutedCommandExec>(strategy->apply(show).at(0));
    check(bool(show_pp), "view strategy must return ExecutedCommandExec");
    const auto show_cmd = access.cast<const cmd::ShowViewsCommand>(show_pp->cmd());
    check(show_cmd && show_pp->session() == session && show_cmd->database_name() == "MiXed" &&
        show_cmd->table_identifier_pattern() == std::optional<std::string>{"a*"} && show_pp->output() == show->output(),
        "SHOW VIEWS planning hands the original output identities and pattern to the V1 command");

    const auto ident = c::Identifier::of({"MiXed"}, "V");
    const auto drop = make<c::DropView>(make<c::ResolvedIdentifier>(catalog, ident), true);
    const auto drop_pp = access.cast<const cmd::ExecutedCommandExec>(strategy->apply(drop).at(0));
    check(bool(drop_pp), "view strategy must return ExecutedCommandExec");
    const auto drop_cmd = access.cast<const cmd::DropTableCommand>(drop_pp->cmd());
    check(drop_cmd && drop_cmd->is_view() && drop_cmd->if_exists() && !drop_cmd->purge() &&
        drop_cmd->table_name() == c::TableIdentifier("V", "MiXed", "spark_catalog"),
        "DROP VIEW planning retains the qualified identity and uses the non-purge view command");

    const auto temp = make<c::DropView>(make<c::ResolvedIdentifier>(c::FakeSystemCatalog::instance(), ident), false);
    const auto temp_pp = access.cast<const cmd::ExecutedCommandExec>(strategy->apply(temp).at(0));
    check(bool(temp_pp), "view strategy must return ExecutedCommandExec");
    const auto temp_cmd = access.cast<const cmd::DropTempViewCommand>(temp_pp->cmd());
    check(bool(temp_cmd), "DROP VIEW of a temporary identity uses the temporary view command");
}
void show_tables_definition(Borrow<Session> session) {
    using Show = e::datasources::v2::ShowTablesExec;
    using Role = e::datasources::v2::V2CommandExec;
    static_assert(std::is_final_v<Show> && std::is_base_of_v<Role, Show> && std::is_base_of_v<e::LeafExecNode, Show>);
    static_assert(!std::is_base_of_v<e::datasources::v2::LeafV2CommandExec, Show>);
    static_assert(std::is_convertible_v<const Show *, const e::SparkPlan *> && std::is_convertible_v<const Show *, const e::PlanningHeapObject *>);
    auto access = e::CurrentAccess::get();
    auto plugin = make<DefinitionTableCatalog>("tables");
    auto catalog = access.cast<const c::TableCatalog>(plugin);
    auto ns_attr = make<c::AttributeReference>("namespace", d::LogicalType::VARCHAR, false);
    auto table_attr = make<c::AttributeReference>("tableName", d::LogicalType::VARCHAR, false);
    auto temporary_attr = make<c::AttributeReference>("isTemporary", d::LogicalType::BOOLEAN, false);
    const e::SparkPlan::Attributes output{ns_attr, table_attr, temporary_attr};
    const std::vector<std::string> ns{"MiXed", "", "a.b", "MiXed"};
    auto plan = make<Show>(session, output, catalog, ns, std::nullopt);
    auto role = access.cast<const Role>(plan);
    check(plugin->calls == 0 && plan->output() == output && plan->catalog() == catalog && plan->name_space() == ns && !plan->pattern(),
        "ShowTables preserves output, actual TableCatalog, exact namespace sequence and None without provider lookup");
    check(role && role->spark_plan() == plan && plan->children().empty() && plan->expressions().size() == 3 &&
        plan->references().empty() && plan->produced_attributes() == plan->output_set(), "ShowTables has one actual leaf/command root and output-only expressions");
    check(plan->output_ordering().empty() && plan->required_child_distribution().empty() && plan->required_child_ordering().empty() &&
        plan->metrics().empty() && !plan->supports_columnar() && access.cast<const c::UnknownPartitioning>(plan->output_partitioning())->num_partitions() == 0,
        "ShowTables preserves source inherited leaf/SparkPlan defaults");
    auto clone = access.cast<const Show>(plan->clone());
    auto same = make<Show>(session, output, catalog, ns, std::nullopt);
    check(clone && clone != plan && clone->session() == session && clone->catalog() == catalog && clone->name_space() == ns && !clone->pattern() &&
        clone->fast_equals(*plan) && same->fast_equals(*plan) && same->hash_code() == plan->hash_code(), "clone retains all four case fields and inherited native Session");
    check(!make<Show>(session, e::SparkPlan::Attributes{table_attr, ns_attr, temporary_attr}, catalog, ns, std::nullopt)->fast_equals(*plan) &&
        !make<Show>(session, output, access.cast<const c::TableCatalog>(make<DefinitionTableCatalog>("tables")), ns, std::nullopt)->fast_equals(*plan) &&
        !make<Show>(session, output, catalog, std::vector<std::string>{"MiXed", "a.b", "", "MiXed"}, std::nullopt)->fast_equals(*plan) &&
        !make<Show>(session, output, catalog, ns, std::string{})->fast_equals(*plan), "each of four source fields independently contributes to structural equality");
    auto empty_pattern = make<Show>(session, output, catalog, ns, std::string{});
    auto star_pattern = make<Show>(session, output, catalog, ns, std::string("*"));
    check(empty_pattern->pattern() && empty_pattern->pattern()->empty() && !empty_pattern->fast_equals(*star_pattern) && !star_pattern->fast_equals(*plan),
        "None, empty and star remain separate source pattern fields");
    size_t visits = 0;
    auto renamed = access.cast<const Show>(plan->map_expressions([&](const c::Expression::Ptr &expr) -> c::Expression::Ptr {
        ++visits; auto attribute = access.cast<const c::Attribute>(expr); return attribute->with_name(attribute->name() + "_renamed");
    }));
    check(visits == 3 && renamed && renamed->output()[1]->name() == "tableName_renamed" && renamed->output()[2]->data_type() == d::LogicalType::BOOLEAN &&
        renamed->catalog() == catalog && renamed->name_space() == ns && !renamed->pattern(), "typed result rewrite preserves catalog/namespace/pattern and each output type");
    rejects<std::invalid_argument>([&] { plan->map_expressions([&](const c::Expression::Ptr &) -> c::Expression::Ptr { return make<c::Literal>(d::Value::INTEGER(1)); }); });
    check(make<Show>(session, e::SparkPlan::Attributes{table_attr, table_attr}, catalog, ns, std::nullopt)->output().size() == 2,
        "definition does not impose runtime three-column schema or discard duplicate attribute slots");
    auto other = make<Session>(session->native_rdd_backend());
    check(make<Show>(other, output, catalog, ns, std::nullopt)->fast_equals(*plan), "inherited Session stays outside the four-field case key");
    for (const std::string name : {"spark_catalog", "third_party"}) {
        auto scoped_plugin = make<DefinitionTableCatalog>(name);
        auto root = make<Show>(session, e::SparkPlan::Attributes{}, access.cast<const c::TableCatalog>(scoped_plugin), std::vector<std::string>{}, std::string(" a*|B "));
        check(root->output().empty() && root->name_space().empty() && root->pattern() == std::optional<std::string>(" a*|B "),
            "empty root namespace/output and raw pattern are legal definitions for either catalog name");
        for (int attempt = 0; attempt < 2; ++attempt) {
            bool mock = false;
            try { (void)root->execute_collect(); }
            catch (const std::logic_error &error) { mock = std::string(error.what()) == "ShowTablesExec execution is not implemented (definition-only translation)"; }
            check(mock, "listing mock is explicit and not cached as empty success for session or non-session catalog");
        }
        check(scoped_plugin->calls == 0, "mock does not list/name the provider or classify a session catalog eagerly");
    }
    check(plugin->calls == 0, "construction/copy/rewrite do not list/load/name the table catalog");
    rejects<std::invalid_argument>([&] { make<Show>(session, output, Borrow<c::TableCatalog>{}, ns, std::nullopt); });
    rejects<std::invalid_argument>([&] { plan->with_new_children({plan}); });
}
void show_tables_extended_definition(Borrow<Session> session) {
    using Show = e::datasources::v2::ShowTablesExtendedExec;
    using Plain = e::datasources::v2::ShowTablesExec;
    using Role = e::datasources::v2::V2CommandExec;
    static_assert(std::is_final_v<Show> && std::is_base_of_v<Role, Show> && std::is_base_of_v<e::LeafExecNode, Show>);
    static_assert(!std::is_base_of_v<Plain, Show> && !std::is_base_of_v<e::datasources::v2::LeafV2CommandExec, Show>);
    static_assert(std::is_convertible_v<const Show *, const e::SparkPlan *> && std::is_convertible_v<const Show *, const e::PlanningHeapObject *>);
    static_assert(std::is_same_v<decltype(std::declval<const Show &>().pattern()), const std::string &>);
    auto access = e::CurrentAccess::get();
    auto plugin = make<DefinitionTableCatalog>("extended");
    auto catalog = access.cast<const c::TableCatalog>(plugin);
    auto ns_attr = make<c::AttributeReference>("namespace", d::LogicalType::VARCHAR, false);
    auto name_attr = make<c::AttributeReference>("tableName", d::LogicalType::VARCHAR, false);
    auto temp_attr = make<c::AttributeReference>("isTemporary", d::LogicalType::BOOLEAN, false);
    auto info_attr = make<c::AttributeReference>("information", d::LogicalType::VARCHAR, false);
    const e::SparkPlan::Attributes output{ns_attr, name_attr, temp_attr, info_attr};
    const std::vector<std::string> ns{"MiXed", "", "a.b", "MiXed"};
    const std::string pattern = " a*|B ";
    auto plan = make<Show>(session, output, catalog, ns, pattern);
    auto role = access.cast<const Role>(plan);
    check(plugin->calls == 0 && plan->output() == output && plan->catalog() == catalog && plan->name_space() == ns && plan->pattern() == pattern,
        "extended listing retains four raw source fields and mandatory unnormalized String pattern without provider access");
    check(role && role->spark_plan() == plan && plan->children().empty() && plan->expressions().size() == 4 &&
        plan->references().empty() && plan->produced_attributes() == plan->output_set(), "extended table listing is a distinct actual V2 executable leaf with output-only expressions");
    check(plan->output_ordering().empty() && plan->required_child_distribution().empty() && plan->required_child_ordering().empty() &&
        plan->metrics().empty() && !plan->supports_columnar() && access.cast<const c::UnknownPartitioning>(plan->output_partitioning())->num_partitions() == 0,
        "ShowTablesExtended preserves source inherited SparkPlan/leaf properties");
    auto clone = access.cast<const Show>(plan->clone());
    auto same = make<Show>(session, output, catalog, ns, pattern);
    check(clone && clone != plan && clone->session() == session && clone->catalog() == catalog && clone->name_space() == ns && clone->pattern() == pattern &&
        clone->fast_equals(*plan) && same->fast_equals(*plan) && same->hash_code() == plan->hash_code(), "clone retains concrete type, four source fields and inherited Session");
    check(!make<Show>(session, e::SparkPlan::Attributes{name_attr, ns_attr, temp_attr, info_attr}, catalog, ns, pattern)->fast_equals(*plan) &&
        !make<Show>(session, output, access.cast<const c::TableCatalog>(make<DefinitionTableCatalog>("extended")), ns, pattern)->fast_equals(*plan) &&
        !make<Show>(session, output, catalog, std::vector<std::string>{"MiXed", "a.b", "", "MiXed"}, pattern)->fast_equals(*plan) &&
        !make<Show>(session, output, catalog, ns, std::string{})->fast_equals(*plan), "all four source case fields independently contribute to equality");
    auto empty = make<Show>(session, e::SparkPlan::Attributes{}, catalog, std::vector<std::string>{}, std::string{});
    auto star = make<Show>(session, e::SparkPlan::Attributes{}, catalog, std::vector<std::string>{}, std::string("*"));
    check(empty->pattern().empty() && !empty->fast_equals(*star) && empty->output().empty() && empty->name_space().empty(),
        "empty String pattern/root namespace/output remain literal source definitions, not optional/default values");
    size_t visits = 0;
    auto mapped = access.cast<const Show>(plan->map_expressions([&](const c::Expression::Ptr &expr) -> c::Expression::Ptr {
        ++visits; auto attribute = access.cast<const c::Attribute>(expr); return attribute->with_name(attribute->name() + "_mapped");
    }));
    check(visits == 4 && mapped && mapped->output()[2]->data_type() == d::LogicalType::BOOLEAN && mapped->output()[3]->name() == "information_mapped" &&
        mapped->catalog() == catalog && mapped->name_space() == ns && mapped->pattern() == pattern, "typed expression reconstruction changes only the four output descriptions");
    rejects<std::invalid_argument>([&] { plan->map_expressions([&](const c::Expression::Ptr &) -> c::Expression::Ptr { return make<c::Literal>(d::Value::INTEGER(1)); }); });
    auto other = make<Session>(session->native_rdd_backend());
    check(make<Show>(other, output, catalog, ns, pattern)->fast_equals(*plan), "actual inherited Session does not become an extended-listing case field");
    check(make<Show>(session, e::SparkPlan::Attributes{info_attr, info_attr}, catalog, ns, pattern)->output().size() == 2,
        "definition preserves duplicate output slots without imposing runtime four-column width");
    for (const auto &candidate : std::vector<Borrow<Show>>{plan, empty, star}) {
        for (int attempt = 0; attempt < 2; ++attempt) {
            bool mock = false;
            try { (void)candidate->execute_collect(); }
            catch (const std::logic_error &error) { mock = std::string(error.what()) == "ShowTablesExtendedExec execution is not implemented (definition-only translation)"; }
            check(mock, "extended run explicitly rejects before details/temp views and never caches fake empty success");
        }
    }
    check(plugin->calls == 0, "constructor/copy/map/mock do not list/load/name the provider or format table details");
    rejects<std::invalid_argument>([&] { make<Show>(session, output, Borrow<c::TableCatalog>{}, ns, pattern); });
    rejects<std::invalid_argument>([&] { plan->with_new_children({plan}); });
}
void refresh_table_definition(Borrow<Session> session) {
    using Refresh = e::datasources::v2::RefreshTableExec;
    static_assert(std::is_base_of_v<e::datasources::v2::LeafV2CommandExec, Refresh>);
    static_assert(!std::is_base_of_v<e::SparkPlan, e::UnitFunction0>);
    auto access = e::CurrentAccess::get();
    auto catalog = make<DefinitionTableCatalog>("catalog");
    auto capability = access.cast<const c::TableCatalog>(catalog);
    auto callback = make<DefinitionUnitFunction>(catalog);
    auto ident = c::Identifier::of({"a.b", "MixedCase"}, "TableName");
    auto plan = make<Refresh>(session, capability, ident, callback);
    check(access.same_identity(plan->catalog(), catalog) && plan->ident()->equals(*ident) &&
        plan->refresh_cache() == callback && callback->captured_catalog() == catalog && callback->to_string() == "<function0>" &&
        plan->children().empty() && plan->output().empty() && plan->expressions().empty() &&
        plan->produced_attributes().empty() && plan->references().empty(),
        "RefreshTable preserves catalog capability, identifier value, traced function identity and empty command contracts");
    auto copied = access.cast<const Refresh>(plan->clone());
    check(copied && copied->fast_equals(*plan) && copied->hash_code() == plan->hash_code() &&
        access.same_identity(copied->catalog(), catalog) && copied->ident()->equals(*ident) &&
        copied->refresh_cache() == callback && copied->session() == session,
        "RefreshTable clone retains identifier value, function/catalog identities and inherited Session");
    auto same = make<Refresh>(session, capability, c::Identifier::of({"a.b", "MixedCase"}, "TableName"), callback);
    auto other_catalog = make<DefinitionTableCatalog>("catalog");
    auto other_identity = make<Refresh>(session, access.cast<const c::TableCatalog>(other_catalog), ident, callback);
    auto other_ident = make<Refresh>(session, capability, c::Identifier::of({"a", "b", "MixedCase"}, "TableName"), callback);
    auto other_case = make<Refresh>(session, capability, c::Identifier::of({"a.b", "MixedCase"}, "tablename"), callback);
    auto another_function = make<DefinitionUnitFunction>(catalog);
    auto other_callback = make<Refresh>(session, capability, ident, another_function);
    check(same->fast_equals(*plan) && same->hash_code() == plan->hash_code() &&
        !other_identity->fast_equals(*plan) && !other_ident->fast_equals(*plan) &&
        !other_case->fast_equals(*plan) && !other_callback->fast_equals(*plan),
        "RefreshTable compares identifier values and catalog/function identities without merging equivalent callback bodies");
    int expression_visits = 0;
    auto mapped = plan->map_expressions([&](const c::Expression::Ptr &expression) { ++expression_visits; return expression; });
    check(expression_visits == 0 && mapped->fast_equals(*plan), "RefreshTable fields are not expressions");
    check(catalog->calls == 0 && callback->calls == 0, "RefreshTable definition does not invoke providers");
    const auto result = plan->execute_collect();
    check(result->row_count() == 0 && plan->execute_collect() == result &&
        catalog->calls == 1 && callback->calls == 1 && other_catalog->calls == 0 && another_function->calls == 0,
        "RefreshTable invalidates and refreshes once per successful command result");
    auto failing_catalog = make<DefinitionTableCatalog>("failing");
    auto failing_callback = make<DefinitionUnitFunction>(failing_catalog);
    auto retry = make<Refresh>(session, access.cast<const c::TableCatalog>(failing_catalog), ident, failing_callback);
    failing_catalog->reject_invalidate = true;
    rejects<std::domain_error>([&] { retry->execute_collect(); });
    check(failing_callback->calls == 0, "invalidation failure never refreshes cache or publishes success");
    failing_catalog->reject_invalidate = false;
    failing_callback->reject_apply = true;
    rejects<std::domain_error>([&] { retry->execute_collect(); });
    check(failing_callback->calls == 1, "callback failure propagates without caching an empty success");
    failing_callback->reject_apply = false;
    const auto recovered = retry->execute_collect();
    check(recovered->row_count() == 0 && retry->execute_collect() == recovered && failing_callback->calls == 2,
        "failed refresh remains retryable and only successful result is cached");
    rejects<std::invalid_argument>([&] { make<Refresh>(session, Borrow<c::TableCatalog>{}, ident, callback); });
    rejects<std::invalid_argument>([&] { make<Refresh>(session, capability, std::shared_ptr<const c::Identifier>{}, callback); });
    rejects<std::invalid_argument>([&] { make<Refresh>(session, capability, ident, e::UnitFunction0::Ptr{}); });
}
void drop_table_definition(Borrow<Session> session) {
    using Drop = e::datasources::v2::DropTableExec;
    static_assert(std::is_base_of_v<e::datasources::v2::LeafV2CommandExec, Drop>);
    static_assert(std::is_same_v<decltype(std::declval<const Drop &>().run()), e::CollectedPlanResult::Ptr>,
        "DropTable source run is public, unlike most other V2 commands");
    auto access = e::CurrentAccess::get();
    auto catalog = make<DefinitionTableCatalog>("catalog");
    auto capability = access.cast<const c::TableCatalog>(catalog);
    auto callback = make<DefinitionUnitFunction>(catalog);
    auto ident = c::Identifier::of({"a.b", "MixedCase"}, "TableName");
    auto plan = make<Drop>(session, capability, ident, true, true, callback);
    check(access.same_identity(plan->catalog(), catalog) && plan->ident()->equals(*ident) &&
        plan->if_exists() && plan->purge() && plan->invalidate_cache() == callback &&
        plan->children().empty() && plan->output().empty() && plan->expressions().empty() &&
        plan->produced_attributes().empty() && plan->references().empty(),
        "DropTable preserves its five source fields and empty leaf/output/expression contracts");
    auto copied = access.cast<const Drop>(plan->clone());
    check(copied && copied->fast_equals(*plan) && copied->hash_code() == plan->hash_code() &&
        access.same_identity(copied->catalog(), catalog) && copied->ident()->equals(*ident) &&
        copied->if_exists() && copied->purge() && copied->invalidate_cache() == callback && copied->session() == session,
        "DropTable clone keeps both flags, callback/catalog identities, identifier value and inherited Session");
    auto same = make<Drop>(session, capability, c::Identifier::of({"a.b", "MixedCase"}, "TableName"), true, true, callback);
    auto other_catalog = make<DefinitionTableCatalog>("catalog");
    auto other_identity = make<Drop>(session, access.cast<const c::TableCatalog>(other_catalog), ident, true, true, callback);
    auto other_ident = make<Drop>(session, capability, c::Identifier::of({"a", "b", "MixedCase"}, "TableName"), true, true, callback);
    auto another_function = make<DefinitionUnitFunction>(catalog);
    auto other_callback = make<Drop>(session, capability, ident, true, true, another_function);
    check(same->fast_equals(*plan) && same->hash_code() == plan->hash_code() &&
        !other_identity->fast_equals(*plan) && !other_ident->fast_equals(*plan) && !other_callback->fast_equals(*plan),
        "DropTable compares identifiers by value and catalog/invalidation callbacks by identity");
    for (bool if_exists : {false, true}) for (bool purge : {false, true}) {
        auto variant = make<Drop>(session, capability, ident, if_exists, purge, callback);
        check(variant->if_exists() == if_exists && variant->purge() == purge &&
            variant->fast_equals(*plan) == (if_exists && purge), "DropTable ifExists and purge remain independent source parameters");

    }
    int expression_visits = 0;
    auto mapped = plan->map_expressions([&](const c::Expression::Ptr &expression) { ++expression_visits; return expression; });
    check(expression_visits == 0 && mapped->fast_equals(*plan), "DropTable has no expression-valued constructor fields");
    check(plan->execute_collect()->row_count() == 0 && callback->calls == 0 &&
        catalog->drop_calls == 0 && catalog->purge_calls == 0, "IF EXISTS skips invalidation and deletion when absent");
    auto required = make<Drop>(session, capability, ident, false, false, callback);
    rejects<c::NoSuchTableException>([&] { (void)required->execute_collect(); });
    catalog->exists_for_drop = true;
    auto drop = make<Drop>(session, capability, ident, false, false, callback);
    auto purge = make<Drop>(session, capability, ident, false, true, callback);
    const auto ordinary = drop->execute_collect();
    check(ordinary->row_count() == 0 && drop->execute_collect() == ordinary &&
        catalog->drop_calls == 1 && catalog->purge_calls == 0 && callback->calls == 1,
        "ordinary drop invalidates once before dispatch");
    check(purge->execute_collect()->row_count() == 0 && catalog->drop_calls == 1 &&
        catalog->purge_calls == 1 && callback->calls == 2 && other_catalog->calls == 0,
        "purge dispatch remains distinct from ordinary drop");
    auto failing_callback = make<DefinitionUnitFunction>(catalog);
    failing_callback->reject_apply = true;
    auto blocked = make<Drop>(session, capability, ident, false, false, failing_callback);
    rejects<std::domain_error>([&] { blocked->execute_collect(); });
    check(catalog->drop_calls == 1 && catalog->purge_calls == 1,
        "failed invalidation callback prevents both deletion methods");
    failing_callback->reject_apply = false;
    check(blocked->execute_collect()->row_count() == 0 && catalog->drop_calls == 2,
        "failed invalidation does not cache success or prevent later authorized drop");
    rejects<std::invalid_argument>([&] { make<Drop>(session, Borrow<c::TableCatalog>{}, ident, false, false, callback); });
    rejects<std::invalid_argument>([&] { make<Drop>(session, capability, std::shared_ptr<const c::Identifier>{}, false, false, callback); });
    rejects<std::invalid_argument>([&] { make<Drop>(session, capability, ident, false, false, e::UnitFunction0::Ptr{}); });
}
class DefinitionTruncatableTable final : public c::Table, public c::TruncatableTable {
    using GCArgs = std::tuple<std::string, bool>;
    friend struct c::NodeFactory<DefinitionTruncatableTable>;
    static GCArgs prepare(e::PlanningOwnerAccess &, std::string name, bool result) { return {std::move(name), result}; }
public:
    DefinitionTruncatableTable(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : Table(access), fields_(std::move(args)) {}
    std::string name() const override { ++metadata_reads; return fields_.get<0>(); }
    c::PlanSchema schema() const override { ++metadata_reads; return {}; }
    std::set<c::TableCapability> capabilities() const override { ++metadata_reads; return {}; }
    bool truncate_table() const override { ++truncate_calls; if (reject_truncate) throw std::domain_error("fixture truncate failure"); return fields_.get<1>(); }
    mutable bool reject_truncate = false;
    void Trace(cppgc::Visitor *visitor) const override { Table::Trace(visitor); TruncatableTable::Trace(visitor); fields_.Trace(visitor); }
    mutable int metadata_reads = 0, truncate_calls = 0;
private:
    c::PlanningFields<std::string, bool> fields_;
};
void truncate_table_definition(Borrow<Session> session) {
    using Truncate = e::datasources::v2::TruncateTableExec;
    static_assert(std::is_base_of_v<e::datasources::v2::LeafV2CommandExec, Truncate>);
    auto access = e::CurrentAccess::get();
    auto table = make<DefinitionTruncatableTable>("table", true);
    auto capability = access.cast<const c::TruncatableTable>(table);
    auto capture = make<DefinitionTableCatalog>("callback_capture");
    auto callback = make<DefinitionUnitFunction>(capture);
    auto plan = make<Truncate>(session, capability, callback);
    check(access.same_identity(plan->table(), table) && plan->refresh_cache() == callback &&
        plan->children().empty() && plan->output().empty() && plan->expressions().empty() &&
        plan->produced_attributes().empty() && plan->references().empty(),
        "TruncateTable preserves table capability, refresh function and empty leaf/output/expression contracts");
    auto copied = access.cast<const Truncate>(plan->clone());
    check(copied && copied->fast_equals(*plan) && copied->hash_code() == plan->hash_code() &&
        access.same_identity(copied->table(), table) && copied->refresh_cache() == callback && copied->session() == session,
        "TruncateTable clone preserves both source object identities and inherited Session");
    auto same = make<Truncate>(session, capability, callback);
    auto other_table = make<DefinitionTruncatableTable>("table", false);
    auto other_identity = make<Truncate>(session, access.cast<const c::TruncatableTable>(other_table), callback);
    auto another_function = make<DefinitionUnitFunction>(capture);
    auto other_callback = make<Truncate>(session, capability, another_function);
    check(same->fast_equals(*plan) && same->hash_code() == plan->hash_code() &&
        !other_identity->fast_equals(*plan) && !other_callback->fast_equals(*plan),
        "TruncateTable structural equality includes independent table and callback identities");
    int expression_visits = 0;
    auto mapped = plan->map_expressions([&](const c::Expression::Ptr &expression) { ++expression_visits; return expression; });
    check(expression_visits == 0 && mapped->fast_equals(*plan), "TruncateTable table and function fields are not expressions");
    check(table->truncate_calls == 0 && other_table->truncate_calls == 0 && callback->calls == 0,
        "TruncateTable definition does not invoke providers");
    const auto result = plan->execute_collect();
    check(result->row_count() == 0 && plan->execute_collect() == result && table->truncate_calls == 1 &&
        callback->calls == 1, "TruncateTable refreshes once after successful truncation");
    check(other_identity->execute_collect()->row_count() == 0 && other_table->truncate_calls == 1 &&
        callback->calls == 1 && another_function->calls == 0 && capture->calls == 0,
        "TruncateTable returns an empty result without refreshing when the provider returns false");
    auto failing_table = make<DefinitionTruncatableTable>("failure", true);
    auto failing_callback = make<DefinitionUnitFunction>(capture);
    auto retry = make<Truncate>(session, access.cast<const c::TruncatableTable>(failing_table), failing_callback);
    failing_table->reject_truncate = true;
    rejects<std::domain_error>([&] { retry->execute_collect(); });
    check(failing_table->truncate_calls == 1 && failing_callback->calls == 0,
        "provider failure skips refresh and cannot publish a command result");
    failing_table->reject_truncate = false;
    failing_callback->reject_apply = true;
    rejects<std::domain_error>([&] { retry->execute_collect(); });
    check(failing_table->truncate_calls == 2 && failing_callback->calls == 1,
        "refresh failure propagates after the provider side effect without caching success");
    failing_callback->reject_apply = false;
    const auto recovered = retry->execute_collect();
    check(recovered->row_count() == 0 && retry->execute_collect() == recovered &&
        failing_table->truncate_calls == 3 && failing_callback->calls == 2,
        "retry repeats the uncached provider operation; only successful completion is reused");
    rejects<std::invalid_argument>([&] { make<Truncate>(session, Borrow<c::TruncatableTable>{}, callback); });
    rejects<std::invalid_argument>([&] { make<Truncate>(session, capability, e::UnitFunction0::Ptr{}); });
}
class DefinitionV1SessionCatalog final : public c::SessionCatalog {
    struct GCArgs { BaseGCArgs base; };
    friend struct c::NodeFactory<DefinitionV1SessionCatalog>;
    static GCArgs prepare(e::PlanningOwnerAccess &access) { return {prepare_base(access)}; }
public:
    DefinitionV1SessionCatalog(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : SessionCatalog(access, std::move(args.base)) {}
    std::string get_current_database() const override { return "default"; }
    void set_current_database(const std::string &) const override { throw std::logic_error("definition fixture has no catalog mutation"); }
    void set_current_database_with_name_check(const std::string &, const std::function<void(const std::string &)> &) const override {
        throw std::logic_error("definition fixture has no namespace mutation");
    }
};
class RefreshPathFixture final : public e::CacheManagerHost {
    using GCArgs = std::tuple<>;
    friend struct c::NodeFactory<RefreshPathFixture>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    RefreshPathFixture(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : CacheManagerHost(access) {}
    e::QualifiedCachePath qualify_path(SessionPtr session, const std::string &path) const override {
        check(session == e::QueryExecutionSession::active_session(), "refresh path qualification uses the command session");
        ++calls;
        requested_path = path;
        if (reject_path) throw std::invalid_argument("fixture rejected path");
        return {"fixture-filesystem", {"qualified"}};
    }
    mutable int calls = 0;
    mutable bool reject_path = false;
    mutable std::string requested_path;
};

void refresh_resource_command_execution(Borrow<Session> original) {
    const auto host = make<RefreshPathFixture>();
    const auto session = make<Session>(original->native_rdd_backend(), Borrow<cmd::ViewCommandHost>{},
        Borrow<c::Analyzer>{}, Borrow<cmd::CommandStringResultRuntime>{}, host);
    const auto active = session->activate_query();
    check(session->cache_manager()->is_empty(), "refresh fixture starts with an empty cache");
    const auto strategy = make<e::BasicOperators>();
    const auto logical = make<e::datasources::RefreshResource>("/a///b with space");
    const auto physical = strategy->apply(logical).at(0);
    check(host->calls == 0, "planning REFRESH does not qualify paths");
    const auto result = physical->execute_collect();
    check(result->row_count() == 0 && physical->execute_collect() == result && host->calls == 1 &&
        host->requested_path == logical->path(), "REFRESH sends the original path to the cache manager once");
    const auto failed = strategy->apply(logical).at(0);
    host->reject_path = true;
    rejects<std::invalid_argument>([&] { (void)failed->execute_collect(); });
}
class DefinitionCatalogManager final : public c::CatalogManager {
    struct GCArgs { BaseGCArgs base; };
    friend struct c::NodeFactory<DefinitionCatalogManager>;
    static GCArgs prepare(e::PlanningOwnerAccess &access) {
        return {prepare_base(access, make<DefinitionCatalog>("spark_catalog"), make<DefinitionV1SessionCatalog>(), make<c::CatalogManagerSettings>())};
    }
public:
    DefinitionCatalogManager(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : CatalogManager(access, std::move(args.base)) {}
    Borrow<c::CatalogPlugin> current_catalog() const override { ++calls; return v2_session_catalog(); }
    std::vector<std::string> current_namespace() const override { ++calls; return namespace_argument; }
    void set_current_catalog(const std::string &name) const override {
        ++calls;
        catalog_argument = name;
        mutations.emplace_back("catalog");
    }
    void set_current_namespace(std::vector<std::string> parts) const override {
        ++calls;
        if (reject_namespace) throw c::NoSuchNamespaceException(parts);
        namespace_argument = std::move(parts);
        mutations.emplace_back("namespace");
    }
    std::vector<std::string> list_catalogs(std::optional<std::string> pattern) const override {
        ++calls;
        catalog_pattern = std::move(pattern);
        return catalog_rows;
    }
    mutable std::optional<std::string> catalog_pattern;
    std::vector<std::string> catalog_rows{"catalog1", "catalog2"};
    mutable bool reject_namespace = false;
    mutable std::vector<std::string> namespace_argument;
    mutable int calls = 0;
    mutable std::vector<std::string> mutations;
    mutable std::string catalog_argument;
};
void catalog_control_command_execution(Borrow<Session> original) {
    const auto manager = make<DefinitionCatalogManager>();
    const auto analyzer = make<CatalogAnalyzer>(manager);
    const auto session = make<Session>(original->native_rdd_backend(), Borrow<cmd::ViewCommandHost>{}, analyzer);
    const auto active = session->activate_query();
    const auto logical = make<cmd::SetCatalogCommand>("named_catalog");
    const auto plan = make<e::BasicOperators>()->apply(logical).at(0);
    const auto command = e::CurrentAccess::get().cast<const cmd::ExecutedCommandExec>(plan);
    check(command && manager->calls == 0, "planning SET CATALOG does not change the session");
    const auto result = command->execute_collect();
    check(result->row_count() == 0 && command->execute_collect() == result &&
        manager->calls == 1 && manager->catalog_argument == "named_catalog",
        "SET CATALOG passes the original name to the active session once");

    const std::vector<std::string> parts{"region.with.dot", "MixedCase"};
    const auto namespace_command = make<cmd::SetNamespaceCommand>(parts);
    const auto physical = make<e::BasicOperators>()->apply(namespace_command).at(0);
    const auto set_namespace = e::CurrentAccess::get().cast<const cmd::ExecutedCommandExec>(physical);
    check(set_namespace && manager->calls == 1, "planning USE NAMESPACE does not change the session");
    const auto namespace_result = set_namespace->execute_collect();
    check(namespace_result->row_count() == 0 && set_namespace->execute_collect() == namespace_result &&
        manager->calls == 2 && manager->namespace_argument == parts &&
        manager->mutations == std::vector<std::string>{"catalog", "namespace"},
        "USE NAMESPACE preserves parts and changes only the namespace once");

    const auto missing = make<cmd::SetNamespaceCommand>(std::vector<std::string>{"missing"});
    const auto missing_plan = make<e::BasicOperators>()->apply(missing).at(0);
    manager->reject_namespace = true;
    rejects<c::NoSuchNamespaceException>([&] { (void)missing_plan->execute_collect(); });
    check(manager->namespace_argument == parts, "failed namespace changes propagate the catalog error");
}
void show_catalogs_command_execution(Borrow<Session> original, const lemo::NativePlanningConnection &connection) {
    const auto manager = make<DefinitionCatalogManager>();
    const auto analyzer = make<CatalogAnalyzer>(manager);
    const auto text = make<lemo::NativeCommandStringResultRuntime>(connection);
    const auto session = make<Session>(original->native_rdd_backend(), Borrow<cmd::ViewCommandHost>{}, analyzer, text);
    const auto active = session->activate_query();
    const auto pattern = std::optional<std::string>{"Catalog*|extra"};
    const auto logical = make<cmd::ShowCatalogsCommand>(pattern);
    const auto plan = make<e::BasicOperators>()->apply(logical).at(0);
    check(plan->output() == logical->output() && manager->calls == 0,
        "SHOW CATALOGS planning retains its output and does not list catalogs");
    const auto result = plan->execute_collect();
    check(result->row_count() == 2 && plan->execute_collect() == result &&
        manager->calls == 1 && manager->catalog_pattern == pattern,
        "SHOW CATALOGS forwards the original pattern and materializes one result");
    auto cursor = result->to_iterator();
    const auto batch = cursor->next();
    check(batch && batch->GetValue(0, 0) == d::Value("catalog1") && batch->GetValue(0, 1) == d::Value("catalog2"),
        "SHOW CATALOGS returns the catalog names in manager order");
    cursor->close();
}
void show_current_namespace_command_execution(Borrow<Session> original, const lemo::NativePlanningConnection &connection) {
    const auto manager = make<DefinitionCatalogManager>();
    const auto analyzer = make<CatalogAnalyzer>(manager);
    const auto text = make<lemo::NativeCommandStringResultRuntime>(connection);
    const auto session = make<Session>(original->native_rdd_backend(), Borrow<cmd::ViewCommandHost>{}, analyzer, text);
    const auto active = session->activate_query();
    const auto logical = make<cmd::ShowCurrentNamespaceCommand>();
    const auto strategy = make<e::BasicOperators>();

    const auto check_current = [&](const std::string &expected) {
        const auto plan = strategy->apply(logical).at(0);
        check(plan->output() == logical->output(), "SHOW CURRENT NAMESPACE preserves declared output");
        const auto result = plan->execute_collect();
        check(result->row_count() == 1 && result->types().size() == 2 && plan->execute_collect() == result,
            "SHOW CURRENT NAMESPACE returns one completed two-column row");
        auto cursor = result->to_iterator();
        const auto batch = cursor->next();
        check(batch->GetValue(0, 0) == d::Value("spark_catalog") && batch->GetValue(1, 0) == d::Value(expected),
            "SHOW CURRENT NAMESPACE returns the catalog and quoted namespace separately");
        cursor->close();
    };
    check_current("");
    manager->set_current_namespace({"has.dot", "a`b", "plain"});
    check_current("`has.dot`.`a``b`.plain");
}
void set_catalog_and_namespace_definition(Borrow<Session> session) {
    using Set = e::datasources::v2::SetCatalogAndNamespaceExec;
    using Namespace = std::vector<std::string>;
    static_assert(std::is_base_of_v<e::datasources::v2::LeafV2CommandExec, Set>);
    auto access = e::CurrentAccess::get();
    auto manager = make<DefinitionCatalogManager>();
    const Namespace parts{"a.b", "MixedCase", "a.b"};
    auto plan = make<Set>(session, manager, std::optional<std::string>{"catalog"}, std::optional<Namespace>{parts});
    check(plan->catalog_manager() == manager && plan->catalog_name() == std::optional<std::string>{"catalog"} &&
        plan->namespace_parts() == std::optional<Namespace>{parts} && plan->children().empty() && plan->output().empty() &&
        plan->expressions().empty() && plan->produced_attributes().empty() && plan->references().empty(),
        "SetCatalogAndNamespace preserves manager, explicit optional parameters and empty command contracts");
    auto absent = make<Set>(session, manager, std::nullopt, std::nullopt);
    auto empty_catalog = make<Set>(session, manager, std::optional<std::string>{""}, std::nullopt);
    auto empty_namespace = make<Set>(session, manager, std::nullopt, std::optional<Namespace>{Namespace{}});
    check(!absent->catalog_name() && !absent->namespace_parts() && empty_catalog->catalog_name() &&
        empty_catalog->catalog_name()->empty() && empty_namespace->namespace_parts() && empty_namespace->namespace_parts()->empty() &&
        !empty_catalog->fast_equals(*absent) && !empty_namespace->fast_equals(*absent),
        "SetCatalogAndNamespace distinguishes None, Some(empty string) and Some(empty namespace)");
    check(absent->json_fields() != empty_catalog->json_fields() && absent->json_fields() != empty_namespace->json_fields(),
        "SetCatalogAndNamespace native diagnostics retain absent versus empty option values without reading manager state");
    auto copied = access.cast<const Set>(plan->clone());
    auto copied_empty = access.cast<const Set>(empty_namespace->clone());
    check(copied && copied->fast_equals(*plan) && copied->hash_code() == plan->hash_code() && copied->catalog_manager() == manager &&
        copied->namespace_parts() == plan->namespace_parts() && copied->catalog_name() == plan->catalog_name() && copied->session() == session &&
        copied_empty && copied_empty->namespace_parts() && copied_empty->namespace_parts()->empty(),
        "SetCatalogAndNamespace clone keeps option states, source fields and inherited Session");
    auto same = make<Set>(session, manager, plan->catalog_name(), plan->namespace_parts());
    auto other_manager = make<DefinitionCatalogManager>();
    auto other_identity = make<Set>(session, other_manager, plan->catalog_name(), plan->namespace_parts());
    auto other_name = make<Set>(session, manager, std::optional<std::string>{"Catalog"}, plan->namespace_parts());
    auto other_parts = make<Set>(session, manager, plan->catalog_name(), std::optional<Namespace>{Namespace{"a", "b", "MixedCase", "a.b"}});
    check(same->fast_equals(*plan) && same->hash_code() == plan->hash_code() &&
        !other_identity->fast_equals(*plan) && !other_name->fast_equals(*plan) && !other_parts->fast_equals(*plan),
        "SetCatalogAndNamespace equality includes manager identity and exact catalog/namespace option values");
    int expression_visits = 0;
    auto mapped = plan->map_expressions([&](const c::Expression::Ptr &expression) { ++expression_visits; return expression; });
    check(expression_visits == 0 && mapped->fast_equals(*plan), "SetCatalogAndNamespace option strings are not expressions");
    check(manager->calls == 0 && other_manager->calls == 0, "definition does not access the catalog manager");
    const auto result = plan->execute_collect();
    check(result->row_count() == 0 && plan->execute_collect() == result &&
        manager->mutations == std::vector<std::string>{"catalog", "namespace"},
        "command changes catalog before namespace and caches completion");
    check(absent->execute_collect()->row_count() == 0 && manager->calls == 2,
        "absent options leave the catalog manager untouched");
    (void)empty_catalog->execute_collect();
    (void)empty_namespace->execute_collect();
    check(manager->mutations == std::vector<std::string>{"catalog", "namespace", "catalog", "namespace"},
        "present empty values still reach their corresponding setters");
    const auto failing_manager = make<DefinitionCatalogManager>();
    failing_manager->namespace_argument = {"original"};
    failing_manager->reject_namespace = true;
    const auto retry = make<Set>(session, failing_manager, std::optional<std::string>{"selected"},
        std::optional<Namespace>{parts});
    rejects<c::NoSuchNamespaceException>([&] { retry->execute_collect(); });
    check(failing_manager->catalog_argument == "selected" &&
        failing_manager->namespace_argument == Namespace{"original"} &&
        failing_manager->mutations == std::vector<std::string>{"catalog"},
        "namespace failure retains prior namespace without rolling back the earlier catalog setter");
    failing_manager->reject_namespace = false;
    const auto recovered = retry->execute_collect();
    check(recovered->row_count() == 0 && retry->execute_collect() == recovered &&
        failing_manager->namespace_argument == parts &&
        failing_manager->mutations == std::vector<std::string>{"catalog", "catalog", "namespace"},
        "failed command remains uncached and retries setters in source order before caching success");
    rejects<std::invalid_argument>([&] { make<Set>(session, Borrow<c::CatalogManager>{}, std::nullopt, std::nullopt); });
}
class DefinitionIndexTable final : public c::Table, public c::index::SupportsIndex {
    using GCArgs = std::tuple<std::string>;
    friend struct c::NodeFactory<DefinitionIndexTable>;
    static GCArgs prepare(e::PlanningOwnerAccess &, std::string name) { return {std::move(name)}; }
public:
    DefinitionIndexTable(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : Table(access), fields_(std::move(args)) {}
    std::string name() const override { ++calls; return fields_.get<0>(); }
    c::PlanSchema schema() const override {
        ++calls;
        return with_key ? c::PlanSchema{{{"key", d::LogicalType::INTEGER, true, {}, {}}}} : c::PlanSchema{};
    }
    std::set<c::TableCapability> capabilities() const override { ++calls; return {}; }
    void create_index(const std::string &, const Columns &, const ColumnsProperties &, const Properties &) const override { ++calls; }
    void drop_index(const std::string &) const override { ++calls; }
    bool index_exists(const std::string &) const override { ++calls; return false; }
    Indexes list_indexes() const override { ++calls; return {}; }
    void Trace(cppgc::Visitor *visitor) const override { Table::Trace(visitor); SupportsIndex::Trace(visitor); fields_.Trace(visitor); }
    mutable int calls = 0;
    mutable bool with_key = false;
private:
    c::PlanningFields<std::string> fields_;
};
void drop_index_definition(Borrow<Session> session) {
    using Drop = e::datasources::v2::DropIndexExec;
    using IndexSupport = c::index::SupportsIndex;
    static_assert(std::is_base_of_v<e::datasources::v2::LeafV2CommandExec, Drop>);
    static_assert(std::is_abstract_v<IndexSupport> && !std::is_base_of_v<e::SparkPlan, IndexSupport>);
    check(std::string(IndexSupport::PROP_TYPE) == "type", "SupportsIndex retains its source reserved type property");
    auto access = e::CurrentAccess::get();
    auto table = make<DefinitionIndexTable>("table");
    auto capability = access.cast<const IndexSupport>(table);
    auto plan = make<Drop>(session, capability, "MixedCaseIndex", false);
    check(access.same_identity(plan->table(), table) && plan->index_name() == "MixedCaseIndex" && !plan->ignore_if_not_exists() &&
        plan->children().empty() && plan->output().empty() && plan->expressions().empty() &&
        plan->produced_attributes().empty() && plan->references().empty(),
        "DropIndex preserves index-capable table, exact name, flag and empty command contracts");
    auto copied = access.cast<const Drop>(plan->clone());
    check(copied && copied->fast_equals(*plan) && copied->hash_code() == plan->hash_code() &&
        access.same_identity(copied->table(), table) && copied->index_name() == plan->index_name() &&
        copied->ignore_if_not_exists() == plan->ignore_if_not_exists() && copied->session() == session,
        "DropIndex clone preserves all source parameters, capability identity and inherited Session");
    auto same = make<Drop>(session, capability, "MixedCaseIndex", false);
    auto other_table = make<DefinitionIndexTable>("table");
    auto other_identity = make<Drop>(session, access.cast<const IndexSupport>(other_table), plan->index_name(), false);
    auto other_name = make<Drop>(session, capability, "mixedcaseindex", false);
    auto ignored = make<Drop>(session, capability, plan->index_name(), true);
    auto empty_name = make<Drop>(session, capability, "", true);
    check(same->fast_equals(*plan) && same->hash_code() == plan->hash_code() &&
        !other_identity->fast_equals(*plan) && !other_name->fast_equals(*plan) && !ignored->fast_equals(*plan) &&
        ignored->ignore_if_not_exists() && empty_name->index_name().empty(),
        "DropIndex equality includes table identity, case-sensitive name and ignore flag without adding parser constraints");
    int expression_visits = 0;
    auto mapped = plan->map_expressions([&](const c::Expression::Ptr &expression) { ++expression_visits; return expression; });
    check(expression_visits == 0 && mapped->fast_equals(*plan), "DropIndex has no expression fields");
    for (auto candidate : {plan, ignored, empty_name}) {
        bool unsupported = false;
        try { candidate->execute_collect(); }
        catch (const std::logic_error &error) {
            unsupported = std::string(error.what()).find("DropIndexExec execution is not implemented") != std::string::npos;
        }
        check(unsupported, "DropIndex mock rejects independently of the ignore flag and does not pretend to remove an index");
    }
    check(table->calls == 0 && other_table->calls == 0, "DropIndex definition operations and mock never call index providers");
    rejects<std::invalid_argument>([&] { make<Drop>(session, Borrow<IndexSupport>{}, "index", false); });
    // Source FieldReference is a case class. A Map keyed by equivalent field
    // references must not become an address-keyed map in the connector API.
    auto field = make<c::connector::FieldReference>(std::vector<std::string>{"nested", "column"});
    auto equivalent = make<c::connector::FieldReference>(std::vector<std::string>{"nested", "column"});
    auto other_field = make<c::connector::FieldReference>(std::vector<std::string>{"nested.column"});
    IndexSupport::ColumnsProperties column_props;
    column_props.emplace(access.cast<const c::connector::NamedReference>(field), IndexSupport::Properties{{"encoding", "value"}});
    auto found = column_props.find(access.cast<const c::connector::NamedReference>(equivalent));
    check(found != column_props.end() && found->second.at("encoding") == "value" &&
        column_props.find(access.cast<const c::connector::NamedReference>(other_field)) == column_props.end(),
        "SupportsIndex column-property map respects NamedReference value equality and segment boundaries");
}
void create_index_definition(Borrow<Session> session) {
    using Create = e::datasources::v2::CreateIndexExec;
    using Props = Create::Properties;
    using Columns = Create::Columns;
    static_assert(std::is_base_of_v<e::datasources::v2::LeafV2CommandExec, Create>);
    auto access = e::CurrentAccess::get();
    auto table = make<DefinitionIndexTable>("table");
    auto capability = access.cast<const c::index::SupportsIndex>(table);
    auto first = make<c::connector::FieldReference>(std::vector<std::string>{"nested", "first"});
    auto second = make<c::connector::FieldReference>(std::vector<std::string>{"second"});
    const Props original{{"type", "property_type"}, {"Key", ""}, {"key", "value"}};
    Columns input{{first, Props{{"encoding", "first"}}}, {second, Props{}}, {first, Props{{"encoding", "last"}}}};
    Props properties = original;
    auto plan = make<Create>(session, capability, "MixedIndex", "BTREE", false, input, properties);
    input[0].second["encoding"] = "external mutation";
    properties["type"] = "external mutation";
    const auto columns = plan->columns();
    check(access.same_identity(plan->table(), table) && plan->index_name() == "MixedIndex" && plan->index_type() == "BTREE" &&
        !plan->ignore_if_exists() && plan->properties() == original && columns.size() == 3 &&
        columns[0].first == first && columns[1].first == second && columns[2].first == first &&
        columns[0].second.at("encoding") == "first" && columns[1].second.empty() && columns[2].second.at("encoding") == "last" &&
        plan->children().empty() && plan->output().empty() && plan->expressions().empty() &&
        plan->produced_attributes().empty() && plan->references().empty(),
        "CreateIndex preserves six raw fields, case-sensitive properties and ordered duplicate columns without runtime conversions");
    auto copied = access.cast<const Create>(plan->clone());
    check(copied && copied->fast_equals(*plan) && copied->hash_code() == plan->hash_code() && copied->session() == session &&
        access.same_identity(copied->table(), table) && copied->columns()[0].first == first && copied->columns()[2].first == first &&
        copied->properties().at("type") == "property_type", "CreateIndex clone preserves raw maps, duplicate slots and managed identities");
    auto same_first = make<c::connector::FieldReference>(std::vector<std::string>{"nested", "first"});
    auto same_second = make<c::connector::FieldReference>(std::vector<std::string>{"second"});
    Columns equivalent{{same_first, Props{{"encoding", "first"}}}, {same_second, Props{}}, {same_first, Props{{"encoding", "last"}}}};
    Props reordered; reordered.emplace("key", "value"); reordered.emplace("type", "property_type"); reordered.emplace("Key", "");
    auto same = make<Create>(session, capability, "MixedIndex", "BTREE", false, equivalent, reordered);
    check(same->fast_equals(*plan) && same->hash_code() == plan->hash_code(),
        "CreateIndex compares NamedReference values and map entries independently of object or insertion history");
    auto other_table = make<DefinitionIndexTable>("table");
    auto other_identity = make<Create>(session, access.cast<const c::index::SupportsIndex>(other_table), "MixedIndex", "BTREE", false, columns, original);
    auto other_name = make<Create>(session, capability, "mixedindex", "BTREE", false, columns, original);
    auto other_type = make<Create>(session, capability, "MixedIndex", "", false, columns, original);
    auto ignored = make<Create>(session, capability, "MixedIndex", "BTREE", true, columns, original);
    Columns reordered_columns{columns[1], columns[0], columns[2]};
    auto other_order = make<Create>(session, capability, "MixedIndex", "BTREE", false, reordered_columns, original);
    Columns changed_column = columns; changed_column[2].second["encoding"] = "different";
    auto other_column_properties = make<Create>(session, capability, "MixedIndex", "BTREE", false, changed_column, original);
    auto other_properties = make<Create>(session, capability, "MixedIndex", "BTREE", false, columns, Props{{"type", "different"}});
    check(!other_identity->fast_equals(*plan) && !other_name->fast_equals(*plan) && !other_type->fast_equals(*plan) &&
        !ignored->fast_equals(*plan) && !other_order->fast_equals(*plan) && !other_column_properties->fast_equals(*plan) &&
        !other_properties->fast_equals(*plan), "CreateIndex structural equality includes all six fields and each ordered column-property pair");
    auto empty = make<Create>(session, capability, "", "", true, Columns{}, Props{});
    check(empty->index_name().empty() && empty->index_type().empty() && empty->columns().empty() && empty->properties().empty(),
        "CreateIndex does not introduce parser constraints or infer properties at construction");
    int expression_visits = 0;
    auto mapped = plan->map_expressions([&](const c::Expression::Ptr &expression) { ++expression_visits; return expression; });
    check(expression_visits == 0 && mapped->fast_equals(*plan), "CreateIndex connector NamedReferences are not Catalyst expression fields");
    for (auto candidate : {plan, other_type, ignored, empty}) {
        bool unsupported = false;
        try { candidate->execute_collect(); }
        catch (const std::logic_error &error) {
            unsupported = std::string(error.what()).find("CreateIndexExec execution is not implemented") != std::string::npos;
        }
        check(unsupported, "CreateIndex mock never builds an index or treats ignored/empty input as success");
    }
    check(table->calls == 0 && other_table->calls == 0 && plan->properties() == original,
        "CreateIndex definition and mock neither call providers nor overwrite the original type property");
    rejects<std::invalid_argument>([&] { make<Create>(session, Borrow<c::index::SupportsIndex>{}, "name", "", false, Columns{}, Props{}); });
    rejects<std::invalid_argument>([&] { make<Create>(session, capability, "name", "", false,
        Columns{{Borrow<c::connector::NamedReference>{}, Props{}}}, Props{}); });
}
class DefinitionDeletableTable final : public c::Table, public c::SupportsDeleteV2 {
    using GCArgs = std::tuple<std::string>;
    friend struct c::NodeFactory<DefinitionDeletableTable>;
    static GCArgs prepare(e::PlanningOwnerAccess &, std::string name) { return {std::move(name)}; }
public:
    DefinitionDeletableTable(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : Table(access), fields_(std::move(args)) {}
    std::string name() const override { ++metadata_reads; return fields_.get<0>(); }
    c::PlanSchema schema() const override { ++metadata_reads; return {}; }
    std::set<c::TableCapability> capabilities() const override { ++metadata_reads; return {}; }
    bool can_delete_where(const Predicates &) const override { ++can_delete_calls; return true; }
    void delete_where(const Predicates &predicates) const override {
        ++delete_calls;
        if (fail_delete) throw std::runtime_error("fixture delete failure");
        last_predicate_count = predicates.size();
    }
    mutable bool fail_delete = false;
    mutable size_t last_predicate_count = 0;
    void Trace(cppgc::Visitor *visitor) const override { Table::Trace(visitor); SupportsDeleteV2::Trace(visitor); fields_.Trace(visitor); }
    mutable int metadata_reads = 0, can_delete_calls = 0, delete_calls = 0;
private:
    c::PlanningFields<std::string> fields_;
};
void delete_from_table_definition(Borrow<Session> session) {
    using Delete = e::datasources::v2::DeleteFromTableExec;
    using Array = c::connector::filter::PredicateArray;
    static_assert(std::is_base_of_v<e::datasources::v2::LeafV2CommandExec, Delete>);
    static_assert(!std::is_base_of_v<e::SparkPlan, Array>);
    auto access = e::CurrentAccess::get();
    auto first = make<c::connector::filter::AlwaysTrue>();
    auto second = make<c::connector::filter::AlwaysFalse>();
    auto slots = make<Array>(int32_t{3});
    check(slots->length() == 3 && !slots->apply(0) && !slots->apply(2), "PredicateArray length allocation supplies fixed null-initialized slots");
    slots->update(0, first); slots->update(1, second); slots->update(2, first);
    auto shallow = slots->clone();
    check(!access.same_identity(slots, shallow) && shallow->length() == 3 && shallow->apply(0) == first &&
        shallow->apply(1) == second && shallow->apply(2) == first, "PredicateArray clone creates a new array with shallow-copied predicate references");
    auto nullable = make<Array>(Array::Values{first, c::connector::filter::Predicate::Ptr{}});
    check(nullable->length() == 2 && nullable->apply(0) == first && !nullable->apply(1) && !nullable->clone()->apply(1),
        "PredicateArray value construction and clone preserve null references");
    rejects<std::length_error>([&] { make<Array>(int32_t{-1}); });
    rejects<std::out_of_range>([&] { slots->apply(-1); });
    rejects<std::out_of_range>([&] { slots->apply(3); });
    rejects<std::out_of_range>([&] { slots->update(3, first); });
    auto table = make<DefinitionDeletableTable>("table");
    auto capability = access.cast<const c::SupportsDeleteV2>(table);
    auto capture = make<DefinitionTableCatalog>("callback_capture");
    auto callback = make<DefinitionUnitFunction>(capture);
    auto plan = make<Delete>(session, capability, slots, callback);
    check(access.same_identity(plan->table(), table) && plan->condition() == slots && plan->refresh_cache() == callback &&
        plan->children().empty() && plan->output().empty() && plan->expressions().empty() &&
        plan->produced_attributes().empty() && plan->references().empty(), "DeleteFromTable preserves all three source reference fields and empty command contracts");
    auto copied = access.cast<const Delete>(plan->clone());
    auto same = make<Delete>(session, capability, slots, callback);
    auto other_array = make<Delete>(session, capability, shallow, callback);
    const size_t original_hash = plan->hash_code();
    check(copied && copied->fast_equals(*plan) && copied->hash_code() == original_hash && copied->condition() == slots &&
        copied->refresh_cache() == callback && copied->session() == session && same->fast_equals(*plan) &&
        same->hash_code() == original_hash && !other_array->fast_equals(*plan),
        "DeleteFromTable PP clone shares source array identity; equal-content independent arrays remain distinct");
    slots->update(1, first);
    check(copied->condition()->apply(1) == first && shallow->apply(1) == second && copied->fast_equals(*plan) &&
        same->fast_equals(*plan) && plan->hash_code() == original_hash && same->hash_code() == original_hash,
        "Predicate slot mutation is visible to sharing plans without changing their identity-based structural keys");
    slots->update(2, c::connector::filter::Predicate::Ptr{});
    check(!copied->condition()->apply(2) && shallow->apply(2) == first, "Array updates preserve nulls and do not mutate an independent shallow clone");
    auto other_table = make<DefinitionDeletableTable>("table");
    auto other_identity = make<Delete>(session, access.cast<const c::SupportsDeleteV2>(other_table), slots, callback);
    auto another_function = make<DefinitionUnitFunction>(capture);
    auto other_callback = make<Delete>(session, capability, slots, another_function);
    check(!other_identity->fast_equals(*plan) && !other_callback->fast_equals(*plan), "DeleteFromTable equality also distinguishes table and refresh callback identities");
    auto empty_array = make<Array>(int32_t{0});
    auto empty = make<Delete>(session, capability, empty_array, callback);
    int expression_visits = 0;
    auto mapped = plan->map_expressions([&](const c::Expression::Ptr &expression) { ++expression_visits; return expression; });
    check(expression_visits == 0 && mapped->fast_equals(*plan), "DeleteFromTable connector predicates are not Catalyst expression arguments");
    rejects<std::invalid_argument>([&] { (void)plan->execute_collect(); });
    check(table->delete_calls == 0 && callback->calls == 0, "null predicate rejects before deletion");
    slots->update(2, second);
    table->fail_delete = true;
    rejects<std::runtime_error>([&] { (void)plan->execute_collect(); });
    check(table->delete_calls == 1 && callback->calls == 0, "provider failure does not refresh the cache");
    table->fail_delete = false;
    const auto result = plan->execute_collect();
    check(result->row_count() == 0 && plan->execute_collect() == result &&
        table->delete_calls == 2 && table->last_predicate_count == 3 && callback->calls == 1,
        "successful deletion retains predicate occurrences and refreshes once");
    check(empty->execute_collect()->row_count() == 0 && table->delete_calls == 3 &&
        table->last_predicate_count == 0 && callback->calls == 2 && table->can_delete_calls == 0,
        "empty predicate list is delegated without repeating planner capability checks");
    const auto failing_callback = make<DefinitionUnitFunction>(capture);
    failing_callback->reject_apply = true;
    const auto retry = make<Delete>(session, capability, empty_array, failing_callback);
    rejects<std::domain_error>([&] { retry->execute_collect(); });
    check(table->delete_calls == 4 && failing_callback->calls == 1,
        "delete callback failure propagates after provider side effect without caching success");
    failing_callback->reject_apply = false;
    const auto recovered = retry->execute_collect();
    check(recovered->row_count() == 0 && retry->execute_collect() == recovered &&
        table->delete_calls == 5 && failing_callback->calls == 2,
        "retry repeats uncached delete and refresh, then reuses only the successful result");
    rejects<std::invalid_argument>([&] { make<Delete>(session, Borrow<c::SupportsDeleteV2>{}, slots, callback); });
    rejects<std::invalid_argument>([&] { make<Delete>(session, capability, Array::Ptr{}, callback); });
    rejects<std::invalid_argument>([&] { make<Delete>(session, capability, slots, e::UnitFunction0::Ptr{}); });
}
class DefinitionStorageLevelFunction final : public e::datasources::v2::StorageLevelFunction0 {
    using GCArgs = std::tuple<cppgc::Member<const DefinitionTableCatalog>>;
    friend struct c::NodeFactory<DefinitionStorageLevelFunction>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Borrow<DefinitionTableCatalog> captured) { return {access.member(captured)}; }
public:
    DefinitionStorageLevelFunction(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : StorageLevelFunction0(access), fields_(std::move(args)) {}
    Result apply() const override { ++calls; if (reject_apply) throw std::domain_error("fixture storage-level failure"); return return_level ? Result(lemo::storage::StorageLevel::none()) : std::nullopt; }
    mutable bool reject_apply = false;
    void Trace(cppgc::Visitor *visitor) const override { StorageLevelFunction0::Trace(visitor); fields_.Trace(visitor); }
    mutable int calls = 0;
    mutable bool return_level = false;
private:
    c::PlanningFields<cppgc::Member<const DefinitionTableCatalog>> fields_;
};
class DefinitionCacheTableFunction final : public e::datasources::v2::CacheTableFunction4 {
    using GCArgs = std::tuple<cppgc::Member<const e::QueryExecutionSession>, cppgc::Member<const c::LogicalPlan>>;
    friend struct c::NodeFactory<DefinitionCacheTableFunction>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, e::QueryExecutionSession::Ptr session, c::LogicalPlan::Ptr plan) {
        return {access.member(session), access.member(plan)};
    }
public:
    DefinitionCacheTableFunction(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : CacheTableFunction4(access), fields_(std::move(args)) {}
    void apply(e::QueryExecutionSession::Ptr session, c::LogicalPlan::Ptr plan, std::optional<std::string> name,
            lemo::storage::StorageLevel::Ptr level) const override {
        ++calls;
        const auto relation = e::CurrentAccess::get().cast<const c::DataSourceV2Relation>(plan);
        check(session == captured_session() && relation && relation->identifier() && level,
            "RenameTable recache uses the actual Session and V2 relation");
        if (reject_apply) throw std::domain_error("fixture recache failure");
        registered_name = std::move(name);
        registered_identifier = relation->identifier()->name();
    }
    mutable bool reject_apply = false;
    mutable std::optional<std::string> registered_name;
    mutable std::string registered_identifier;
    e::QueryExecutionSession::Ptr captured_session() const { return e::CurrentAccess::get().local(fields_.get<0>()); }
    c::LogicalPlan::Ptr captured_plan() const { return e::CurrentAccess::get().local(fields_.get<1>()); }
    void Trace(cppgc::Visitor *visitor) const override { CacheTableFunction4::Trace(visitor); fields_.Trace(visitor); }
    mutable int calls = 0;
private:
    c::PlanningFields<cppgc::Member<const e::QueryExecutionSession>, cppgc::Member<const c::LogicalPlan>> fields_;
};
void rename_table_definition(Borrow<Session> session) {
    using Rename = e::datasources::v2::RenameTableExec;
    using Invalidate = e::datasources::v2::StorageLevelFunction0;
    using Cache = e::datasources::v2::CacheTableFunction4;
    static_assert(std::is_base_of_v<e::datasources::v2::LeafV2CommandExec, Rename>);
    static_assert(std::is_same_v<Invalidate::Result, std::optional<lemo::storage::StorageLevel::Ptr>>);
    static_assert(std::is_same_v<decltype(std::declval<const Cache &>().apply(std::declval<e::QueryExecutionSession::Ptr>(),
        std::declval<c::LogicalPlan::Ptr>(), std::declval<std::optional<std::string>>(), std::declval<lemo::storage::StorageLevel::Ptr>())), void>);
    static_assert(!std::is_base_of_v<e::SparkPlan, Invalidate> && !std::is_base_of_v<e::SparkPlan, Cache>);
    auto access = e::CurrentAccess::get();
    auto catalog = make<DefinitionTableCatalog>("catalog");
    auto capability = access.cast<const c::TableCatalog>(catalog);
    auto logical = make<c::LocalRelation>(c::LogicalPlan::Attributes{});
    auto invalidate = make<DefinitionStorageLevelFunction>(catalog);
    auto cache = make<DefinitionCacheTableFunction>(session, logical);
    auto old_ident = c::Identifier::of({"a.b", "MixedCase"}, "old_table");
    auto new_ident = c::Identifier::of({}, "new_table");
    auto plan = make<Rename>(session, capability, old_ident, new_ident, invalidate, cache);
    check(access.same_identity(plan->catalog(), catalog) && plan->old_ident()->equals(*old_ident) && plan->new_ident()->equals(*new_ident) &&
        plan->new_ident()->name_space().empty() && plan->invalidate_cache() == invalidate && plan->cache_table() == cache &&
        cache->captured_session() == session && cache->captured_plan() == logical && invalidate->to_string() == "<function0>" &&
        cache->to_string() == "<function4>" && plan->children().empty() && plan->output().empty() && plan->expressions().empty() &&
        plan->produced_attributes().empty() && plan->references().empty(), "RenameTable keeps five raw fields and both callback signatures without early qualification");
    auto copied = access.cast<const Rename>(plan->clone());
    check(copied && copied->fast_equals(*plan) && copied->hash_code() == plan->hash_code() && copied->session() == session &&
        copied->old_ident()->equals(*old_ident) && copied->new_ident()->name_space().empty() && copied->invalidate_cache() == invalidate &&
        copied->cache_table() == cache, "RenameTable clone preserves both callbacks and original unqualified destination metadata");
    auto same = make<Rename>(session, capability, c::Identifier::of({"a.b", "MixedCase"}, "old_table"), c::Identifier::of({}, "new_table"), invalidate, cache);
    auto other_catalog = make<DefinitionTableCatalog>("catalog");
    auto other_identity = make<Rename>(session, access.cast<const c::TableCatalog>(other_catalog), old_ident, new_ident, invalidate, cache);
    auto other_old = make<Rename>(session, capability, c::Identifier::of({"a", "b", "MixedCase"}, "old_table"), new_ident, invalidate, cache);
    auto qualified_new = make<Rename>(session, capability, old_ident, c::Identifier::of({"a.b", "MixedCase"}, "new_table"), invalidate, cache);
    auto other_invalidate = make<DefinitionStorageLevelFunction>(catalog);
    auto other_cache = make<DefinitionCacheTableFunction>(session, logical);
    auto different_invalidate = make<Rename>(session, capability, old_ident, new_ident, other_invalidate, cache);
    auto different_cache = make<Rename>(session, capability, old_ident, new_ident, invalidate, other_cache);
    check(same->fast_equals(*plan) && same->hash_code() == plan->hash_code() && !other_identity->fast_equals(*plan) &&
        !other_old->fast_equals(*plan) && !qualified_new->fast_equals(*plan) && !different_invalidate->fast_equals(*plan) &&
        !different_cache->fast_equals(*plan), "RenameTable compares catalog/callback identities and both identifier values independently");
    const size_t hash = plan->hash_code();
    invalidate->return_level = true;
    check(plan->hash_code() == hash && same->fast_equals(*plan) && same->hash_code() == hash && invalidate->calls == 0,
        "RenameTable never evaluates the optional StorageLevel callback to decide its structural identity");
    int expression_visits = 0;
    auto mapped = plan->map_expressions([&](const c::Expression::Ptr &expression) { ++expression_visits; return expression; });
    check(expression_visits == 0 && mapped->fast_equals(*plan), "RenameTable captured callback plans do not become PP expression fields or children");
    check(catalog->calls == 0 && other_catalog->calls == 0 && invalidate->calls == 0 && cache->calls == 0,
        "definition does not call either provider");
    catalog->load_named_table = true;
    const auto completed = plan->execute_collect();
    check(completed->row_count() == 0 && plan->execute_collect() == completed &&
        catalog->renamed_namespace == old_ident->name_space() && catalog->renamed_name == "new_table" &&
        catalog->load_calls == 1 && invalidate->calls == 1 && cache->calls == 1 &&
        cache->registered_name == "`a.b`.`MixedCase`.`new_table`" && cache->registered_identifier == "new_table",
        "unqualified rename stays in the source namespace and recaches once");
    auto target = c::Identifier::of({"target"}, "renamed");
    auto no_cache = make<Rename>(session, capability, old_ident, target, other_invalidate, other_cache);
    check(no_cache->execute_collect()->row_count() == 0 && catalog->renamed_namespace == target->name_space() &&
        catalog->renamed_name == target->name() && catalog->load_calls == 1 && other_cache->calls == 0,
        "qualified rename without a previous cache does not reload or register a table");
    const auto failing_catalog = make<DefinitionTableCatalog>("failure");
    const auto failing_invalidate = make<DefinitionStorageLevelFunction>(failing_catalog);
    const auto unused_cache = make<DefinitionCacheTableFunction>(session, logical);
    const auto retry = make<Rename>(session, access.cast<const c::TableCatalog>(failing_catalog),
        old_ident, new_ident, failing_invalidate, unused_cache);
    failing_invalidate->reject_apply = true;
    rejects<std::domain_error>([&] { retry->execute_collect(); });
    check(failing_catalog->calls == 0 && unused_cache->calls == 0,
        "cache invalidation callback failure precedes every catalog operation");
    failing_invalidate->reject_apply = false;
    failing_catalog->reject_invalidate = true;
    rejects<std::domain_error>([&] { retry->execute_collect(); });
    check(failing_catalog->renamed_name.empty() && unused_cache->calls == 0,
        "catalog invalidation failure prevents rename and recache");
    failing_catalog->reject_invalidate = false;
    const auto recovered = retry->execute_collect();
    check(recovered->row_count() == 0 && retry->execute_collect() == recovered &&
        failing_catalog->renamed_name == new_ident->name() && failing_invalidate->calls == 3 && unused_cache->calls == 0,
        "uncached rename failures retry in order; no prior cache means no recache after success");
    const auto recache_catalog = make<DefinitionTableCatalog>("recache");
    recache_catalog->load_named_table = true;
    const auto recache_invalidate = make<DefinitionStorageLevelFunction>(recache_catalog);
    recache_invalidate->return_level = true;
    const auto recache = make<DefinitionCacheTableFunction>(session, logical);
    recache->reject_apply = true;
    const auto recache_retry = make<Rename>(session, access.cast<const c::TableCatalog>(recache_catalog),
        old_ident, new_ident, recache_invalidate, recache);
    rejects<std::domain_error>([&] { recache_retry->execute_collect(); });
    check(recache_catalog->renamed_name == new_ident->name() && recache_catalog->load_calls == 1 &&
        recache->calls == 1 && !recache->registered_name,
        "recache failure occurs after rename and reload; it does not imply rollback or successful cache registration");
    recache->reject_apply = false;
    const auto recached = recache_retry->execute_collect();
    check(recached->row_count() == 0 && recache_retry->execute_collect() == recached &&
        recache_catalog->load_calls == 2 && recache_invalidate->calls == 2 && recache->calls == 2 &&
        recache->registered_identifier == new_ident->name(),
        "failed recache remains uncached and repeats the command chain before caching successful completion");
    rejects<std::invalid_argument>([&] { make<Rename>(session, Borrow<c::TableCatalog>{}, old_ident, new_ident, invalidate, cache); });
    rejects<std::invalid_argument>([&] { make<Rename>(session, capability, std::shared_ptr<const c::Identifier>{}, new_ident, invalidate, cache); });
    rejects<std::invalid_argument>([&] { make<Rename>(session, capability, old_ident, std::shared_ptr<const c::Identifier>{}, invalidate, cache); });
    rejects<std::invalid_argument>([&] { make<Rename>(session, capability, old_ident, new_ident, Invalidate::Ptr{}, cache); });
    rejects<std::invalid_argument>([&] { make<Rename>(session, capability, old_ident, new_ident, invalidate, Cache::Ptr{}); });
}
class DefinitionColumnPosition final : public c::TableChange::ColumnPosition {
    struct GCArgs {};
    friend struct c::NodeFactory<DefinitionColumnPosition>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    DefinitionColumnPosition(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : ColumnPosition(access) {}
    // No source-required instance methods, including toString.
};
void alter_table_definition(Borrow<Session> session) {
    using Alter = e::datasources::v2::AlterTableExec;
    using Change = c::TableChange;
    using Names = Change::StringArray;
    static_assert(std::is_base_of_v<e::datasources::v2::LeafV2CommandExec, Alter>);
    static_assert(std::is_base_of_v<Change::ColumnChange, Change::AddColumn>);
    static_assert(std::is_base_of_v<Change, Change::ClusterBy>);
    static_assert(!std::is_base_of_v<e::SparkPlan, Change>);
    auto access = e::CurrentAccess::get();
    auto names = make<Names>(Names::Values{std::string("outer"), std::string("MixedCase")});
    auto names_copy = names->clone();
    static_assert(!std::is_abstract_v<DefinitionColumnPosition>);
    auto custom_position = make<DefinitionColumnPosition>();
    auto another_position = make<DefinitionColumnPosition>();
    check(custom_position->equals(*custom_position) && !custom_position->equals(*another_position) &&
        custom_position->to_string() == "<ColumnPosition>", "custom ColumnPosition inherits source Object methods without mandatory overrides");
    auto first = Change::ColumnPosition::first(access);
    auto after = Change::ColumnPosition::after(access, "sibling");
    check(first == Change::ColumnPosition::first(access) && first->to_string() == "FIRST" &&
        after->to_string() == "AFTER sibling" && after->equals(*Change::ColumnPosition::after(access, "sibling")) &&
        !after->equals(*first), "source position singleton and After value equality");
    auto add = access.cast<const Change::AddColumn>(Change::add_column(access, names, c::AnnotatedType(duckdb::LogicalType::INTEGER)));
    auto required = access.cast<const Change::AddColumn>(Change::add_column(access, names, c::AnnotatedType(duckdb::LogicalType::INTEGER), false));
    auto commented = access.cast<const Change::AddColumn>(Change::add_column(access, names, c::AnnotatedType(duckdb::LogicalType::INTEGER), false, std::string("")));
    check(add->is_nullable() && !add->comment() && !add->position() && !add->default_value() &&
        !required->is_nullable() && !required->comment() && commented->comment() == std::optional<std::string>(""),
        "all abbreviated addColumn factories retain source defaults and absent versus empty comments");
    auto literal = make<c::connector::LiteralValue>(duckdb::Value::INTEGER(42), c::AnnotatedType(duckdb::LogicalType::INTEGER));
    auto defaults = make<c::ColumnDefaultValue>("40 + 2", literal);
    auto same_defaults = make<c::ColumnDefaultValue>("40 + 2", literal);
    auto different_defaults = make<c::ColumnDefaultValue>("42", literal);
    check(defaults->get_sql() == "40 + 2" && defaults->get_value() == literal && defaults->equals(*same_defaults) &&
        defaults->hash_code() == same_defaults->hash_code() && !defaults->equals(*different_defaults),
        "ColumnDefaultValue retains SQL and Literal metadata without parsing or evaluation");
    auto column = c::Column::create(access, "c", c::AnnotatedType(duckdb::LogicalType::INTEGER), true,
        std::nullopt, defaults, std::nullopt);
    check(column->default_value() == defaults && !column->generation_expression(), "Column keeps the managed default descriptor in its own slot");
    auto complete = Change::add_column(access, names, c::AnnotatedType(duckdb::LogicalType::INTEGER), true, std::nullopt, first, defaults);
    auto complete_same = Change::add_column(access, names_copy, c::AnnotatedType(duckdb::LogicalType::INTEGER), true, std::nullopt, first, same_defaults);
    auto complete_different = Change::add_column(access, names, c::AnnotatedType(duckdb::LogicalType::INTEGER), true, std::nullopt, first, different_defaults);
    check(complete->equals(*complete_same) && complete->hash_code() == complete_same->hash_code() &&
        !complete->equals(*complete_different) && complete->hash_code() == complete_different->hash_code(),
        "source AddColumn compares its default but deliberately excludes it from hashCode");
    auto set = Change::set_property(access, "p", "v");
    auto remove = Change::remove_property(access, "p");
    check(set->equals(*Change::set_property(access, "p", "v")) && set->hash_code() == Change::set_property(access, "p", "v")->hash_code() &&
        !set->equals(*Change::set_property(access, "p", "other")) && !set->equals(*remove) && remove->equals(*Change::remove_property(access, "p")),
        "property changes compare concrete classes and values rather than object identity");
    auto rename = Change::rename_column(access, names, "new");
    auto type = Change::update_column_type(access, names, c::AnnotatedType(duckdb::LogicalType::BIGINT));
    auto nullable = Change::update_column_nullability(access, names, false);
    auto comment = Change::update_column_comment(access, names, "comment");
    auto position = Change::update_column_position(access, names, after);
    auto drop_default = Change::update_column_default_value(access, names, "");
    check(rename->equals(*Change::rename_column(access, names_copy, "new")) &&
        type->equals(*Change::update_column_type(access, names_copy, c::AnnotatedType(duckdb::LogicalType::BIGINT))) &&
        nullable->equals(*Change::update_column_nullability(access, names_copy, false)) &&
        comment->equals(*Change::update_column_comment(access, names_copy, "comment")) &&
        position->equals(*Change::update_column_position(access, names_copy, Change::ColumnPosition::after(access, "sibling"))) &&
        access.cast<const Change::UpdateColumnDefaultValue>(drop_default)->new_default_value().empty(),
        "column change factories retain value equality and the empty SQL drop-default marker");
    auto boxed = c::TableChangeBoolean::value_of(access, true);
    auto independent_box = make<c::TableChangeBoolean>(true);
    auto drop = Change::delete_column(access, names, boxed);
    auto drop_other_box = Change::delete_column(access, names_copy, independent_box);
    check(boxed == c::TableChangeBoolean::value_of(access, true) && boxed->boolean_value() && independent_box->boolean_value() &&
        drop->equals(*Change::delete_column(access, names_copy, boxed)) && !drop->equals(*drop_other_box) &&
        drop->hash_code() == drop_other_box->hash_code() &&
        Change::delete_column(access, names, {})->equals(*Change::delete_column(access, names_copy, {})),
        "source DeleteColumn compares nullable Boolean references, while hashing field names only");
    auto reference = make<c::connector::FieldReference>(std::vector<std::string>{"outer", "c"});
    auto refs = make<Change::NamedReferenceArray>(Change::NamedReferenceArray::Values{reference, {}});
    auto cluster = Change::cluster_by(access, refs);
    auto cluster_copy = refs->clone();
    check(cluster->equals(*Change::cluster_by(access, cluster_copy)) && cluster_copy->apply(0) == reference && !cluster_copy->apply(1),
        "clustering array shallow clone retains references, null slots and element-value comparison");
    refs->update(0, {});
    check(!cluster->equals(*Change::cluster_by(access, cluster_copy)), "ClusterBy exposes its original mutable array alias");
    names->update(1, std::string("changed"));
    check(add->field_names() == names && !rename->equals(*Change::rename_column(access, names_copy, "new")),
        "field names retain source array aliases; cloned array slots are independent");
    auto empty_slots = make<Names>(int32_t(2));
    check(!empty_slots->apply(0) && !empty_slots->apply(1), "Java String array length constructor keeps null defaults");
    rejects<std::out_of_range>([&] { empty_slots->apply(-1); });
    rejects<std::length_error>([&] { make<Names>(int32_t(-1)); });
    auto catalog = make<DefinitionTableCatalog>("catalog");
    auto capability = access.cast<const c::TableCatalog>(catalog);
    auto ident = c::Identifier::of({"MixedCase"}, "t");
    Alter::Changes batch{set, remove, set, {}, complete};
    auto plan = make<Alter>(session, capability, ident, batch);
    auto copied = access.cast<const Alter>(plan->clone());
    auto same = make<Alter>(session, capability, c::Identifier::of({"MixedCase"}, "t"),
        Alter::Changes{Change::set_property(access, "p", "v"), Change::remove_property(access, "p"), set, {}, complete});
    auto reordered = make<Alter>(session, capability, ident, Alter::Changes{remove, set, set, {}, complete});
    auto other_catalog = make<DefinitionTableCatalog>("catalog");
    auto different_catalog = make<Alter>(session, access.cast<const c::TableCatalog>(other_catalog), ident, batch);
    auto different_ident = make<Alter>(session, capability, c::Identifier::of({}, "t"), batch);
    check(plan->changes() == batch && copied->changes() == batch && copied->session() == session && copied->fast_equals(*plan) &&
        copied->hash_code() == plan->hash_code() && same->fast_equals(*plan) && same->hash_code() == plan->hash_code() &&
        !reordered->fast_equals(*plan) && !different_catalog->fast_equals(*plan) && !different_ident->fast_equals(*plan),
        "AlterTable keeps three source keys: catalog identity, identifier value, ordered changes with duplicates and null slots");
    batch.clear();
    auto empty = make<Alter>(session, capability, ident, Alter::Changes{});
    check(plan->changes().size() == 5 && empty->changes().empty() && empty->children().empty() && empty->output().empty() &&
        empty->expressions().empty() && empty->produced_attributes().empty() && empty->references().empty(), "native Seq container is owned and empty changes remain legal metadata");
    check(catalog->calls == 0 && other_catalog->calls == 0, "definition operations do not call the provider");
    catalog->reject_alter = true;
    bool unsupported = false;
    try { (void)plan->execute_collect(); }
    catch (const c::AnalysisException &error) {
        unsupported = error.condition == "_LEGACY_ERROR_TEMP_2045" &&
            error.parameters.at("message") == "unsupported fixture change";
    }
    check(unsupported && catalog->calls == 1, "unstructured invalid provider changes retain the Spark error condition");
    catalog->reject_alter = false;
    const auto result = plan->execute_collect();
    check(result->row_count() == 0 && plan->execute_collect() == result && catalog->calls == 2 &&
        catalog->last_change_count == 5, "successful ordered change dispatch is cached after the failed attempt");
    check(empty->execute_collect()->row_count() == 0 && catalog->calls == 3 &&
        catalog->last_change_count == 0 && other_catalog->calls == 0,
        "empty change sequence is delegated to the same provider");
    const auto structured_catalog = make<DefinitionTableCatalog>("structured");
    structured_catalog->reject_alter_structured = true;
    const auto structured = make<Alter>(session, access.cast<const c::TableCatalog>(structured_catalog), ident, Alter::Changes{});
    try {
        structured->execute_collect();
        throw std::runtime_error("structured alter error swallowed");
    } catch (const c::AnalysisException &error) {
        check(error.condition == "PERMISSION_DENIED" && error.sql_state == "42501" &&
            error.parameters.at("operation") == "alter", "structured provider failure retains its original diagnostic fields");
    }
    structured_catalog->reject_alter_structured = false;
    const auto recovered = structured->execute_collect();
    check(recovered->row_count() == 0 && structured->execute_collect() == recovered && structured_catalog->calls == 2,
        "structured failure does not cache an empty success and remains retryable");
}
void create_table_definition(Borrow<Session> session) {
    using Create = e::datasources::v2::CreateTableExec;
    using Properties = c::TableSpec::Properties;
    auto access = e::CurrentAccess::get();
    auto catalog = make<DefinitionTableCatalog>("catalog");
    auto capability = access.cast<const c::TableCatalog>(catalog);
    auto identifier = c::Identifier::of({"nested", ""}, "T");
    auto formats = make<c::FormatClasses>("input.Class", "output.Class");
    check(formats->to_string() == "INPUTFORMAT input.Class OUTPUTFORMAT output.Class", "source FormatClasses rendering");
    auto serde = make<c::SerdeInfo>(std::optional<std::string>{}, formats, std::optional<std::string>("serde.Class"),
        Properties{{"dup", "serde"}, {"Path", "serdePath"}});
    check(serde->describe() == "STORED AS INPUTFORMAT input.Class OUTPUTFORMAT output.Class ROW FORMAT SERDE serde.Class",
        "source SerdeInfo format and row-format descriptors");
    check(c::SerdeInfo::empty(access) == c::SerdeInfo::empty(access) && c::SerdeInfo::empty(access)->describe().empty(),
        "source SerdeInfo.empty has one owner-local identity and empty metadata");
    auto delimited = make<c::SerdeInfo>(std::optional<std::string>{}, c::FormatClasses::Ptr{}, std::optional<std::string>{}, Properties{{"field.delim", "|"}});
    check(delimited->describe() == "ROW FORMAT DELIMITED", "serde properties alone select DELIMITED description");
    auto stored_as = make<c::SerdeInfo>(std::optional<std::string>("parquet"));
    check(stored_as->describe() == "STORED AS parquet ", "source stored-as description keeps its trailing space");
    rejects<std::logic_error>([&] { make<c::SerdeInfo>(std::optional<std::string>("parquet"), formats); });
    rejects<std::invalid_argument>([&] { serde->merge(serde); });
    auto merged = serde->merge(delimited);
    check(merged->serde_properties().at("field.delim") == "|" && merged->format_classes() == formats,
        "SerdeInfo.merge preserves compatible metadata and disjoint properties");
    auto serde_equal = make<c::SerdeInfo>(std::optional<std::string>{}, make<c::FormatClasses>("input.Class", "output.Class"),
        std::optional<std::string>("serde.Class"), serde->serde_properties());
    check(serde->equals(*serde_equal) && serde->hash_code() == serde_equal->hash_code(), "SerdeInfo and FormatClasses equality are value-based");
    Properties props{{"dup", "property"}, {"option.dup", "propertyPrefixed"}, {"hive.input-format", "oldInput"},
        {"hive.serde", "oldSerde"}, {"external", "oldExternal"}, {"provider", "oldProvider"},
        {"comment", "oldComment"}, {"collation", "oldCollation"}, {"location", "oldLocation"}, {"owner", "spoofed"}, {"kept", "yes"}};
    Properties options{{"dup", "option"}, {"option.dup", "nestedOption"}, {"provider", "optionProvider"}, {"Path", "optionPath"}};
    auto spec = make<c::TableSpec>(props, std::optional<std::string>("parquet"), options,
        std::optional<std::string>(""), std::optional<std::string>(""), std::optional<std::string>("UTF8_BINARY"), serde, true);
    const auto *base = dynamic_cast<const c::TableSpecBase *>(&*spec);
    check(base && base->properties() == props && base->provider() == spec->provider() && base->serde() == serde && base->external(),
        "TableSpec retains all source TableSpecBase getters and independent options field");
    auto relocated = spec->with_new_location(std::nullopt);
    check(!relocated->location() && !relocated->equals(*spec) && relocated->options() == options && relocated->serde() == serde,
        "withNewLocation changes only location and preserves None versus Some(empty)");
    auto same_spec = make<c::TableSpec>(props, spec->provider(), options, spec->location(), spec->comment(), spec->collation(), serde_equal, true);
    check(same_spec->equals(*spec) && same_spec->hash_code() == spec->hash_code(), "TableSpec recursively compares source value fields");
    auto column = c::Column::create(access, "a", c::AnnotatedType(d::LogicalType::INTEGER), true);
    auto other_column = c::Column::create(access, "b", c::AnnotatedType(d::LogicalType::VARCHAR), false);
    auto columns = make<c::ColumnArray>(c::ColumnArray::Values{column});
    auto reference = make<c::connector::FieldReference>(std::vector<std::string>{"a"});
    auto transform = make<c::connector::ApplyTransform>("identity", c::connector::Expression::Children{reference});
    Create::Partitioning transforms{transform, transform};
    c::CurrentUserContext::Scope alice(std::string("pg_alice"));
    auto plan = make<Create>(session, capability, identifier, columns, transforms, spec, true);
    const auto &properties = plan->table_properties();
    check(properties.at("dup") == "option" && properties.at("option.dup") == "serde" && properties.at("option.option.dup") == "nestedOption" &&
        properties.at("Path") == "optionPath" && properties.at("option.Path") == "serdePath" && properties.at("kept") == "yes" &&
        properties.at("hive.input-format") == "input.Class" && properties.at("hive.output-format") == "output.Class" && properties.at("hive.serde") == "serde.Class" &&
        properties.at("external") == "true" && properties.at("provider") == "parquet" && properties.at("comment").empty() &&
        properties.at("collation") == "UTF8_BINARY" && properties.at("location").empty() && properties.at("owner") == "pg_alice",
        "eager property conversion follows source right-biased order and overrides owner with trusted current user");
    check(plan->catalog() == capability && plan->identifier()->equals(*identifier) && plan->columns() == columns &&
        plan->partitioning() == transforms && plan->table_spec() == spec && plan->ignore_if_exists() && plan->children().empty(),
        "CreateTableExec preserves six source fields with connector transforms and mutable Column array identity");
    check(plan->output().empty() && plan->produced_attributes().empty() && plan->references().empty() && plan->expressions().empty() &&
        plan->metrics().empty() && plan->output_ordering().empty() && plan->required_child_distribution().empty(),
        "CreateTable metadata is opaque to Catalyst expression traversal and keeps empty leaf defaults");
    size_t visits = 0;
    auto unchanged = plan->map_expressions([&](c::Expression::Ptr expression) { ++visits; return expression; });
    check(visits == 0 && unchanged->fast_equals(*plan), "partition descriptors and TableSpec are not Catalyst expressions");
    {
        c::CurrentUserContext::Scope bob(std::string("pg_bob"));
        auto copied = access.cast<const Create>(plan->clone());
        check(copied && copied->columns() == columns && copied->table_properties().at("owner") == "pg_bob" &&
            plan->table_properties().at("owner") == "pg_alice" && copied->fast_equals(*plan) && copied->hash_code() == plan->hash_code(),
            "clone recomputes eager properties while derived owner stays outside source case identity");
        columns->update(0, other_column);
        check(copied->columns()->apply(0) == other_column && plan->columns()->apply(0) == other_column,
            "source Column array remains shallow-shared across clones with mutable slots");
    }
    auto fresh_array = make<Create>(session, capability, identifier, columns->clone(), transforms, spec, true);
    auto toggled = make<Create>(session, capability, identifier, columns, transforms, spec, false);
    auto reordered = make<Create>(session, capability, identifier, columns, Create::Partitioning{transform}, spec, true);
    check(!fresh_array->fast_equals(*plan) && !toggled->fast_equals(*plan) && !reordered->fast_equals(*plan),
        "array identity, source ignore flag and partitioning sequence remain case parameters");
    auto plain = make<c::TableSpec>(Properties{}, std::optional<std::string>{}, Properties{}, std::optional<std::string>{},
        std::optional<std::string>{}, std::optional<std::string>{}, c::SerdeInfo::Ptr{}, false);
    auto some_empty = make<c::TableSpec>(Properties{}, std::optional<std::string>(""), Properties{}, std::optional<std::string>{},
        std::optional<std::string>{}, std::optional<std::string>{}, c::SerdeInfo::empty(access), false);
    check(!plain->equals(*some_empty) && c::CatalogV2Util::convert_table_properties(plain) == Properties{{"owner", "pg_alice"}},
        "None optional fields, empty properties and no serde do not invent metadata");
    auto empty_columns = make<c::ColumnArray>(int32_t(0));
    auto empty = make<Create>(session, capability, c::Identifier::of({}, ""), empty_columns, Create::Partitioning{}, plain, false);
    check(empty->columns()->length() == 0 && empty->partitioning().empty(), "definition does not add a parser/schema nonempty restriction");
    auto serde_spec = make<c::TableSpec>(Properties{}, std::optional<std::string>{}, Properties{}, std::optional<std::string>{},
        std::optional<std::string>{}, std::optional<std::string>{}, stored_as, false);
    check(c::CatalogV2Util::convert_table_properties(serde_spec).at("hive.stored-as") == "parquet", "stored-as metadata conversion remains distinct from format classes");
    {
        c::CurrentUserContext::Scope absent(std::nullopt);
        rejects<std::logic_error>([&] { make<Create>(session, capability, identifier, columns, transforms, plain, false); });
    }
    for (auto candidate : std::vector<e::SparkPlan::Ptr>{plan, empty}) {
        bool unsupported = false;
        try { candidate->execute_collect(); } catch (const std::logic_error &error) {
            unsupported = std::string(error.what()) == "CreateTableExec execution is not implemented (definition-only translation)";
        }
        check(unsupported, "CreateTable mock rejects without catalog existence checks, provider calls or false success");
    }
    check(catalog->calls == 0, "definition construction, property conversion, clone and mock do not call catalog metadata");
}
class DefinitionInvalidateTableCache final : public e::datasources::v2::InvalidateTableCacheFunction3 {
    using Fields = c::PlanningFields<cppgc::Member<const c::TableCatalog>, cppgc::Member<const c::Table>,
        c::QualifiedNative<std::shared_ptr<const c::Identifier>>, bool>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<DefinitionInvalidateTableCache>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Borrow<c::TableCatalog> catalog, c::Table::Ptr table,
            std::shared_ptr<const c::Identifier> identifier, bool fail = false) {
        return {Fields(std::make_tuple(access.member(catalog), access.member(table), c::qualify_native(std::move(identifier)), fail))};
    }
public:
    DefinitionInvalidateTableCache(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : InvalidateTableCacheFunction3(access), fields_(std::move(args.fields)) {}
    Borrow<c::TableCatalog> captured_catalog() const { return e::CurrentAccess::get().local(fields_.get<0>()); }
    c::Table::Ptr captured_table() const { return e::CurrentAccess::get().local(fields_.get<1>()); }
    void apply(Borrow<c::TableCatalog> catalog, c::Table::Ptr table, std::shared_ptr<const c::Identifier> identifier) const override {
        auto access = e::CurrentAccess::get();
        check(access.same_identity(catalog, captured_catalog()) && access.same_identity(table, captured_table()) && identifier &&
            identifier->equals(*fields_.get<2>().get()), "typed invalidation callback receives catalog, actual old Table and Identifier in source order");
        ++calls;
        if (fields_.get<3>()) throw std::runtime_error("invalidation fixture failure");
    }
    void Trace(cppgc::Visitor *visitor) const override { InvalidateTableCacheFunction3::Trace(visitor); fields_.Trace(visitor); }
    mutable int calls = 0;
private:
    Fields fields_;
};
void replace_table_definition(Borrow<Session> session) {
    using Replace = e::datasources::v2::ReplaceTableExec;
    using Callback = e::datasources::v2::InvalidateTableCacheFunction3;
    static_assert(std::is_base_of_v<e::datasources::v2::LeafV2CommandExec, Replace>);
    static_assert(std::is_base_of_v<e::PlanningHeapObject, Callback> && !std::is_base_of_v<e::SparkPlan, Callback>);
    static_assert(std::is_same_v<decltype(std::declval<const Callback &>().apply(std::declval<Borrow<c::TableCatalog>>(),
        std::declval<c::Table::Ptr>(), std::declval<std::shared_ptr<const c::Identifier>>())), void>);
    auto access = e::CurrentAccess::get();
    auto catalog = make<DefinitionTableCatalog>("catalog");
    auto capability = access.cast<const c::TableCatalog>(catalog);
    auto old_table = make<DefinitionTable>("old_table");
    auto ident = c::Identifier::of({"nested", ""}, "T");
    auto invalidate = make<DefinitionInvalidateTableCache>(capability, old_table, ident);
    auto other_invalidate = make<DefinitionInvalidateTableCache>(capability, old_table, ident);
    check(invalidate->to_string() == "<function3>" && invalidate->captured_catalog() == capability &&
        invalidate->captured_table() == old_table, "typed Function3 retains traced graph captures and source default rendering");
    auto column = c::Column::create(access, "a", c::AnnotatedType(d::LogicalType::INTEGER), true);
    auto columns = make<c::ColumnArray>(c::ColumnArray::Values{column});
    auto ref = make<c::connector::FieldReference>(std::vector<std::string>{"a"});
    auto transform = make<c::connector::ApplyTransform>("identity", c::connector::Expression::Children{ref});
    Replace::Partitioning partitioning{transform, transform};
    auto spec = make<c::TableSpec>(c::TableSpec::Properties{{"kept", "yes"}, {"owner", "spoofed"}}, std::optional<std::string>("parquet"),
        c::TableSpec::Properties{{"k", "v"}}, std::optional<std::string>{}, std::optional<std::string>(""),
        std::optional<std::string>{}, c::SerdeInfo::Ptr{}, false);
    c::CurrentUserContext::Scope alice(std::string("pg_alice"));
    auto plan = make<Replace>(session, capability, ident, columns, partitioning, spec, false, invalidate);
    check(plan->node_name() == "ReplaceTable" && plan->catalog() == capability && plan->ident()->equals(*ident) && plan->columns() == columns &&
        plan->partitioning() == partitioning && plan->table_spec() == spec && !plan->or_create() && plan->invalidate_cache() == invalidate,
        "ReplaceTableExec keeps seven raw source fields and direct LeafV2 shape independently of CreateTableExec");
    check(plan->table_properties().at("owner") == "pg_alice" && plan->table_properties().at("provider") == "parquet" &&
        plan->table_properties().at("option.k") == "v" && plan->table_properties().at("comment").empty(),
        "ReplaceTable eagerly applies the shared source property conversion before execution");
    check(plan->children().empty() && plan->output().empty() && plan->produced_attributes().empty() && plan->references().empty() &&
        plan->expressions().empty() && plan->metrics().empty() && plan->output_ordering().empty() && plan->required_child_distribution().empty(),
        "ReplaceTable adds no physical inputs, expressions, metrics or ordering defaults");
    auto same = make<Replace>(session, capability, c::Identifier::of({"nested", ""}, "T"), columns, partitioning, spec, false, invalidate);
    check(same->fast_equals(*plan) && same->hash_code() == plan->hash_code(), "source Identifier value equality and raw fields form structural identity");
    auto other_callback = make<Replace>(session, capability, ident, columns, partitioning, spec, false, other_invalidate);
    auto or_create = make<Replace>(session, capability, ident, columns, partitioning, spec, true, invalidate);
    auto other_array = make<Replace>(session, capability, ident, columns->clone(), partitioning, spec, false, invalidate);
    auto other_parts = make<Replace>(session, capability, ident, columns, Replace::Partitioning{transform}, spec, false, invalidate);
    check(!other_callback->fast_equals(*plan) && !or_create->fast_equals(*plan) && !other_array->fast_equals(*plan) && !other_parts->fast_equals(*plan),
        "callback/array identities, partition sequence and orCreate flag remain distinct case fields");
    {
        c::CurrentUserContext::Scope bob(std::string("pg_bob"));
        auto copied = access.cast<const Replace>(plan->clone());
        check(copied && copied->fast_equals(*plan) && copied->hash_code() == plan->hash_code() && copied->columns() == columns &&
            copied->invalidate_cache() == invalidate && copied->session() == session && copied->table_properties().at("owner") == "pg_bob" &&
            plan->table_properties().at("owner") == "pg_alice", "clone retains raw references but recomputes eager owner outside source case key");
        columns->update(0, c::Column::create(access, "new", c::AnnotatedType(d::LogicalType::VARCHAR), false));
        check(copied->columns()->apply(0) == plan->columns()->apply(0), "clone shares mutable Column array slots as source Array does");
    }
    size_t visits = 0;
    auto unchanged = plan->map_expressions([&](c::Expression::Ptr expression) { ++visits; return expression; });
    check(visits == 0 && unchanged->fast_equals(*plan), "metadata descriptors and callback are opaque to expression traversal");
    for (auto candidate : std::vector<e::SparkPlan::Ptr>{plan, or_create}) {
        bool unsupported = false;
        try { candidate->execute_collect(); } catch (const std::logic_error &error) {
            unsupported = std::string(error.what()) == "ReplaceTableExec execution is not implemented (definition-only translation)";
        }
        check(unsupported, "ReplaceTable mock rejects for either orCreate value before invalidation, drop or create");
    }
    check(catalog->calls == 0 && invalidate->calls == 0 && other_invalidate->calls == 0 &&
        old_table->schema_reads == 0 && old_table->property_reads == 0, "definition/copy/mock do not query provider or invalidate caches");
    invalidate->apply(capability, old_table, ident);
    check(invalidate->calls == 1, "separate callback definition can receive its actual three typed arguments");
    auto failing = make<DefinitionInvalidateTableCache>(capability, old_table, ident, true);
    rejects<std::runtime_error>([&] { failing->apply(capability, old_table, ident); });
    check(failing->calls == 1, "typed callback does not swallow invocation failure");
    rejects<std::invalid_argument>([&] { make<Replace>(session, capability, ident, columns, partitioning, spec, false, Callback::Ptr{}); });
}
void listing_strategy_dispatch(Borrow<Session> session) {
    const auto active = session->activate_query();
    const auto strategy = make<e::datasources::v2::DataSourceV2Strategy>();
    const std::vector<std::string> parts{"MiXed", "a.b"};
    const std::optional<std::string> pattern{"a*|B?"};
    const auto tables = make<DefinitionTableCatalog>("tables");
    const auto namespaces = make<DefinitionNamespaceCatalog>("namespaces");
    const auto functions = make<DefinitionFunctionCatalog>("functions");
    const auto table_ns = make<c::ResolvedNamespace>(tables, parts, c::ResolvedNamespace::Properties{});
    const auto namespace_ns = make<c::ResolvedNamespace>(namespaces, parts, c::ResolvedNamespace::Properties{});
    const auto function_ns = make<c::ResolvedNamespace>(functions, parts, c::ResolvedNamespace::Properties{});
    const auto table_command = make<c::ShowTables>(table_ns, pattern);
    const auto namespace_command = make<c::ShowNamespaces>(namespace_ns, pattern);
    const auto function_command = make<c::ShowFunctions>(function_ns, true, false, pattern);
    const auto describe_command = make<c::DescribeNamespace>(namespace_ns, true);
    const auto table_calls = tables->calls, namespace_calls = namespaces->calls, function_calls = functions->calls;
    const auto only = [&](c::LogicalPlan::Ptr command) {
        const auto candidates = strategy->apply(command);
        check(candidates.size() == 1, "resolved listing has one physical candidate");
        return candidates[0];
    };
    const auto show_tables = cast<e::datasources::v2::ShowTablesExec>(only(table_command));
    check(show_tables && show_tables->catalog() == tables && show_tables->name_space() == parts &&
        show_tables->pattern() == pattern && show_tables->output() == table_command->output() && show_tables->session() == session,
        "SHOW TABLES dispatch preserves catalog, raw namespace/pattern, output identity and session");
    const auto show_namespaces = cast<e::datasources::v2::ShowNamespacesExec>(only(namespace_command));
    check(show_namespaces && show_namespaces->catalog() == namespaces && show_namespaces->name_space() == parts &&
        show_namespaces->pattern() == pattern && show_namespaces->output() == namespace_command->output(),
        "SHOW NAMESPACES dispatch preserves its concrete catalog role and original output");
    const auto show_functions = cast<e::datasources::v2::ShowFunctionsExec>(only(function_command));
    check(show_functions && show_functions->catalog() == functions && show_functions->name_space() == parts &&
        show_functions->user_scope() && !show_functions->system_scope() && show_functions->pattern() == pattern &&
        show_functions->output() == function_command->output(), "SHOW FUNCTIONS dispatch preserves scope flags and metadata");
    const auto describe = cast<e::datasources::v2::DescribeNamespaceExec>(only(describe_command));
    check(describe && describe->catalog() == namespaces && describe->namespace_parts() == parts && describe->is_extended() &&
        describe->output() == describe_command->output(), "DESCRIBE NAMESPACE dispatch preserves extended flag and output");
    check(tables->calls == table_calls && namespaces->calls == namespace_calls && functions->calls == function_calls,
        "listing strategy does not call catalog names, loaders or listing providers");
    const auto no_role = make<c::ResolvedNamespace>(make<DefinitionCatalog>("plain"), parts, c::ResolvedNamespace::Properties{});
    rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(make<c::ShowTables>(no_role, pattern)); });
    rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(make<c::ShowNamespaces>(no_role, pattern)); });
    rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(make<c::ShowFunctions>(no_role, false, true, pattern)); });
    rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(make<c::DescribeNamespace>(no_role, false)); });
    const auto unresolved = make<c::OneRowRelation>();
    check(strategy->apply(make<c::ShowTables>(unresolved, pattern)).empty() &&
        strategy->apply(make<c::ShowNamespaces>(unresolved, pattern)).empty() &&
        strategy->apply(make<c::ShowFunctions>(unresolved, true, true, pattern)).empty() &&
        strategy->apply(make<c::DescribeNamespace>(unresolved, false)).empty(),
        "listing strategy declines targets without a resolved namespace");
}

void variable_strategy_dispatch(Borrow<Session> session) {
    const auto active = session->activate_query();
    const auto strategy = make<e::datasources::v2::DataSourceV2Strategy>();
    const auto catalog = make<DefinitionCatalog>("variables");
    const auto name = c::Identifier::of({"MiXed"}, "Var");
    const auto identifier = make<c::ResolvedIdentifier>(catalog, name);
    const auto literal = make<c::Literal>(d::Value::INTEGER(42));
    const auto expression = make<c::DefaultValueExpression>(literal, " 42 ");
    const auto create = make<c::CreateVariable>(identifier, expression, true);
    check(create->resolved(), "variable declaration enters strategy resolved");
    const auto created = strategy->apply(create);
    check(created.size() == 1, "resolved variable declaration has one candidate");
    const auto create_exec = cast<e::command::v2::CreateVariableExec>(created[0]);
    check(create_exec && create_exec->session() == session && create_exec->resolved_identifier() == identifier &&
        create_exec->default_expr() == expression && create_exec->replace(),
        "CREATE VARIABLE dispatch preserves active session, identifier, default SQL and replace");
    const auto dropped = strategy->apply(make<c::DropVariable>(identifier, true));
    check(dropped.size() == 1, "resolved variable drop has one candidate");
    const auto drop_exec = cast<e::command::v2::DropVariableExec>(dropped[0]);
    check(drop_exec && drop_exec->session() == session && drop_exec->name() == "Var" && drop_exec->if_exists(),
        "DROP VARIABLE dispatch retains the raw identifier name and IF EXISTS");
    c::VariableDefinition definition{name, " 42 ", literal};
    const auto variable = make<c::VariableReference>(std::vector<std::string>{"MiXed", "Var"},
        catalog, name, definition, false);
    const auto query = make<c::LocalRelation>(c::LogicalPlan::Attributes{
        make<c::AttributeReference>("left", d::LogicalType::INTEGER),
        make<c::AttributeReference>("right", d::LogicalType::INTEGER)});
    const auto set = make<c::SetVariable>(c::LogicalPlan::Expressions{variable, variable}, query);
    check(set->resolved(), "SET variable query and captured targets enter strategy resolved");
    const auto assigned = strategy->apply(set);
    check(assigned.size() == 1, "resolved variable assignment has one candidate");
    const auto set_exec = cast<e::command::v2::SetVariableExec>(assigned[0]);
    check(set_exec && set_exec->session() == session && set_exec->variables().size() == 2 &&
        set_exec->variables()[0] == variable && set_exec->variables()[1] == variable,
        "SET VARIABLE dispatch retains duplicate targets and order");
    const auto later = cast<e::PlanLater>(set_exec->query());
    check(later && later->plan() == query, "SET VARIABLE defers the exact source query without executing it");
    const auto wrong_target = make<c::SetVariable>(c::LogicalPlan::Expressions{literal}, query);
    check(wrong_target->resolved() && strategy->apply(wrong_target).empty(),
        "resolved non-variable target is declined rather than cast into an assignment");
    const auto unrelated = make<c::OneRowRelation>();
    check(strategy->apply(make<c::CreateVariable>(unrelated, expression, false)).empty() &&
        strategy->apply(make<c::DropVariable>(unrelated, false)).empty(),
        "non-identifier variable commands are declined before physical construction");
    check(catalog->initialize_calls == 0 && catalog->default_namespace_reads == 0,
        "variable strategy dispatch does not initialize or query the provider");
}

void create_variable_definition(Borrow<Session> session) {
    using Create = e::command::v2::CreateVariableExec;
    static_assert(std::is_base_of_v<e::datasources::v2::LeafV2CommandExec, Create> && std::is_base_of_v<c::ExpressionsEvaluator, Create>);
    static_assert(std::is_convertible_v<const Create *, const e::SparkPlan *>);
    auto catalog = make<DefinitionCatalog>("variables");
    auto identifier = make<c::ResolvedIdentifier>(catalog, c::Identifier::of({"MixedCase", ""}, "Var"));
    auto value = make<c::Literal>(duckdb::Value::INTEGER(42));
    auto expression = make<c::DefaultValueExpression>(value, " 42 ");
    auto plan = make<Create>(session, identifier, expression, true);
    check(plan->resolved_identifier() == identifier && plan->default_expr() == expression && plan->replace() &&
        plan->session() == session && plan->children().empty() && plan->output().empty() && plan->produced_attributes().empty() &&
        plan->references().empty() && plan->expressions().size() == 1 && plan->expressions()[0] == expression,
        "CreateVariable keeps three source fields, non-child identifier and one typed default expression with empty output");
    check(plan->resolved_identifier()->identifier()->name_space() == std::vector<std::string>({"MixedCase", ""}) &&
        plan->resolved_identifier()->identifier()->name() == "Var" && plan->default_expr()->original_sql() == " 42 ",
        "construction preserves case, empty namespace parts and original SQL instead of running normalization");
    const auto hash = plan->hash_code();
    auto copied = cast<Create>(plan->clone());
    check(copied && copied->fast_equals(*plan) && copied->hash_code() == hash && copied->session() == session &&
        copied->default_expr() == expression && copied->resolved_identifier() == identifier, "clone retains inherited Session and three source keys");
    auto no_replace = make<Create>(session, identifier, expression, false);
    auto different_sql = make<Create>(session, identifier, make<c::DefaultValueExpression>(value, "42"), true);
    auto other_identifier = make<c::ResolvedIdentifier>(catalog, c::Identifier::of({"MixedCase", ""}, "Other"));
    check(!no_replace->fast_equals(*plan) && !different_sql->fast_equals(*plan) && !make<Create>(session, other_identifier, expression, true)->fast_equals(*plan),
        "replace, default-expression structure/original SQL and resolved identifier participate independently in identity");
    auto attribute = make<c::AttributeReference>("bound_default", duckdb::LogicalType::INTEGER);
    auto changed_expression = make<c::DefaultValueExpression>(attribute, "bound_default");
    auto changed = cast<Create>(plan->map_expressions([&](const c::Expression::Ptr &) -> c::Expression::Ptr { return changed_expression; }));
    check(changed && changed->default_expr() == changed_expression && changed->resolved_identifier() == identifier &&
        changed->references() == c::AttributeSet(attribute) && changed->replace(), "typed expression replacement changes only defaultExpr and updates raw references");
    rejects<std::invalid_argument>([&] { plan->map_expressions([&](const c::Expression::Ptr &) -> c::Expression::Ptr { return value; }); });
    plan->initialize(0); // Source ExpressionsEvaluator.initialize default is empty.
    for (int attempt = 0; attempt != 2; ++attempt) {
        bool unsupported = false;
        try { plan->execute_collect(); } catch (const std::logic_error &error) {
            unsupported = std::string(error.what()) == "CreateVariableExec execution is not implemented (definition-only translation)";
        }
        check(unsupported && catalog->initialize_calls == 0 && catalog->default_namespace_reads == 0,
            "run mock rejects before expression evaluation, variable-manager lookup or catalog mutation; failures do not become empty success");
    }
}
class SetVariableQueryProbe final : public e::LeafExecNode {
    using Stored = std::vector<cppgc::Member<const c::Attribute>>;
    struct GCArgs { GCBase base; Stored attributes; };
    friend struct c::NodeFactory<SetVariableQueryProbe>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Attributes attributes) { return {prepare_base(access), c::FieldCodec<Attributes>::store(access, attributes)}; }
public:
    SetVariableQueryProbe(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : LeafExecNode(access, std::move(args.base)), fields_(std::make_tuple(std::move(args.attributes))) {}
    Attributes output() const override { auto access = e::CurrentAccess::get(); return c::FieldRead<Stored>::read(access, fields_.get<0>()); }
    c::PartitioningPtr output_partitioning() const override { return make<c::SinglePartition>(); }
    c::SortOrder::Ordering output_ordering() const override { return output().empty() ? c::SortOrder::Ordering{} : c::SortOrder::Ordering{make<c::SortOrder>(output()[0], c::SortDirection::ascending())}; }
    e::CollectedPlanResult::Ptr execute_collect() const override { ++collect_calls; throw std::logic_error("query collection fixture must not run"); }
    std::string node_name() const override { return "SetVariableQueryDefinitionFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { LeafExecNode::Trace(visitor); fields_.Trace(visitor); }
    mutable int collect_calls = 0;
protected:
    Expressions expression_arguments() const override { auto values = output(); return Expressions(values.begin(), values.end()); }
    Ptr copy_with_children(Children children) const override { check(children.empty(), "query fixture is leaf"); return make<SetVariableQueryProbe>(output()); }
    Ptr copy_with_expressions(Expressions expressions) const override { c::ExpressionFieldRewriter rewrite(expressions); auto attributes = rewrite.rewrite(output()); rewrite.require_consumed(); return make<SetVariableQueryProbe>(attributes); }
    bool same_parameters(const e::SparkPlan &plan) const override { const auto &other = static_cast<const SetVariableQueryProbe &>(plan); return output() == other.output(); }
    size_t parameter_hash() const override { size_t hash = 0; for (auto value : output()) hash = hash * 31U + value->hash_code(); return hash; }
    e::PlanningRDD::Ptr do_execute() const override { throw std::logic_error("query fixture has no execution"); }
private:
    c::PlanningFields<Stored> fields_;
};
void set_variable_definition(Borrow<Session> session) {
    using Ref = c::VariableReference;
    using Set = e::command::v2::SetVariableExec;
    static_assert(std::is_base_of_v<c::LeafExpression, Ref> && !std::is_base_of_v<c::Attribute, Ref>);
    static_assert(std::is_base_of_v<e::datasources::v2::V2CommandExec, Set> && !std::is_base_of_v<e::UnaryExecNode, Set>);
    static_assert(std::is_base_of_v<c::UnaryLike<e::SparkPlan>, Set> && std::is_convertible_v<const Set *, const e::SparkPlan *>);
    auto catalog = make<DefinitionCatalog>("catalog");
    auto ident = c::Identifier::of({"", "a.b", "ti`ck"}, "target");
    auto value = make<c::Literal>(d::Value::INTEGER(42));
    c::VariableDefinition definition{ident, " 42 ", value};
    const std::vector<std::string> original{"MiXed", "Name.Part", "MiXed"};
    auto target = make<Ref>(original, catalog, ident, definition, false);
    auto foldable = make<Ref>(original, catalog, ident, definition);
    check(target->original_name_parts() == original && target->catalog() == catalog && target->identifier()->equals(*ident) &&
        target->var_def().identifier->equals(*ident) && target->var_def().default_value_sql == " 42 " && target->var_def().current_value == value &&
        !target->can_fold() && !target->foldable() && foldable->can_fold() && foldable->foldable() && target->data_type() == d::LogicalType::INTEGER &&
        !target->nullable() && target->children().empty() && target->references().empty(), "VariableReference keeps five fields/default foldability and delegates captured Literal metadata without becoming an Attribute");
    check(target->sql() == "variablereference(catalog.``.`a.b`.`ti``ck`.target=" + value->sql() + ")" && target->simple_string() == target->sql(),
        "display uses qualified catalog/identifier parts with source quoteIfNeeded and underlying native Literal SQL");
    auto reference_copy = cast<Ref>(target->clone());
    check(reference_copy && reference_copy->fast_equals(*target) && reference_copy->hash_code() == target->hash_code() && !foldable->fast_equals(*target), "reference clone retains raw key and canFold remains an independent key");
    auto changed_definition = definition; changed_definition.default_value_sql = "42";
    check(!make<Ref>(std::vector<std::string>{"other"}, catalog, ident, definition, false)->fast_equals(*target) &&
        !make<Ref>(original, make<DefinitionCatalog>("catalog"), ident, definition, false)->fast_equals(*target) &&
        !make<Ref>(original, catalog, c::Identifier::of({}, "target"), definition, false)->fast_equals(*target) &&
        !make<Ref>(original, catalog, ident, changed_definition, false)->fast_equals(*target), "original names, catalog identity, identifier and varDef are independently retained");
    auto null_value = make<c::Literal>(d::Value(d::LogicalType::VARCHAR));
    changed_definition.current_value = null_value;
    auto null_ref = make<Ref>(original, catalog, ident, changed_definition, false);
    check(null_ref->nullable() && null_ref->data_type() == d::LogicalType::VARCHAR && target->var_def().current_value == value,
        "captured definitions are independent snapshots and literal type/nullability are preserved");
    auto a = make<c::AttributeReference>("result", d::LogicalType::INTEGER);
    auto query = make<SetVariableQueryProbe>(e::SparkPlan::Attributes{a, a});
    auto plan = make<Set>(session, Set::Variables{target, target}, query);
    check(plan->variables() == Set::Variables{target, target} && plan->query() == query && plan->child() == query && plan->children().size() == 1 &&
        plan->session() == session && plan->output().empty() && plan->produced_attributes().empty() && plan->references().empty() && plan->expressions().size() == 2,
        "SetVariable retains target order/duplicates and query as the sole child without synthesizing result columns");
    check(bool(cast<c::UnknownPartitioning>(plan->output_partitioning())) && plan->output_partitioning()->num_partitions() == 0 && plan->output_ordering().empty(),
        "V2CommandExec with UnaryLike preserves SparkPlan defaults rather than forwarding query properties");
    auto copied = cast<Set>(plan->clone());
    check(copied && copied->fast_equals(*plan) && copied->hash_code() == plan->hash_code() && copied->session() == session && copied->variables() == plan->variables(),
        "command clone retains targets and inherited actual Session outside the case-class key");
    auto shorter = make<Set>(session, Set::Variables{target}, query);
    auto different = make<Set>(session, Set::Variables{foldable, target}, query);
    check(!shorter->fast_equals(*plan) && !different->fast_equals(*plan), "target vector size and each typed expression participate in the structural key");
    auto replacement = make<SetVariableQueryProbe>(e::SparkPlan::Attributes{});
    auto replaced = cast<Set>(plan->with_new_children({replacement}));
    check(replaced && replaced->query() == replacement && replaced->variables() == plan->variables(), "withNewChild replaces query without rewriting targets");
    auto changed = cast<Set>(plan->map_expressions([&](const c::Expression::Ptr &) -> c::Expression::Ptr { return foldable; }));
    check(changed && changed->variables() == Set::Variables{foldable, foldable} && changed->query() == query, "typed target rewrite preserves query and both duplicate slots");
    rejects<std::invalid_argument>([&] { plan->map_expressions([&](const c::Expression::Ptr &) -> c::Expression::Ptr { return value; }); });
    auto empty = make<Set>(session, Set::Variables{}, replacement);
    check(empty->variables().empty() && empty->expressions().empty(), "empty raw target list is not rejected by the physical definition constructor");
    for (int attempt = 0; attempt != 2; ++attempt) {
        bool unsupported = false;
        try { plan->execute_collect(); } catch (const std::logic_error &error) { unsupported = std::string(error.what()) == "SetVariableExec execution is not implemented (definition-only translation)"; }
        check(unsupported && query->collect_calls == 0, "run mock does not collect RHS query, choose variable managers or assign values; repeated failure is not empty success");
    }
}


class DefinitionCustomMetric final : public c::connector::CustomMetric {
    struct GCArgs {};
    friend struct c::NodeFactory<DefinitionCustomMetric>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    DefinitionCustomMetric(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : CustomMetric(access) {}
    std::string name() const override { ++name_calls; return "custom"; }
    std::string description() const override { ++description_calls; return "fixture metric"; }
    std::string aggregate_task_metrics(const std::vector<int64_t> &values) const override { ++aggregate_calls; return std::to_string(values.size()); }
    mutable int name_calls = 0, description_calls = 0, aggregate_calls = 0;
};
class DefinitionCustomTaskMetric final : public c::connector::CustomTaskMetric {
    using GCArgs = std::tuple<int64_t>;
    friend struct c::NodeFactory<DefinitionCustomTaskMetric>;
    static GCArgs prepare(e::PlanningOwnerAccess &, int64_t value) { return {value}; }
public:
    DefinitionCustomTaskMetric(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : CustomTaskMetric(access), fields_(std::move(args)) {}
    std::string name() const override { return "custom"; }
    int64_t value() const override { return fields_.get<0>(); }
    void Trace(cppgc::Visitor *visitor) const override { CustomTaskMetric::Trace(visitor); fields_.Trace(visitor); }
private:
    c::PlanningFields<int64_t> fields_;
};
class DefinitionV1Write final : public c::connector::V1Write {
    struct GCArgs {};
    friend struct c::NodeFactory<DefinitionV1Write>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    DefinitionV1Write(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : V1Write(access) {}
    e::PlanningBorrow<const lemo::sql::sources::InsertableRelation> to_insertable_relation() const override {
        ++relation_calls; throw std::logic_error("V1 relation fixture must not execute");
    }
    std::vector<Borrow<c::connector::CustomMetric>> supported_custom_metrics() const override {
        ++supported_calls; auto value = c::CurrentAccess::get().local(metric_);
        return value ? std::vector<Borrow<c::connector::CustomMetric>>{value} : std::vector<Borrow<c::connector::CustomMetric>>{};
    }
    std::vector<Borrow<c::connector::CustomTaskMetric>> report_driver_metrics() const override { ++report_calls; return {}; }
    void set_supported(Borrow<c::connector::CustomMetric> metric) const { metric_ = c::CurrentAccess::get().member(metric); }
    void Trace(cppgc::Visitor *visitor) const override { V1Write::Trace(visitor); visitor->Trace(metric_); }
    mutable int supported_calls = 0, relation_calls = 0, report_calls = 0;
private:
    mutable cppgc::Member<const c::connector::CustomMetric> metric_;
};
class DefinitionWritableTable final : public c::Table, public c::SupportsWrite {
    struct GCArgs {};
    friend struct c::NodeFactory<DefinitionWritableTable>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    DefinitionWritableTable(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : Table(access) {}
    std::string name() const override { return "writable"; }
    c::PlanSchema schema() const override { ++metadata_reads; return {}; }
    std::set<c::TableCapability> capabilities() const override {
        ++metadata_reads;
        return v1_batch_write ? std::set<c::TableCapability>{c::TableCapability::V1_BATCH_WRITE} : std::set<c::TableCapability>{};
    }
    c::connector::WriteBuilder::Ptr new_write_builder(c::connector::LogicalWriteInfo::Ptr) const override {
        ++builder_calls; throw std::logic_error("table builder fixture must not run");
    }
    void Trace(cppgc::Visitor *visitor) const override { Table::Trace(visitor); SupportsWrite::Trace(visitor); }
    mutable int builder_calls = 0, metadata_reads = 0;
    mutable bool v1_batch_write = false;
};
void append_data_v1_definition(Borrow<Session> session) {
    using Append = e::datasources::v2::AppendDataExecV1;
    using Fallback = e::datasources::v2::V1FallbackWriters;
    static_assert(std::is_base_of_v<Fallback, Append> && std::is_base_of_v<e::datasources::v2::LeafV2CommandExec, Fallback>);
    static_assert(std::is_base_of_v<e::datasources::v2::SupportsV1Write, Fallback> && std::is_convertible_v<const Append *, const e::SparkPlan *>);
    static_assert(std::is_base_of_v<c::connector::Write, c::connector::V1Write> && c::connector::CustomMetric::initial_value == 0);
    static_assert(std::is_same_v<decltype(std::declval<const c::connector::V1Write &>().to_insertable_relation()), Borrow<lemo::sql::sources::InsertableRelation>>);
    auto table = make<DefinitionWritableTable>();
    auto logical = make<c::LocalRelation>(e::SparkPlan::Attributes{make<c::AttributeReference>("input", d::LogicalType::INTEGER)});
    auto catalog = make<DefinitionTableCatalog>("captured");
    auto refresh = make<DefinitionUnitFunction>(catalog);
    auto write = make<DefinitionV1Write>();
    auto plan = make<Append>(session, table, logical, refresh, write);
    check(plan->table() == table && plan->plan() == logical && plan->refresh_cache() == refresh && plan->write() == write &&
        plan->session() == session && plan->children().empty() && plan->inner_children().empty() && plan->expressions().empty() &&
        plan->output().empty() && plan->produced_attributes().empty() && plan->references().empty() && plan->metrics().empty() &&
        write->supported_calls == 1 && table->metadata_reads == 0 && table->builder_calls == 0,
        "AppendDataExecV1 retains four distinct source fields, logical plan is not a physical child; metrics val eagerly reads the supplied write once");
    check(plan->output_ordering().empty() && bool(cast<c::UnknownPartitioning>(plan->output_partitioning())), "leaf V2 source partition/order defaults remain conservative");
    auto copy = cast<Append>(plan->clone());
    check(copy && copy->fast_equals(*plan) && copy->hash_code() == plan->hash_code() && copy->session() == session &&
        copy->write() == write && copy->refresh_cache() == refresh && write->supported_calls == 2,
        "copy retains actual Session and four keys, reconstructing eager metrics rather than sharing a lazy accessor");
    auto other_write = make<DefinitionV1Write>();
    auto other_logical = make<c::LocalRelation>(e::SparkPlan::Attributes{});
    auto other_refresh = make<DefinitionUnitFunction>(catalog);
    check(!make<Append>(session, make<DefinitionWritableTable>(), logical, refresh, write)->fast_equals(*plan) &&
        !make<Append>(session, table, other_logical, refresh, write)->fast_equals(*plan) &&
        !make<Append>(session, table, logical, other_refresh, write)->fast_equals(*plan) &&
        !make<Append>(session, table, logical, refresh, other_write)->fast_equals(*plan), "table/plan/refresh/write independently participate in structural identity");
    auto rewritten = cast<Append>(plan->map_expressions([](const c::Expression::Ptr &value) { return value; }));
    check(rewritten && rewritten->plan() == logical && rewritten->refresh_cache() == refresh, "empty expression rewrite does not descend into logical plan");
    for (int attempt = 0; attempt < 2; ++attempt) {
        bool mock = false;
        try { plan->execute_collect(); } catch (const std::logic_error &error) { mock = std::string(error.what()) == "V1FallbackWriters execution is not implemented (definition-only translation)"; }
        check(mock && write->relation_calls == 0 && write->report_calls == 0 && refresh->calls == 0 && session->execute_plan_calls == 0 && table->builder_calls == 0,
            "run mock rejects before relation/Dataset, write, refresh, finally driver-report or listener updates; repeated error is not success");
    }
    rejects<std::logic_error>([&] { plan->run(); }); // Source run override is public.
    auto custom = make<DefinitionCustomMetric>();
    auto task = make<DefinitionCustomTaskMetric>(-9);
    check(custom->description() == "fixture metric" && custom->aggregate_task_metrics({-1, 0, 7}) == "3" &&
        task->name() == "custom" && task->value() == -9, "complete metric/task interface signatures retain names, descriptions, signed values and aggregation callback domain");
    write->set_supported(custom);
    auto before = write->supported_calls;
    check(plan->metrics().empty() && plan->metrics().empty() && write->supported_calls == before,
        "eager metrics snapshot is not recomputed when the supplied writer later changes");
    bool metric_mock = false;
    try { plan->clone(); } catch (const std::logic_error &error) { metric_mock = std::string(error.what()).find("SQLMetrics.createV2CustomMetric is not implemented") != std::string::npos; }
    check(metric_mock && write->supported_calls == before + 1 && custom->name_calls == 1 && write->relation_calls == 0 && write->report_calls == 0,
        "new copy eagerly encounters its real declared custom metric and fails explicitly at factory instead of substituting an empty map");
}


void overwrite_by_expression_v1_definition(Borrow<Session> session) {
    using Overwrite = e::datasources::v2::OverwriteByExpressionExecV1;
    using Append = e::datasources::v2::AppendDataExecV1;
    static_assert(std::is_base_of_v<e::datasources::v2::V1FallbackWriters, Overwrite> && !std::is_base_of_v<Append, Overwrite>);
    static_assert(std::is_base_of_v<e::datasources::v2::LeafV2CommandExec, Overwrite> &&
        std::is_base_of_v<e::datasources::v2::SupportsV1Write, Overwrite> && std::is_convertible_v<const Overwrite *, const e::SparkPlan *>);
    auto table = make<DefinitionWritableTable>();
    auto logical = make<c::LocalRelation>(e::SparkPlan::Attributes{make<c::AttributeReference>("overwrite_input", d::LogicalType::INTEGER)});
    auto catalog = make<DefinitionTableCatalog>("captured");
    auto refresh = make<DefinitionUnitFunction>(catalog);
    auto write = make<DefinitionV1Write>();
    auto plan = make<Overwrite>(session, table, logical, refresh, write);
    check(plan->table() == table && plan->plan() == logical && plan->refresh_cache() == refresh && plan->write() == write && plan->session() == session &&
        plan->children().empty() && plan->inner_children().empty() && plan->expressions().empty() && plan->output().empty() &&
        plan->produced_attributes().empty() && plan->references().empty() && plan->metrics().empty() && write->supported_calls == 1,
        "Overwrite V1 retains four source fields and eager base metrics; no extra filter/overwrite flag or physical query child");
    auto appended = make<Append>(session, table, logical, refresh, write);
    check(!plan->fast_equals(*appended) && !appended->fast_equals(*plan) && plan->node_name() == "OverwriteByExpressionExecV1" &&
        plan->output_ordering().empty() && bool(cast<c::UnknownPartitioning>(plan->output_partitioning())),
        "distinct source PP type remains different from append even with identical four fields; leaf defaults stay conservative");
    auto before = write->supported_calls;
    auto copied = cast<Overwrite>(plan->clone());
    check(copied && copied->fast_equals(*plan) && copied->hash_code() == plan->hash_code() && copied->session() == session &&
        copied->plan() == logical && copied->write() == write && copied->refresh_cache() == refresh && write->supported_calls == before + 1,
        "clone retains Overwrite type, keys and actual Session while rebuilding eager metrics");
    check(!make<Overwrite>(session, make<DefinitionWritableTable>(), logical, refresh, write)->fast_equals(*plan) &&
        !make<Overwrite>(session, table, make<c::LocalRelation>(e::SparkPlan::Attributes{}), refresh, write)->fast_equals(*plan) &&
        !make<Overwrite>(session, table, logical, make<DefinitionUnitFunction>(catalog), write)->fast_equals(*plan) &&
        !make<Overwrite>(session, table, logical, refresh, make<DefinitionV1Write>())->fast_equals(*plan), "four fields participate independently in Overwrite V1 identity");
    auto changed = cast<Overwrite>(plan->map_expressions([](const c::Expression::Ptr &value) { return value; }));
    check(changed && changed->plan() == logical && changed->table() == table && changed->write() == write,
        "expression rewrite preserves raw logical plan and writer rather than constructing an overwrite filter");
    for (int attempt = 0; attempt < 2; ++attempt) {
        bool mock = false;
        try { plan->execute_collect(); } catch (const std::logic_error &error) { mock = std::string(error.what()) == "V1FallbackWriters execution is not implemented (definition-only translation)"; }
        check(mock && write->relation_calls == 0 && write->report_calls == 0 && refresh->calls == 0 && table->builder_calls == 0 && table->metadata_reads == 0 && session->execute_plan_calls == 0,
            "run mock does not truncate, choose filters, insert, refresh or report metrics; atomic overwrite is not fabricated");
    }
    auto custom = make<DefinitionCustomMetric>(); write->set_supported(custom); before = write->supported_calls;
    check(plan->metrics().empty() && write->supported_calls == before, "constructed empty metric map stays a source eager snapshot");
    bool metric_mock = false;
    try { plan->clone(); } catch (const std::logic_error &error) { metric_mock = std::string(error.what()).find("SQLMetrics.createV2CustomMetric is not implemented") != std::string::npos; }
    check(metric_mock && write->supported_calls == before + 1 && custom->name_calls == 1 && write->relation_calls == 0,
        "copy reads the actual changed writer and explicitly rejects nonempty custom metric factory");
}


class DefinitionStagedTable final : public c::StagedTable {
    struct GCArgs {};
    friend struct c::NodeFactory<DefinitionStagedTable>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    DefinitionStagedTable(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : StagedTable(access) {}
    std::string name() const override { return "staged"; }
    c::PlanSchema schema() const override { return {}; }
    std::set<c::TableCapability> capabilities() const override { return {}; }
    void commit_staged_changes() const override { ++commits; }
    void abort_staged_changes() const override { ++aborts; }
    mutable int commits = 0, aborts = 0;
};
class DefinitionStagingCatalog final : public c::CatalogPlugin, public c::StagingTableCatalog {
    using Fields = c::PlanningFields<cppgc::Member<const c::StagedTable>, cppgc::Member<const c::TransformArray>, cppgc::Member<const c::connector::CustomMetric>>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<DefinitionStagingCatalog>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Borrow<c::StagedTable> table, c::TransformArray::Ptr partitions) {
        return {Fields(std::make_tuple(access.member(table), access.member(partitions), cppgc::Member<const c::connector::CustomMetric>{}))};
    }
public:
    DefinitionStagingCatalog(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : CatalogPlugin(access), fields_(std::move(args.fields)) {}
    void initialize(std::string, c::CaseInsensitiveStringMap) const override { ++catalog_calls; }
    std::string name() const override { return "staging"; }
    std::vector<std::shared_ptr<const c::Identifier>> list_tables(const std::vector<std::string> &) const override { ++catalog_calls; return {}; }
    TablePtr load_table(const c::Identifier &) const override { ++catalog_calls; return {}; }
    TablePtr alter_table(const c::Identifier &, const std::vector<c::TableChange::Ptr> &) const override { ++catalog_calls; return {}; }
    bool drop_table(const c::Identifier &) const override { ++catalog_calls; return false; }
    void rename_table(const c::Identifier &, const c::Identifier &) const override { ++catalog_calls; }
    using StagingTableCatalog::stage_create;
    using StagingTableCatalog::stage_replace;
    using StagingTableCatalog::stage_create_or_replace;
    StagedPtr stage_create(const c::Identifier &id, const c::PlanSchema &schema, c::TransformArray::Ptr partitions, const Properties &properties) const override {
        ++creates; return receive(id, schema, partitions, properties);
    }
    StagedPtr stage_replace(const c::Identifier &id, const c::PlanSchema &schema, c::TransformArray::Ptr partitions, const Properties &properties) const override {
        ++replaces; return receive(id, schema, partitions, properties);
    }
    StagedPtr stage_create_or_replace(const c::Identifier &id, const c::PlanSchema &schema, c::TransformArray::Ptr partitions, const Properties &properties) const override {
        ++upserts; return receive(id, schema, partitions, properties);
    }
    std::vector<Borrow<c::connector::CustomMetric>> supported_custom_metrics() const override {
        ++metric_reads; auto metric = c::CurrentAccess::get().local(fields_.get<2>());
        return metric ? std::vector<Borrow<c::connector::CustomMetric>>{metric} : StagingTableCatalog::supported_custom_metrics();
    }
    void set_metric(Borrow<c::connector::CustomMetric> metric) const { fields_.get<2>() = c::CurrentAccess::get().member(metric); }
    void Trace(cppgc::Visitor *visitor) const override { CatalogPlugin::Trace(visitor); StagingTableCatalog::Trace(visitor); fields_.Trace(visitor); }
    mutable int catalog_calls = 0, creates = 0, replaces = 0, upserts = 0, metric_reads = 0;
private:
    StagedPtr receive(const c::Identifier &id, const c::PlanSchema &schema, c::TransformArray::Ptr partitions, const Properties &properties) const {
        auto access = c::CurrentAccess::get();
        check(id.name() == "T" && schema.fields.size() == 1 && schema.fields[0].name == "a" && !schema.fields[0].nullable &&
            schema.fields[0].data_type == d::LogicalType::INTEGER && partitions == access.local(fields_.get<1>()) && properties.at("tag") == "yes",
            "Column[] staging default converts schema and forwards original Transform[] identity/properties/identifier");
        return access.local(fields_.get<0>());
    }
    mutable Fields fields_;
};
void atomic_replace_table_definition(Borrow<Session> session) {
    using Atomic = e::datasources::v2::AtomicReplaceTableExec;
    using Replace = e::datasources::v2::ReplaceTableExec;
    static_assert(std::is_base_of_v<e::datasources::v2::LeafV2CommandExec, Atomic> && !std::is_base_of_v<Replace, Atomic>);
    static_assert(std::is_base_of_v<c::TableCatalog, c::StagingTableCatalog> && std::is_base_of_v<c::Table, c::StagedTable>);
    auto access = c::CurrentAccess::get();
    auto column = c::Column::create(access, "a", c::AnnotatedType(d::LogicalType::INTEGER), false);
    auto columns = make<c::ColumnArray>(c::ColumnArray::Values{column});
    auto ref = make<c::connector::FieldReference>(std::vector<std::string>{"a"});
    auto transform = make<c::connector::ApplyTransform>("identity", c::connector::Expression::Children{ref});
    auto transforms = make<c::TransformArray>(c::TransformArray::Values{transform, {}, transform});
    auto transform_copy = transforms->clone();
    check(transforms->length() == 3 && transforms->apply(0) == transform && !transforms->apply(1) && transform_copy != transforms && transform_copy->apply(2) == transform,
        "Transform[] is an actual managed mutable metadata array with identity, duplicates and null slots");
    transforms->update(1, transform);
    check(!transform_copy->apply(1) && transforms->apply(1) == transform, "cloned array retains independent slots");
    auto staged = make<DefinitionStagedTable>();
    check(staged->report_driver_metrics().empty() && staged->commits == 0 && staged->aborts == 0, "StagedTable source default report is empty without invented commit-state validation");
    auto catalog = make<DefinitionStagingCatalog>(staged, transforms);
    auto capability = access.cast<const c::StagingTableCatalog>(catalog);
    auto table_catalog = access.cast<const c::TableCatalog>(catalog);
    auto id = c::Identifier::of({"nested", ""}, "T");
    const c::TableCatalog::Properties properties{{"tag", "yes"}};
    check(capability->stage_create(*id, columns, transforms, properties) == staged &&
        capability->stage_replace(*id, columns, transforms, properties) == staged &&
        capability->stage_create_or_replace(*id, columns, transforms, properties) == staged &&
        catalog->creates == 1 && catalog->replaces == 1 && catalog->upserts == 1, "all three Column[] defaults delegate virtually to their StructType overload");
    rejects<std::logic_error>([&] { capability->c::StagingTableCatalog::stage_create(*id, c::PlanSchema{}, transforms, properties); });
    rejects<std::logic_error>([&] { capability->c::StagingTableCatalog::stage_replace(*id, c::PlanSchema{}, transforms, properties); });
    rejects<std::logic_error>([&] { capability->c::StagingTableCatalog::stage_create_or_replace(*id, c::PlanSchema{}, transforms, properties); });
    auto old_table = make<DefinitionTable>("old");
    auto invalidate = make<DefinitionInvalidateTableCache>(table_catalog, old_table, id);
    auto spec = make<c::TableSpec>(c::TableSpec::Properties{{"kept", "yes"}}, std::optional<std::string>("parquet"), c::TableSpec::Properties{},
        std::optional<std::string>{}, std::optional<std::string>{}, std::optional<std::string>{}, c::SerdeInfo::Ptr{}, false);
    c::CurrentUserContext::Scope alice(std::string("pg_alice"));
    Atomic::Partitioning partitioning{transform, transform};
    auto context_before = session->spark_context_calls; auto metrics_before = catalog->metric_reads;
    auto plan = make<Atomic>(session, capability, id, columns, partitioning, spec, false, invalidate);
    check(plan->catalog() == capability && plan->identifier()->equals(*id) && plan->columns() == columns && plan->partitioning() == partitioning &&
        plan->table_spec() == spec && !plan->or_create() && plan->invalidate_cache() == invalidate && plan->session() == session &&
        plan->table_properties().at("owner") == "pg_alice" && plan->table_properties().at("provider") == "parquet" &&
        plan->metrics().empty() && session->spark_context_calls == context_before + 1 && catalog->metric_reads == metrics_before + 1,
        "AtomicReplace retains seven typed source fields and eagerly derives properties then commitMetrics, including actual SparkContext even for empty metrics");
    check(plan->children().empty() && plan->output().empty() && plan->produced_attributes().empty() && plan->references().empty() && plan->expressions().empty() &&
        plan->output_ordering().empty() && bool(cast<c::UnknownPartitioning>(plan->output_partitioning())), "atomic leaf has no fabricated query child or output attributes");
    auto or_create = make<Atomic>(session, capability, id, columns, partitioning, spec, true, invalidate);
    check(!or_create->fast_equals(*plan) && !make<Atomic>(session, capability, id, columns->clone(), partitioning, spec, false, invalidate)->fast_equals(*plan) &&
        !make<Atomic>(session, capability, c::Identifier::of({}, "Other"), columns, partitioning, spec, false, invalidate)->fast_equals(*plan), "flag, Column[] identity and identifier value are independent keys");
    {
        c::CurrentUserContext::Scope bob(std::string("pg_bob"));
        auto copied = cast<Atomic>(plan->clone());
        check(copied && copied->fast_equals(*plan) && copied->hash_code() == plan->hash_code() && copied->columns() == columns && copied->session() == session &&
            copied->table_properties().at("owner") == "pg_bob" && plan->table_properties().at("owner") == "pg_alice", "copy retains seven fields and Session, recomputes eager owner/metrics outside case key");
    }
    auto other_catalog = make<DefinitionStagingCatalog>(staged, transforms);
    auto other_callback = make<DefinitionInvalidateTableCache>(table_catalog, old_table, id);
    auto other_spec = make<c::TableSpec>(c::TableSpec::Properties{{"kept", "other"}}, std::optional<std::string>("parquet"), c::TableSpec::Properties{},
        std::optional<std::string>{}, std::optional<std::string>{}, std::optional<std::string>{}, c::SerdeInfo::Ptr{}, false);
    check(!make<Atomic>(session, access.cast<const c::StagingTableCatalog>(other_catalog), id, columns, partitioning, spec, false, invalidate)->fast_equals(*plan) &&
        !make<Atomic>(session, capability, id, columns, Atomic::Partitioning{transform}, spec, false, invalidate)->fast_equals(*plan) &&
        !make<Atomic>(session, capability, id, columns, partitioning, other_spec, false, invalidate)->fast_equals(*plan) &&
        !make<Atomic>(session, capability, id, columns, partitioning, spec, false, other_callback)->fast_equals(*plan),
        "catalog/callback reference identities and partition/TableSpec values complete the seven independent keys");
    auto nonatomic = make<Replace>(session, table_catalog, id, columns, partitioning, spec, false, invalidate);
    check(!nonatomic->fast_equals(*plan) && !plan->fast_equals(*nonatomic), "AtomicReplace is a distinct source node, never a wrapper alias of non-atomic drop/create");
    auto nullable_stage = make<DefinitionStagingCatalog>(Borrow<c::StagedTable>{}, transforms);
    check(!nullable_stage->stage_create(*id, columns, transforms, properties), "source staging overloads permit a null returned staged table without fabricated metadata");
    size_t visits = 0;
    auto unchanged = plan->map_expressions([&](const c::Expression::Ptr &value) { ++visits; return value; });
    check(visits == 0 && unchanged->fast_equals(*plan), "catalog/columns/partition transforms remain metadata rather than expression rewrite inputs");
    auto before_creates = catalog->creates, before_replaces = catalog->replaces, before_upserts = catalog->upserts;
    for (auto candidate : std::vector<e::SparkPlan::Ptr>{plan, or_create}) {
        bool mock = false;
        try { candidate->execute_collect(); } catch (const std::logic_error &error) { mock = std::string(error.what()) == "AtomicReplaceTableExec execution is not implemented (definition-only translation)"; }
        check(mock && catalog->catalog_calls == 0 && catalog->creates == before_creates && catalog->replaces == before_replaces && catalog->upserts == before_upserts &&
            invalidate->calls == 0 && staged->commits == 0 && staged->aborts == 0, "both branches reject before table lookup/invalidation/stage/commit/abort instead of fabricating atomic publication");
    }
    auto custom = make<DefinitionCustomMetric>(); catalog->set_metric(custom);
    context_before = session->spark_context_calls; metrics_before = catalog->metric_reads;
    check(plan->metrics().empty() && catalog->metric_reads == metrics_before, "metrics val does not reread changed catalog declarations");
    bool metric_mock = false;
    try { plan->clone(); } catch (const std::logic_error &error) { metric_mock = std::string(error.what()).find("SQLMetrics.createV2CustomMetric is not implemented") != std::string::npos; }
    check(metric_mock && session->spark_context_calls == context_before + 1 && catalog->metric_reads == metrics_before + 1 && custom->name_calls == 1,
        "copy recaptures real metrics and explicitly rejects unsupported custom factory");
    catalog->set_metric({}); metrics_before = catalog->metric_reads; session->fail_context = true;
    rejects<std::runtime_error>([&] { make<Atomic>(session, capability, id, columns, partitioning, spec, false, invalidate); });
    session->fail_context = false;
    check(catalog->metric_reads == metrics_before, "source argument order acquires SparkContext before catalog metrics, including on context failure");
    check(make<Atomic>(session, capability, id, columns, partitioning, spec, false, invalidate)->metrics().empty(), "failed constructor does not poison later complete construction");
}


class CreateAsSelectBaseProbe final : public e::datasources::v2::V2CreateTableAsSelectBaseExec {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; PreparedSession session; };
    friend struct c::NodeFactory<CreateAsSelectBaseProbe>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, e::QueryExecutionSession::Ptr session) { return {capture_origin(), prepare_children(access, {}), prepare_session(access, session)}; }
public:
    CreateAsSelectBaseProbe(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : V2CreateTableAsSelectBaseExec(access, std::move(args.children), std::move(args.origin), args.session) {}
    using V2CreateTableAsSelectBaseExec::get_v2_columns;
    using V2CreateTableAsSelectBaseExec::write_to_table;
    std::string node_name() const override { return "CreateAsSelectBaseProbe"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override { check(children.empty(), "probe leaf"); return make<CreateAsSelectBaseProbe>(session()); }
    Ptr copy_with_expressions(Expressions expressions) const override { check(expressions.empty(), "probe expressions"); return copy_with_children({}); }
    bool same_parameters(const e::SparkPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    e::CollectedPlanResult::Ptr run() const override { throw std::logic_error("unused probe run"); }
};
void create_table_as_select_definition(Borrow<Session> session) {
    using Create = e::datasources::v2::CreateTableAsSelectExec;
    using Base = e::datasources::v2::V2CreateTableAsSelectBaseExec;
    static_assert(std::is_base_of_v<Base, Create> && std::is_base_of_v<e::datasources::v2::LeafV2CommandExec, Base>);
    auto access = c::CurrentAccess::get();
    auto catalog = make<DefinitionTableCatalog>("ctas"); auto capability = access.cast<const c::TableCatalog>(catalog);
    auto id = c::Identifier::of({"Mixed", ""}, "T");
    auto logical = make<c::LocalRelation>(e::SparkPlan::Attributes{make<c::AttributeReference>("q", d::LogicalType::INTEGER)});
    auto ref = make<c::connector::FieldReference>(std::vector<std::string>{"q"});
    auto partition = make<c::connector::ApplyTransform>("identity", c::connector::Expression::Children{ref});
    Create::Partitioning parts{partition, partition};
    auto spec = make<c::TableSpec>(c::TableSpec::Properties{{"kept", "yes"}}, std::optional<std::string>("parquet"),
        c::TableSpec::Properties{{"same", "table-option"}}, std::optional<std::string>{}, std::optional<std::string>{}, std::optional<std::string>{}, c::SerdeInfo::Ptr{}, false);
    c::TableSpec::Properties options{{"same", "write-option"}, {"", ""}};
    c::CurrentUserContext::Scope alice(std::string("pg_alice"));
    auto context_before = session->spark_context_calls;
    auto plan = make<Create>(session, capability, id, parts, logical, spec, options, false);
    check(plan->catalog() == capability && plan->ident()->equals(*id) && plan->partitioning() == parts && plan->query() == logical && plan->table_spec() == spec &&
        plan->write_options() == options && !plan->if_not_exists() && plan->session() == session && plan->properties().at("owner") == "pg_alice" &&
        plan->properties().at("option.same") == "table-option" && plan->write_options().at("same") == "write-option" && session->spark_context_calls == context_before,
        "CreateTableAsSelect retains seven fields, separate write options and eager table properties; non-atomic node adds no context/metric eager calls");
    check(plan->children().empty() && plan->inner_children().empty() && plan->expressions().empty() && plan->output().empty() && plan->produced_attributes().empty() &&
        plan->references().empty() && plan->metrics().empty() && plan->output_ordering().empty() && bool(cast<c::UnknownPartitioning>(plan->output_partitioning())),
        "logical query remains an opaque case field of a physical leaf, with empty source output and conservative defaults");
    auto empty_query = make<c::LocalRelation>(e::SparkPlan::Attributes{});
    auto other_spec = make<c::TableSpec>(c::TableSpec::Properties{}, std::optional<std::string>("parquet"), c::TableSpec::Properties{},
        std::optional<std::string>{}, std::optional<std::string>{}, std::optional<std::string>{}, c::SerdeInfo::Ptr{}, false);
    check(!make<Create>(session, access.cast<const c::TableCatalog>(make<DefinitionTableCatalog>("ctas")), id, parts, logical, spec, options, false)->fast_equals(*plan) &&
        !make<Create>(session, capability, c::Identifier::of({}, "T"), parts, logical, spec, options, false)->fast_equals(*plan) &&
        !make<Create>(session, capability, id, Create::Partitioning{partition}, logical, spec, options, false)->fast_equals(*plan) &&
        !make<Create>(session, capability, id, parts, empty_query, spec, options, false)->fast_equals(*plan) &&
        !make<Create>(session, capability, id, parts, logical, other_spec, options, false)->fast_equals(*plan) &&
        !make<Create>(session, capability, id, parts, logical, spec, c::TableSpec::Properties{}, false)->fast_equals(*plan), "catalog/identifier/partitions/query/TableSpec/writeOptions form independent source keys");
    auto if_exists = make<Create>(session, capability, id, parts, logical, spec, options, true);
    check(!if_exists->fast_equals(*plan), "ifNotExists is the seventh key, not a constructor-time catalog lookup");
    {
        c::CurrentUserContext::Scope bob(std::string("pg_bob")); auto copy = cast<Create>(plan->clone());
        check(copy && copy->fast_equals(*plan) && copy->hash_code() == plan->hash_code() && copy->session() == session && copy->query() == logical &&
            copy->partitioning() == parts && copy->write_options() == options && copy->properties().at("owner") == "pg_bob" && plan->properties().at("owner") == "pg_alice",
            "clone retains seven raw fields and actual Session while recomputing eager owner outside the case key");
    }
    size_t visits = 0; auto changed = cast<Create>(plan->map_expressions([&](const c::Expression::Ptr &value) { ++visits; return value; }));
    check(changed && visits == 0 && changed->query() == logical, "metadata traversal does not rewrite logical query expressions as physical fields");
    auto probe = make<CreateAsSelectBaseProbe>(session);
    for (bool nullable : {false, true}) rejects<std::logic_error>([&] { probe->get_v2_columns(c::PlanSchema{}, nullable); });
    for (bool overwrite : {false, true}) rejects<std::logic_error>([&] { probe->write_to_table(capability, {}, options, id, logical, overwrite); });
    for (auto candidate : std::vector<e::SparkPlan::Ptr>{plan, if_exists}) {
        bool mock = false;
        try { candidate->execute_collect(); } catch (const std::logic_error &error) { mock = std::string(error.what()) == "CreateTableAsSelectExec execution is not implemented (definition-only translation)"; }
        check(mock && catalog->calls == 0 && session->execute_plan_calls == 0 && session->spark_context_calls == context_before,
            "run/helpers do not look up/create/load/drop tables, execute logical writes, fetch context or fake empty success under either flag");
    }
}


void atomic_create_table_as_select_definition(Borrow<Session> session) {
    using Atomic = e::datasources::v2::AtomicCreateTableAsSelectExec;
    using Plain = e::datasources::v2::CreateTableAsSelectExec;
    static_assert(std::is_same_v<c::Table::Ptr, Borrow<c::Table>>);
    static_assert(std::is_base_of_v<e::datasources::v2::V2CreateTableAsSelectBaseExec, Atomic> && !std::is_base_of_v<Plain, Atomic>);
    static_assert(std::is_same_v<decltype(std::declval<const Atomic &>().catalog()), Borrow<c::StagingTableCatalog>>);
    auto access = c::CurrentAccess::get();
    auto staged = make<DefinitionStagedTable>();
    auto array = make<c::TransformArray>(c::TransformArray::Values{});
    auto catalog = make<DefinitionStagingCatalog>(staged, array); auto capability = access.cast<const c::StagingTableCatalog>(catalog);
    auto id = c::Identifier::of({"Mixed", ""}, "T");
    auto query = make<c::LocalRelation>(e::SparkPlan::Attributes{make<c::AttributeReference>("q", d::LogicalType::INTEGER)});
    auto reference = make<c::connector::FieldReference>(std::vector<std::string>{"q"});
    auto transform = make<c::connector::ApplyTransform>("identity", c::connector::Expression::Children{reference});
    Atomic::Partitioning parts{transform, transform};
    auto spec = make<c::TableSpec>(c::TableSpec::Properties{{"kept", "yes"}}, std::optional<std::string>("parquet"), c::TableSpec::Properties{{"k", "table"}},
        std::optional<std::string>{}, std::optional<std::string>{}, std::optional<std::string>{}, c::SerdeInfo::Ptr{}, false);
    c::TableSpec::Properties options{{"k", "write"}, {"", ""}};
    c::CurrentUserContext::Scope alice(std::string("pg_alice"));
    auto contexts = session->spark_context_calls, declarations = catalog->metric_reads;
    auto plan = make<Atomic>(session, capability, id, parts, query, spec, options, false);
    check(plan->catalog() == capability && plan->ident()->equals(*id) && plan->partitioning() == parts && plan->query() == query && plan->table_spec() == spec &&
        plan->write_options() == options && !plan->if_not_exists() && plan->session() == session && plan->properties().at("owner") == "pg_alice" &&
        plan->properties().at("option.k") == "table" && plan->write_options().at("k") == "write" && plan->metrics().empty() &&
        session->spark_context_calls == contexts + 1 && catalog->metric_reads == declarations + 1,
        "AtomicCTAS retains seven fields and independent options; properties precede actual Context and eager catalog commit metrics even when empty");
    check(plan->children().empty() && plan->inner_children().empty() && plan->expressions().empty() && plan->output().empty() && plan->references().empty() &&
        plan->produced_attributes().empty() && plan->output_ordering().empty() && bool(cast<c::UnknownPartitioning>(plan->output_partitioning())),
        "AtomicCTAS logical query remains a nonphysical source field on a leaf with conservative defaults");
    auto plain = make<Plain>(session, access.cast<const c::TableCatalog>(catalog), id, parts, query, spec, options, false);
    check(!plain->fast_equals(*plan) && !plan->fast_equals(*plain), "atomic CTAS has its own source type rather than inheriting the ordinary node");
    auto other_catalog = make<DefinitionStagingCatalog>(staged, array);
    auto other_spec = make<c::TableSpec>(c::TableSpec::Properties{}, std::optional<std::string>("parquet"), c::TableSpec::Properties{},
        std::optional<std::string>{}, std::optional<std::string>{}, std::optional<std::string>{}, c::SerdeInfo::Ptr{}, false);
    check(!make<Atomic>(session, access.cast<const c::StagingTableCatalog>(other_catalog), id, parts, query, spec, options, false)->fast_equals(*plan) &&
        !make<Atomic>(session, capability, c::Identifier::of({}, "Other"), parts, query, spec, options, false)->fast_equals(*plan) &&
        !make<Atomic>(session, capability, id, Atomic::Partitioning{transform}, query, spec, options, false)->fast_equals(*plan) &&
        !make<Atomic>(session, capability, id, parts, make<c::LocalRelation>(e::SparkPlan::Attributes{}), spec, options, false)->fast_equals(*plan) &&
        !make<Atomic>(session, capability, id, parts, query, other_spec, options, false)->fast_equals(*plan) &&
        !make<Atomic>(session, capability, id, parts, query, spec, c::TableSpec::Properties{}, false)->fast_equals(*plan), "first six source fields independently affect structural identity");
    auto if_not_exists = make<Atomic>(session, capability, id, parts, query, spec, options, true);
    check(!if_not_exists->fast_equals(*plan), "ifNotExists is the seventh independent source key");
    {
        c::CurrentUserContext::Scope bob(std::string("pg_bob")); contexts = session->spark_context_calls; declarations = catalog->metric_reads;
        auto copy = cast<Atomic>(plan->clone());
        check(copy && copy->fast_equals(*plan) && copy->hash_code() == plan->hash_code() && copy->query() == query && copy->session() == session &&
            copy->properties().at("owner") == "pg_bob" && plan->properties().at("owner") == "pg_alice" &&
            session->spark_context_calls == contexts + 1 && catalog->metric_reads == declarations + 1, "copy preserves seven keys but recaptures owner and real context/catalog declarations");
    }
    size_t visits = 0; auto rewritten = cast<Atomic>(plan->map_expressions([&](const c::Expression::Ptr &value) { ++visits; return value; }));
    check(rewritten && visits == 0 && rewritten->query() == query, "metadata traversal does not rewrite the logical query");
    for (auto candidate : std::vector<e::SparkPlan::Ptr>{plan, if_not_exists}) {
        bool mock = false;
        try { candidate->execute_collect(); } catch (const std::logic_error &error) { mock = std::string(error.what()) == "AtomicCreateTableAsSelectExec execution is not implemented (definition-only translation)"; }
        check(mock && catalog->catalog_calls == 0 && catalog->creates == 0 && catalog->replaces == 0 && catalog->upserts == 0 &&
            staged->commits == 0 && staged->aborts == 0 && session->execute_plan_calls == 0, "both flags reject before lookup/stage/create/write/commit/abort and do not fabricate atomic publication");
    }
    auto custom = make<DefinitionCustomMetric>(); catalog->set_metric(custom); declarations = catalog->metric_reads;
    check(plan->metrics().empty() && catalog->metric_reads == declarations, "eager metric snapshot does not reread catalog mutations");
    bool metric_mock = false;
    try { plan->clone(); } catch (const std::logic_error &error) { metric_mock = std::string(error.what()).find("SQLMetrics.createV2CustomMetric is not implemented") != std::string::npos; }
    check(metric_mock && catalog->metric_reads == declarations + 1 && custom->name_calls == 1, "clone reads actual changed declarations and rejects nonempty custom factory explicitly");
    catalog->set_metric({}); declarations = catalog->metric_reads; session->fail_context = true;
    rejects<std::runtime_error>([&] { make<Atomic>(session, capability, id, parts, query, spec, options, false); });
    session->fail_context = false;
    check(catalog->metric_reads == declarations && make<Atomic>(session, capability, id, parts, query, spec, options, false)->metrics().empty(),
        "context failure precedes catalog read and cannot poison later construction");
}


void replace_table_as_select_definition(Borrow<Session> session) {
    using Replace = e::datasources::v2::ReplaceTableAsSelectExec;
    using Create = e::datasources::v2::CreateTableAsSelectExec;
    static_assert(std::is_base_of_v<e::datasources::v2::V2CreateTableAsSelectBaseExec, Replace> && !std::is_base_of_v<Create, Replace>);
    auto access = c::CurrentAccess::get();
    auto catalog = make<DefinitionTableCatalog>("rtas"); auto capability = access.cast<const c::TableCatalog>(catalog);
    auto id = c::Identifier::of({"Mixed", ""}, "T");
    auto old_table = make<DefinitionTable>("old");
    auto invalidate = make<DefinitionInvalidateTableCache>(capability, old_table, id);
    auto query = make<c::LocalRelation>(e::SparkPlan::Attributes{make<c::AttributeReference>("q", d::LogicalType::INTEGER)});
    auto reference = make<c::connector::FieldReference>(std::vector<std::string>{"q"});
    auto transform = make<c::connector::ApplyTransform>("identity", c::connector::Expression::Children{reference});
    Replace::Partitioning parts{transform, transform};
    auto spec = make<c::TableSpec>(c::TableSpec::Properties{{"kept", "yes"}}, std::optional<std::string>("parquet"), c::TableSpec::Properties{{"k", "table"}},
        std::optional<std::string>{}, std::optional<std::string>{}, std::optional<std::string>{}, c::SerdeInfo::Ptr{}, false);
    c::TableSpec::Properties options{{"k", "write"}, {"", ""}};
    c::CurrentUserContext::Scope alice(std::string("pg_alice")); auto contexts = session->spark_context_calls;
    auto plan = make<Replace>(session, capability, id, parts, query, spec, options, false, invalidate);
    check(plan->catalog() == capability && plan->ident()->equals(*id) && plan->partitioning() == parts && plan->query() == query && plan->table_spec() == spec &&
        plan->write_options() == options && !plan->or_create() && plan->invalidate_cache() == invalidate && plan->session() == session &&
        plan->properties().at("owner") == "pg_alice" && plan->properties().at("option.k") == "table" && plan->write_options().at("k") == "write" &&
        session->spark_context_calls == contexts, "RTAS keeps eight source fields and typed invalidation callback, derives properties without eager context/metrics");
    check(plan->children().empty() && plan->inner_children().empty() && plan->expressions().empty() && plan->output().empty() && plan->references().empty() &&
        plan->produced_attributes().empty() && plan->metrics().empty() && plan->output_ordering().empty() && bool(cast<c::UnknownPartitioning>(plan->output_partitioning())),
        "RTAS remains a physical leaf with a raw logical query field and conservative defaults");
    auto create = make<Create>(session, capability, id, parts, query, spec, options, false);
    check(!create->fast_equals(*plan) && !plan->fast_equals(*create), "RTAS retains independent source type despite common seven field domains");
    auto other_callback = make<DefinitionInvalidateTableCache>(capability, old_table, id);
    auto other_spec = make<c::TableSpec>(c::TableSpec::Properties{}, std::optional<std::string>("parquet"), c::TableSpec::Properties{},
        std::optional<std::string>{}, std::optional<std::string>{}, std::optional<std::string>{}, c::SerdeInfo::Ptr{}, false);
    check(!make<Replace>(session, access.cast<const c::TableCatalog>(make<DefinitionTableCatalog>("rtas")), id, parts, query, spec, options, false, invalidate)->fast_equals(*plan) &&
        !make<Replace>(session, capability, c::Identifier::of({}, "Other"), parts, query, spec, options, false, invalidate)->fast_equals(*plan) &&
        !make<Replace>(session, capability, id, Replace::Partitioning{transform}, query, spec, options, false, invalidate)->fast_equals(*plan) &&
        !make<Replace>(session, capability, id, parts, make<c::LocalRelation>(e::SparkPlan::Attributes{}), spec, options, false, invalidate)->fast_equals(*plan) &&
        !make<Replace>(session, capability, id, parts, query, other_spec, options, false, invalidate)->fast_equals(*plan) &&
        !make<Replace>(session, capability, id, parts, query, spec, c::TableSpec::Properties{}, false, invalidate)->fast_equals(*plan) &&
        !make<Replace>(session, capability, id, parts, query, spec, options, false, other_callback)->fast_equals(*plan), "seven independent keys include callback identity distinct from its captures");
    auto or_create = make<Replace>(session, capability, id, parts, query, spec, options, true, invalidate);
    check(!or_create->fast_equals(*plan), "orCreate is the eighth source key, not CTAS ifNotExists");
    {
        c::CurrentUserContext::Scope bob(std::string("pg_bob")); auto copy = cast<Replace>(plan->clone());
        check(copy && copy->fast_equals(*plan) && copy->hash_code() == plan->hash_code() && copy->query() == query && copy->invalidate_cache() == invalidate &&
            copy->write_options() == options && copy->session() == session && copy->properties().at("owner") == "pg_bob" && plan->properties().at("owner") == "pg_alice",
            "copy preserves eight raw fields and Session while recomputing only eager properties outside source key");
    }
    size_t visits = 0; auto rewritten = cast<Replace>(plan->map_expressions([&](const c::Expression::Ptr &value) { ++visits; return value; }));
    check(rewritten && visits == 0 && rewritten->query() == query && rewritten->invalidate_cache() == invalidate, "metadata rewrite leaves LP and callback opaque");
    for (auto candidate : std::vector<e::SparkPlan::Ptr>{plan, or_create}) {
        bool mock = false;
        try { candidate->execute_collect(); } catch (const std::logic_error &error) { mock = std::string(error.what()) == "ReplaceTableAsSelectExec execution is not implemented (definition-only translation)"; }
        check(mock && catalog->calls == 0 && invalidate->calls == 0 && old_table->schema_reads == 0 && old_table->property_reads == 0 &&
            session->execute_plan_calls == 0 && session->spark_context_calls == contexts,
            "both flags reject before lookup/invalidate/drop/create/write or failure cleanup; no atomicity or recovery is fabricated");
    }
}

void atomic_replace_table_as_select_definition(Borrow<Session> session) {
    using Atomic = e::datasources::v2::AtomicReplaceTableAsSelectExec;
    using Plain = e::datasources::v2::ReplaceTableAsSelectExec;
    static_assert(std::is_base_of_v<e::datasources::v2::V2CreateTableAsSelectBaseExec, Atomic> && !std::is_base_of_v<Plain, Atomic>);
    static_assert(std::is_same_v<decltype(std::declval<const Atomic &>().catalog()), Borrow<c::StagingTableCatalog>>);
    auto access = c::CurrentAccess::get();
    auto staged = make<DefinitionStagedTable>();
    auto array = make<c::TransformArray>(c::TransformArray::Values{});
    auto catalog = make<DefinitionStagingCatalog>(staged, array); auto capability = access.cast<const c::StagingTableCatalog>(catalog);
    auto id = c::Identifier::of({"Mixed", ""}, "T");
    auto old_table = make<DefinitionTable>("old");
    auto invalidate = make<DefinitionInvalidateTableCache>(access.cast<const c::TableCatalog>(catalog), old_table, id);
    auto query = make<c::LocalRelation>(e::SparkPlan::Attributes{make<c::AttributeReference>("q", d::LogicalType::INTEGER)});
    auto reference = make<c::connector::FieldReference>(std::vector<std::string>{"q"});
    auto transform = make<c::connector::ApplyTransform>("identity", c::connector::Expression::Children{reference});
    Atomic::Partitioning parts{transform, transform};
    auto spec = make<c::TableSpec>(c::TableSpec::Properties{{"kept", "yes"}}, std::optional<std::string>("parquet"), c::TableSpec::Properties{{"k", "table"}},
        std::optional<std::string>{}, std::optional<std::string>{}, std::optional<std::string>{}, c::SerdeInfo::Ptr{}, false);
    c::TableSpec::Properties options{{"k", "write"}, {"", ""}};
    c::CurrentUserContext::Scope alice(std::string("pg_alice"));
    auto contexts = session->spark_context_calls, declarations = catalog->metric_reads;
    auto plan = make<Atomic>(session, capability, id, parts, query, spec, options, false, invalidate);
    check(plan->catalog() == capability && plan->ident()->equals(*id) && plan->partitioning() == parts && plan->query() == query && plan->table_spec() == spec &&
        plan->write_options() == options && !plan->or_create() && plan->invalidate_cache() == invalidate && plan->session() == session && plan->properties().at("owner") == "pg_alice" &&
        plan->properties().at("option.k") == "table" && plan->write_options().at("k") == "write" && plan->metrics().empty() &&
        session->spark_context_calls == contexts + 1 && catalog->metric_reads == declarations + 1,
        "AtomicRTAS retains eight fields and independent options; properties precede actual Context and eager catalog commit metrics even when empty");
    check(plan->children().empty() && plan->inner_children().empty() && plan->expressions().empty() && plan->output().empty() && plan->references().empty() &&
        plan->produced_attributes().empty() && plan->output_ordering().empty() && bool(cast<c::UnknownPartitioning>(plan->output_partitioning())),
        "AtomicRTAS logical query remains a nonphysical source field on a leaf with conservative defaults");
    auto plain = make<Plain>(session, access.cast<const c::TableCatalog>(catalog), id, parts, query, spec, options, false, invalidate);
    check(!plain->fast_equals(*plan) && !plan->fast_equals(*plain), "atomic RTAS has its own source type rather than inheriting the ordinary node");
    auto other_catalog = make<DefinitionStagingCatalog>(staged, array);
    auto other_spec = make<c::TableSpec>(c::TableSpec::Properties{}, std::optional<std::string>("parquet"), c::TableSpec::Properties{},
        std::optional<std::string>{}, std::optional<std::string>{}, std::optional<std::string>{}, c::SerdeInfo::Ptr{}, false);
    check(!make<Atomic>(session, access.cast<const c::StagingTableCatalog>(other_catalog), id, parts, query, spec, options, false, invalidate)->fast_equals(*plan) &&
        !make<Atomic>(session, capability, c::Identifier::of({}, "Other"), parts, query, spec, options, false, invalidate)->fast_equals(*plan) &&
        !make<Atomic>(session, capability, id, Atomic::Partitioning{transform}, query, spec, options, false, invalidate)->fast_equals(*plan) &&
        !make<Atomic>(session, capability, id, parts, make<c::LocalRelation>(e::SparkPlan::Attributes{}), spec, options, false, invalidate)->fast_equals(*plan) &&
        !make<Atomic>(session, capability, id, parts, query, other_spec, options, false, invalidate)->fast_equals(*plan) &&
        !make<Atomic>(session, capability, id, parts, query, spec, c::TableSpec::Properties{}, false, invalidate)->fast_equals(*plan), "first six source fields independently affect structural identity");
    auto other_callback = make<DefinitionInvalidateTableCache>(access.cast<const c::TableCatalog>(catalog), old_table, id);
    check(!make<Atomic>(session, capability, id, parts, query, spec, options, false, other_callback)->fast_equals(*plan), "callback identity is the eighth source field independently of its captured values");
    auto or_create = make<Atomic>(session, capability, id, parts, query, spec, options, true, invalidate);
    check(!or_create->fast_equals(*plan), "orCreate retains its independent source identity");
    {
        c::CurrentUserContext::Scope bob(std::string("pg_bob")); contexts = session->spark_context_calls; declarations = catalog->metric_reads;
        auto copy = cast<Atomic>(plan->clone());
        check(copy && copy->fast_equals(*plan) && copy->hash_code() == plan->hash_code() && copy->query() == query && copy->invalidate_cache() == invalidate && copy->session() == session &&
            copy->properties().at("owner") == "pg_bob" && plan->properties().at("owner") == "pg_alice" &&
            session->spark_context_calls == contexts + 1 && catalog->metric_reads == declarations + 1, "copy preserves eight keys but recaptures owner and real context/catalog declarations");
    }
    size_t visits = 0; auto rewritten = cast<Atomic>(plan->map_expressions([&](const c::Expression::Ptr &value) { ++visits; return value; }));
    check(rewritten && visits == 0 && rewritten->query() == query && rewritten->invalidate_cache() == invalidate, "metadata traversal does not rewrite the logical query");
    for (auto candidate : std::vector<e::SparkPlan::Ptr>{plan, or_create}) {
        bool mock = false;
        try { candidate->execute_collect(); } catch (const std::logic_error &error) { mock = std::string(error.what()) == "AtomicReplaceTableAsSelectExec execution is not implemented (definition-only translation)"; }
        check(mock && catalog->catalog_calls == 0 && catalog->creates == 0 && catalog->replaces == 0 && catalog->upserts == 0 &&
            staged->commits == 0 && staged->aborts == 0 && invalidate->calls == 0 && old_table->schema_reads == 0 && session->execute_plan_calls == 0, "both flags reject before lookup/stage/create/write/commit/abort and do not fabricate atomic publication");
    }
    auto custom = make<DefinitionCustomMetric>(); catalog->set_metric(custom); declarations = catalog->metric_reads;
    check(plan->metrics().empty() && catalog->metric_reads == declarations, "eager metric snapshot does not reread catalog mutations");
    bool metric_mock = false;
    try { plan->clone(); } catch (const std::logic_error &error) { metric_mock = std::string(error.what()).find("SQLMetrics.createV2CustomMetric is not implemented") != std::string::npos; }
    check(metric_mock && catalog->metric_reads == declarations + 1 && custom->name_calls == 1, "clone reads actual changed declarations and rejects nonempty custom factory explicitly");
    catalog->set_metric({}); declarations = catalog->metric_reads; session->fail_context = true;
    rejects<std::runtime_error>([&] { make<Atomic>(session, capability, id, parts, query, spec, options, false, invalidate); });
    session->fail_context = false;
    check(catalog->metric_reads == declarations && make<Atomic>(session, capability, id, parts, query, spec, options, false, invalidate)->metrics().empty(),
        "context failure precedes catalog read and cannot poison later construction");
}

class DiagnosticDefinitionProbe final : public lemo::sql::errors::DataTypeErrorsBase {
public:
    DiagnosticDefinitionProbe() = default;
    using DataTypeErrorsBase::quote_by_default;
};
class DiagnosticQuoteOverrideProbe final : public lemo::sql::errors::DataTypeErrorsBase {
public:
    DiagnosticQuoteOverrideProbe() = default;
protected:
    std::string quote_by_default(const std::string &text) const override { return '[' + text + ']'; }
};
void drop_variable_definition(Borrow<Session> session) {
    using Drop = e::command::v2::DropVariableExec;
    using Errors = lemo::sql::errors::DataTypeErrorsBase;
    static_assert(std::is_base_of_v<e::datasources::v2::LeafV2CommandExec, Drop> && std::is_base_of_v<Errors, Drop>);
    static_assert(std::is_convertible_v<const Drop *, const e::SparkPlan *>);
    static_assert(std::is_same_v<decltype(std::declval<const Errors &>().to_sql_type(std::declval<const lemo::sql::types::AbstractDataType &>())), std::string>);
    static_assert(std::is_same_v<decltype(std::declval<const Errors &>().to_sql_value(std::declval<const lemo::unsafe::types::UTF8String &>())), std::string>);
    auto plan = make<Drop>(session, " MiXed.a`b ", true);
    check(plan->name() == " MiXed.a`b " && plan->if_exists() && plan->session() == session &&
        plan->children().empty() && plan->expressions().empty() && plan->output().empty() && plan->references().empty(),
        "DropVariable retains raw String name and ifExists; no eager parsing, case normalization or variable removal");
    auto copy = cast<Drop>(plan->clone());
    check(copy && copy->fast_equals(*plan) && copy->hash_code() == plan->hash_code() && copy->session() == session,
        "DropVariable clone retains both keys and actual inherited Session");
    check(!make<Drop>(session, plan->name(), false)->fast_equals(*plan) && !make<Drop>(session, "other", true)->fast_equals(*plan) &&
        make<Drop>(session, "", false)->name().empty(), "each field participates independently; raw empty String is preserved");
    auto mapped = cast<Drop>(plan->map_expressions([](const c::Expression::Ptr &value) { return value; }));
    check(mapped && mapped->name() == plan->name() && mapped->if_exists(), "empty expression rewrite preserves source fields");
    for (bool if_exists : {false, true}) for (int attempt = 0; attempt < 2; ++attempt) {
        auto command = if_exists ? plan : make<Drop>(session, plan->name(), false);
        bool mock = false;
        try { command->execute_collect(); } catch (const std::logic_error &error) {
            mock = std::string(error.what()) == "DropVariableExec execution is not implemented (definition-only translation)";
        }
        check(mock, "both ifExists branches fail explicitly before variable manager access; no empty successful result");
    }
    DiagnosticQuoteOverrideProbe overridden;
    check(overridden.to_sql_conf("path") == "\"path\"" && overridden.to_ds_option("path") == "[path]" &&
        overridden.to_sql_type(std::string("int")) == "[INT]", "toSQLConf keeps QuotingUtils private wrapper while type/option use trait override");
    DiagnosticDefinitionProbe errors;
    using Parts = std::vector<std::string>;
    check(errors.to_sql_id(Parts{"a.b", "ti`ck", ""}) == "`a.b`.`ti``ck`.``" &&
        errors.to_sql_id(std::string("`a.b`.`ti``ck`")) == "`a.b`.`ti``ck`", "both identifier overloads use source parsing/always-quote rules");
    check(errors.to_sql_id(Parts{}).empty() && errors.to_sql_id(Parts{"__auto_generated_subquery_name", "x"}) == "`x`" &&
        errors.to_sql_id(Parts{"__auto_generated_subquery_name"}) == "`__auto_generated_subquery_name`",
        "generated prefix is removed only when followed by another component");
    check(errors.to_sql_stmt("select i") == "SELECT I" && errors.to_sql_type(std::string("decimal(4,2)")) == "\"DECIMAL(4,2)\"" &&
        errors.to_sql_conf("a\"b") == "\"a\"b\"" && errors.to_ds_option("path") == "\"path\"" && errors.quote_by_default("") == "\"\"",
        "ASCII ROOT uppercase and raw double-quote wrappers retain source diagnostic rules");
    rejects<std::logic_error>([&] { errors.to_sql_stmt("é"); });
    rejects<std::logic_error>([&] { errors.to_sql_type(std::string("ß")); });
    check(errors.to_sql_value(std::optional<std::string>{}) == "NULL" && errors.to_sql_value(std::optional<std::string>{""}) == "''" &&
        errors.to_sql_value(std::optional<std::string>{"a\\b'c"}) == "'a\\\\b\\'c'", "nullable String differs from empty and escapes backslash then quote");
    check(errors.to_sql_value(int16_t(-32768)) == "-32768S" && errors.to_sql_value(int32_t(-2147483647 - 1)) == "-2147483648" &&
        errors.to_sql_value(std::numeric_limits<int64_t>::max()) == "9223372036854775807L", "signed integer domains retain JVM diagnostic suffixes");
    check(errors.to_sql_value(std::numeric_limits<float>::quiet_NaN()) == "NaN" &&
        errors.to_sql_value(std::numeric_limits<float>::infinity()) == "Infinity" &&
        errors.to_sql_value(-std::numeric_limits<float>::infinity()) == "-Infinity" &&
        errors.to_sql_value(std::numeric_limits<double>::quiet_NaN()) == "NaN" &&
        errors.to_sql_value(std::numeric_limits<double>::infinity()) == "Infinity" &&
        errors.to_sql_value(-std::numeric_limits<double>::infinity()) == "-Infinity", "both floating domains retain special-value diagnostic text");
    rejects<std::logic_error>([&] { errors.to_sql_value(0.0f); });
    rejects<std::logic_error>([&] { errors.to_sql_value(-0.0); });
    c::Origin origin; origin.sql_text = std::make_shared<const std::u16string>(u"select 你好");
    origin.start_index = 7; origin.stop_index = 8;
    auto context = std::make_shared<c::SQLQueryContext>(origin);
    check(errors.get_summary(nullptr).empty() && errors.get_query_context(nullptr).empty() &&
        !errors.get_summary(context).empty() && errors.get_summary(context) == context->summary() && errors.get_query_context(context) == std::vector<Errors::ContextPtr>{context},
        "nullable existing UTF16 QueryContext summary and single-context identity are retained");
    auto contexts = errors.get_query_context(context); contexts.clear();
    check(errors.get_query_context(context).size() == 1, "query context result is a fresh container");
}

// Source contract: public makeCopy activates A; clone captures current B.
// Both calls below run their metrics outside either scope after construction.
void verify_metric_copy_context(e::SparkPlan::Ptr plan, Borrow<Session> original) {
    auto other = make<Session>(original->native_rdd_backend());
    e::SparkPlan::Children children(plan->children().begin(), plan->children().end());
    e::SparkPlan::Ptr public_copy, cloned;
    const auto a = original->spark_context_calls;
    {
        auto active = other->activate_query();
        public_copy = plan->make_copy(children);
        cloned = plan->clone();
        check(e::QueryExecutionSession::active_session() == other, "public copy restores the enclosing Session");
    }
    public_copy->metrics();
    check(original->spark_context_calls > a && other->spark_context_calls == 0,
        "public makeCopy constructs and registers in original Session A");
    const auto after_public = original->spark_context_calls;
    cloned->metrics();
    check(original->spark_context_calls == after_public && other->spark_context_calls > 0 && cloned->fast_equals(*public_copy),
        "clone constructs and registers in current Session B, outside structural key");
}

class ColumnarPolicyProbe final : public e::LeafExecNode {
    struct GCArgs { GCBase base; std::tuple<int32_t> fields; };
    friend struct c::NodeFactory<ColumnarPolicyProbe>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, int32_t key) { return {prepare_base(access), {key}}; }
public:
    ColumnarPolicyProbe(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    Attributes output() const override { return {}; }
    bool supports_columnar() const override { return lemo::sql::internal::SQLConf::get()->enable_radix_sort(); }
    std::string node_name() const override { return "SessionSensitiveColumnarDefinitionFixture"; }
    std::string arg_string(int32_t) const override { return std::to_string(fields_.get<0>()); }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { LeafExecNode::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        check(children.empty(), "columnar policy probe is leaf");
        return make<ColumnarPolicyProbe>(fields_.get<0>());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        check(expressions.empty(), "columnar policy probe has no expressions"); return copy_with_children({});
    }
    bool same_parameters(const e::SparkPlan &plan) const override {
        return fields_.get<0>() == static_cast<const ColumnarPolicyProbe &>(plan).fields_.get<0>();
    }
    size_t parameter_hash() const override { return std::hash<int32_t>{}(fields_.get<0>()); }
    e::PlanningRDD::Ptr do_execute() const override { throw std::logic_error("metadata-only columnar fixture"); }
private:
    c::PlanningFields<int32_t> fields_;
};
void copy_context_guard_definition(Borrow<Session> first) {
    using Convert = e::ColumnarToRowExec;
    using Conf = lemo::sql::internal::SQLConf;
    auto access = e::CurrentAccess::get();
    auto other = make<Session>(first->native_rdd_backend());
    auto child = make<ColumnarPolicyProbe>(1), changed = make<ColumnarPolicyProbe>(2);
    auto no_session = make<Convert>(child);
    Borrow<Convert> plan;
    { auto active = first->activate_query(); plan = make<Convert>(child); }
    {
        auto active = other->activate_query();
        Conf::get()->set_conf_string("spark.sql.sort.enableRadixSort", "false");
        check(bool(access.cast<const Convert>(plan->make_copy({child}))), "public makeCopy guard runs in original allowing A");
        check(e::QueryExecutionSession::active_session() == other && !Conf::get()->enable_radix_sort(), "successful copy restores B and its config");
        rejects<std::logic_error>([&] { plan->clone(); });
        rejects<std::logic_error>([&] { plan->with_new_children({changed}); });
        rejects<std::logic_error>([&] { no_session->make_copy({child}); });
        check(e::QueryExecutionSession::active_session() == other, "clone/child failure leaves B active");
        Conf::get()->unset_conf("spark.sql.sort.enableRadixSort");
    }
    { auto active = first->activate_query(); Conf::get()->set_conf_string("spark.sql.sort.enableRadixSort", "false"); }
    Borrow<Convert> cloned, replaced;
    const auto a = first->spark_context_calls, b = other->spark_context_calls;
    {
        auto active = other->activate_query();
        cloned = access.cast<const Convert>(plan->clone());
        replaced = access.cast<const Convert>(plan->with_new_children({changed}));
        rejects<std::logic_error>([&] { plan->make_copy({child}); });
        check(e::QueryExecutionSession::active_session() == other && Conf::get()->enable_radix_sort(), "failed public copy restores B after rejecting in original A");
        auto null_origin = no_session->make_copy({child});
        check(null_origin->metrics().size() == 2, "null original Session public copy captures current B");
    }
    check(cloned->metrics().size() == 2 && replaced->metrics().size() == 2 && first->spark_context_calls == a && other->spark_context_calls == b + 6,
        "clone and changed child capture B for their metrics; no original A registration");
    { auto active = first->activate_query(); Conf::get()->unset_conf("spark.sql.sort.enableRadixSort"); }
    // QueryPlan.mapExpressions goes through public makeCopy, after expression
    // transformation has run under B. Sort stores eager radix privately; the
    // captured metric Context independently observes the selected owner.
    auto attribute = make<c::AttributeReference>("copy_context_key", duckdb::LogicalType::BIGINT);
    auto order = make<c::SortOrder>(attribute, c::SortDirection::ascending());
    Borrow<e::SortExec> sort;
    { auto active = first->activate_query(); sort = make<e::SortExec>(c::SortOrder::Ordering{order}, false, child); }
    e::SparkPlan::Ptr rewritten;
    {
        auto active = other->activate_query();
        rewritten = sort->map_expressions([&](const c::Expression::Ptr &) -> c::Expression::Ptr {
            check(e::QueryExecutionSession::active_session() == other, "expression transformation stays in caller B");
            return make<c::SortOrder>(attribute, c::SortDirection::descending());
        });
        check(e::QueryExecutionSession::active_session() == other, "expression reconstruction restores B");
    }
    const auto before = first->spark_context_calls, other_before = other->spark_context_calls;
    check(rewritten->metrics().size() == 3 && first->spark_context_calls == before + 3 && other->spark_context_calls == other_before,
        "expression makeCopy constructs in A and captures its actual Context");
}

// A planning-heap holder of the closed two-counter domain. No raw native
// pointer/callback policy is introduced, and no Context is retained by fields.
class DebugMetricLeaseProbe final : public e::PlanningHeapObject {
    using Fields = c::PlanningFields<c::QualifiedNative<e::debug::TupleCountLease>, c::QualifiedNative<e::debug::ElementTypesLease>>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<DebugMetricLeaseProbe>;
    static GCArgs prepare(e::PlanningOwnerAccess &, lemo::SparkContext &context) {
        auto count = c::qualify_native(e::debug::TupleCountLease::create_registered(context));
        auto types = c::qualify_native(e::debug::ElementTypesLease::create_registered(context));
        return {Fields(std::make_tuple(std::move(count), std::move(types)))};
    }
public:
    DebugMetricLeaseProbe(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    std::shared_ptr<lemo::util::LongAccumulator> count() const { return fields_.get<0>().get().get(); }
    std::shared_ptr<e::debug::ElementTypesAccumulator> types() const { return fields_.get<1>().get().get(); }
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
private:
    Fields fields_;
};
void debug_metric_lease_definition(Borrow<Session> session) {
    using CountLease = e::debug::TupleCountLease;
    using TypesLease = e::debug::ElementTypesLease;
    using Count = lemo::util::LongAccumulator;
    using Types = e::debug::ElementTypesAccumulator;
    static_assert(!std::is_default_constructible_v<CountLease> && !std::is_default_constructible_v<TypesLease>);
    static_assert(!std::is_constructible_v<CountLease, std::shared_ptr<Count>> &&
        !std::is_constructible_v<TypesLease, std::shared_ptr<Types>>, "no caller pointer or arbitrary deleter can enter the retained lease");
    static_assert(!c::PlanningFieldTraits<std::shared_ptr<Count>>::allowed && !c::PlanningFieldTraits<std::shared_ptr<Types>>::allowed);
    auto context = session->spark_context();
    auto holder = make<DebugMetricLeaseProbe>(*context);
    auto count = holder->count(); auto types = holder->types();
    check(count == holder->count() && types == holder->types() && count->is_registered() && types->is_registered() && count->id() != types->id(),
        "each closed lease holds one stable actual registered original; two counters do not share identity");
    check(count->is_zero() && count->count() == 0 && count->value() == 0 && types->is_zero() && !count->name() && !types->name() &&
        !count->count_failed_values() && !types->count_failed_values(), "ordinary debug registration retains source None name/false failed-values and initial zero");
    const auto count_info = count->to_info_update(), types_info = types->to_info_update();
    check(!count_info.internal && !types_info.internal && !count_info.metadata && !types_info.metadata,
        "ordinary debug accumulators are not substituted with SQLMetric internal/sql metadata");
    count->add(3); types->add(std::string("java.lang.Long")); types->add(std::nullopt);
    check(holder->count()->value() == 3 && holder->count()->count() == 1 && holder->types()->value()->size() == 2 &&
        holder->types()->value()->contains(std::nullopt), "managed retention shares live original values, including nullable source String membership");
    auto qualified = c::qualify_native(CountLease::create_registered(*context));
    auto copied = qualified;
    check(copied.get().get() == qualified.get().get() && copied.get().get() != count,
        "lease value copy preserves its original identity, while a new factory call registers an independent counter");
    std::weak_ptr<Count> retained = count;
    context.reset(); count.reset();
    check(!retained.expired() && holder->count()->value() == 3, "counter object retention is independent of the transient Context handle");
}

void debug_column_metrics_definition(Borrow<Session> session) {
    using Scope = e::debug::detail::ColumnMetricsScope;
    using Column = e::debug::DebugColumnMetrics;
    using Array = e::debug::DebugColumnStatsArray;
    auto other = make<Session>(session->native_rdd_backend());
    const auto baseline = session->spark_context_calls;
    auto scope = make<Scope>(session), same_session_other_outer = make<Scope>(session);
    check(scope != same_session_other_outer && session->spark_context_calls == baseline,
        "implicit outer identity is distinct per scope, even under the same Session; scope capture does not register");
    auto first = make<Column>(scope), sibling = make<Column>(scope), different_outer = make<Column>(same_session_other_outer);
    check(session->spark_context_calls == baseline + 3 && first != sibling && *first == *sibling && *first != *different_outer &&
        first->hash_code() == sibling->hash_code() && first->element_types()->id() != sibling->element_types()->id(),
        "zero-case equality is owner-relative, excludes eager cells, and each constructor registers an independent actual set");
    check(first->product_arity() == 0 && first->product_prefix() == "ColumnMetrics" && first->to_string() == "ColumnMetrics()",
        "ColumnMetrics has no explicit case fields despite its implicit outer and eager member");
    rejects<std::out_of_range>([&] { first->product_element(0); });
    rejects<std::out_of_range>([&] { first->product_element(-1); });
    first->element_types()->add(std::string("java.lang.Long"));
    Borrow<Column> copied;
    const auto before_copy = session->spark_context_calls;
    {
        auto active = other->activate_query();
        copied = first->copy();
        check(e::QueryExecutionSession::active_session() == other, "inner case copy does not activate another Session scope");
    }
    check(copied != first && *copied == *first && copied->element_types()->is_zero() && !first->element_types()->is_zero() &&
        session->spark_context_calls == before_copy + 1 && other->spark_context_calls == 0,
        "ColumnMetrics.copy uses the original implicit outer and initializes new empty cells, unlike SetAccumulator.copy");
    auto before_array = session->spark_context_calls;
    auto array = make<Array>(3, scope);
    check(array->size() == 3 && session->spark_context_calls == before_array + 3 && array->get(0) != array->get(1) &&
        *array->get(0) == *array->get(1), "Array.fill evaluates a new registered ColumnMetrics for each slot");
    auto same_array_alias = array;
    auto cloned = array->clone_array();
    check(cloned != array && *cloned != *array && cloned->size() == array->size() && cloned->get(0) == array->get(0) &&
        session->spark_context_calls == before_array + 3, "array clone has new identity, copies references and registers no metric");
    auto original_cell = array->get(0);
    original_cell->element_types()->add(std::string("shared"));
    check(cloned->get(0)->element_types()->value()->contains(std::string("shared")), "shallow clone observes same cell mutations");
    array->set(0, sibling); array->set(1, {});
    check(same_array_alias->get(0) == sibling && !same_array_alias->get(1) && cloned->get(0) == original_cell && cloned->get(1),
        "array aliases see slot replacement and null while shallow clone retains its original slot references");
    rejects<std::out_of_range>([&] { array->get(-1); });
    rejects<std::out_of_range>([&] { array->set(3, first); });
    auto empty = make<Array>(0, scope);
    check(empty->size() == 0 && empty->snapshot().empty() && session->spark_context_calls == before_array + 3,
        "empty array evaluates no ColumnMetrics body");
    auto negative = make<Array>(-1, Scope::Ptr{});
    check(negative->size() == 0 && negative != empty && session->spark_context_calls == before_array + 3,
        "Scala Array.fill for negative size returns fresh empty without evaluating the missing outer element constructor");
    auto absent = make<Scope>(e::QueryExecutionSession::Ptr{});
    rejects<std::logic_error>([&] { make<Column>(absent); });
    session->fail_context = true;
    rejects<std::runtime_error>([&] { first->copy(); });
    session->fail_context = false;
    check(first->element_types()->value()->contains(std::string("java.lang.Long")), "failed eager copy does not mutate original metric state");
}

// Metadata/delegation fixture only. It throws for every data execution mode;
// no fake RDD, batch, row or broadcast payload is produced.
class DebugInputProbe final : public e::CodegenSupportNode<e::LeafExecNode> {
    using Shape = e::CodegenSupportNode<e::LeafExecNode>;
    using Stored = c::FieldCodec<Attributes>::Stored;
    using Fields = c::PlanningFields<Stored, Stored, cppgc::Member<const Session>, int32_t,
        int32_t, int32_t, int32_t, int32_t, int32_t, int32_t, int64_t>;
    struct GCArgs { GCBase base; Fields fields; };
    friend struct c::NodeFactory<DebugInputProbe>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Borrow<Session> session, int32_t key, Attributes first, Attributes later) {
        return {prepare_base(access), Fields(std::make_tuple(c::FieldCodec<Attributes>::store(access, first),
            c::FieldCodec<Attributes>::store(access, later), access.member(session), key, 0, 0, 0, 0, 0, -1, int64_t(-1)))};
    }
    Attributes attributes(bool later) const {
        auto access = e::CurrentAccess::get();
        return c::FieldRead<Stored>::read(access, later ? fields_.get<1>() : fields_.get<0>());
    }
public:
    DebugInputProbe(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : Shape(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    void expect_first_two_reads(int32_t context_calls, int64_t registrations) const { fields_.get<9>() = context_calls; fields_.get<10>() = registrations; }
    Attributes output() const override {
        ++fields_.get<4>();
        if (fields_.get<4>() <= 2 && fields_.get<9>() >= 0) {
            auto session = e::CurrentAccess::get().local(fields_.get<2>());
            check(session->spark_context_calls == fields_.get<9>() &&
                lemo::util::AccumulatorContext::num_accums() == static_cast<size_t>(fields_.get<10>()),
                "tupleCount has registered before both output reads, and no column cell registered between them");
        }
        return attributes(fields_.get<4>() != 1);
    }
    int32_t output_reads() const { return fields_.get<4>(); }
    int32_t input_calls() const { return fields_.get<5>(); }
    int32_t row_calls() const { return fields_.get<6>(); }
    int32_t columnar_calls() const { return fields_.get<7>(); }
    int32_t broadcast_calls() const { return fields_.get<8>(); }
    bool supports_columnar() const override { return true; }
    c::PartitioningPtr output_partitioning() const override { return make<c::SinglePartition>(); }
    c::SortOrder::Ordering output_ordering() const override {
        auto values = attributes(true);
        return values.empty() ? c::SortOrder::Ordering{} : c::SortOrder::Ordering{make<c::SortOrder>(values[0], c::SortDirection::descending())};
    }
    bool need_copy_result() const override { return true; }
    InputRDDs input_rdds() const override { ++fields_.get<5>(); return {}; }
    std::string node_name() const override { return "DebugInputDefinitionFixture"; }
    std::string arg_string(int32_t) const override { return std::to_string(fields_.get<3>()); }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        check(children.empty(), "debug input fixture is leaf");
        return make<DebugInputProbe>(e::CurrentAccess::get().local(fields_.get<2>()), fields_.get<3>(), attributes(false), attributes(true));
    }
    Ptr copy_with_expressions(Expressions expressions) const override { check(expressions.empty(), "debug fixture expressions empty"); return copy_with_children({}); }
    bool same_parameters(const e::SparkPlan &plan) const override {
        const auto &other = static_cast<const DebugInputProbe &>(plan);
        return fields_.get<3>() == other.fields_.get<3>() && attributes(false) == other.attributes(false) && attributes(true) == other.attributes(true);
    }
    size_t parameter_hash() const override {
        size_t hash = fields_.get<3>();
        for (bool later : {false, true}) for (auto value : attributes(later)) hash = hash * 31U + value->hash_code();
        return hash;
    }
    e::PlanningRDD::Ptr do_execute() const override { ++fields_.get<6>(); throw std::runtime_error("debug fixture row execution"); }
    e::PlanningRDD::Ptr do_execute_columnar() const override { ++fields_.get<7>(); throw std::runtime_error("debug fixture columnar execution"); }
    std::any do_execute_broadcast() const override { ++fields_.get<8>(); throw std::runtime_error("debug fixture broadcast execution"); }
    std::string do_produce(Context &) const override { throw std::logic_error("debug fixture codegen mock"); }
private:
    mutable Fields fields_;
};
void debug_exec_definition(Borrow<Session> session) {
    using Debug = e::debug::DebugExec;
    using Role = e::CodegenSupport;
    using Attrs = e::SparkPlan::Attributes;
    auto access = e::CurrentAccess::get();
    static_assert(std::is_base_of_v<e::UnaryExecNode, Debug> && std::is_base_of_v<Role, Debug> && std::is_final_v<Debug>);
    static_assert(std::is_convertible_v<const Debug *, const e::SparkPlan *>);
    static_assert(std::is_same_v<Debug::ColumnMetrics, e::debug::DebugColumnMetrics>);
    static_assert(std::is_same_v<decltype(std::declval<const Debug &>().do_produce(std::declval<Role::Context &>())), std::string>);
    static_assert(std::is_same_v<decltype(std::declval<const Debug &>().do_consume(std::declval<Role::Context &>(), Role::ExprCodes{}, Role::ExprCode{})), std::string>);
    static_assert(std::is_same_v<decltype(std::declval<const Debug &>().do_execute_columnar()), e::PlanningRDD::Ptr>);
    static_assert(std::is_same_v<decltype(std::declval<const Debug &>().do_execute_broadcast()), std::any>);
    auto attr = make<c::AttributeReference>("debug_value", duckdb::LogicalType::BIGINT, false);
    auto input = make<DebugInputProbe>(session, 1, Attrs{attr, attr}, Attrs{attr});
    rejects<std::logic_error>([&] { make<Debug>(input); });
    check(input->output_reads() == 0, "missing construction Session rejects before child output reads or fake Context");
    const auto baseline = session->spark_context_calls;
    const auto registrations = lemo::util::AccumulatorContext::num_accums();
    input->expect_first_two_reads(baseline + 1, static_cast<int64_t>(registrations + 1));
    Borrow<Debug> plan;
    { auto active = session->activate_query(); plan = make<Debug>(input); }
    check(input->output_reads() == 2 && plan->num_columns() == 2 && plan->column_stats()->size() == 1 &&
        session->spark_context_calls == baseline + 2, "source eager order preserves both output reads and uses the second size for Array.fill");
    check(plan->tuple_count()->is_registered() && plan->tuple_count()->count() == 0 &&
        !plan->tuple_count()->name() && !plan->tuple_count()->count_failed_values() && plan->column_stats()->get(0)->element_types()->is_registered(),
        "Debug eagerly owns ordinary registered counter and per-column Set, with original source registration defaults");
    auto role = access.cast<const Role>(plan);
    auto root = access.cast<const e::SparkPlan>(plan);
    check(access.same_identity(root, access.cast<const e::SparkPlan>(access.cast<const e::UnaryExecNode>(plan))) &&
        bool(role) && plan->output() == Attrs{attr} && plan->supports_columnar() && !plan->supports_row_based() &&
        bool(access.cast<const c::SinglePartition>(plan->output_partitioning())) && plan->output_ordering().empty(),
        "one real root/roles delegate output, capability and partitioning but retain source empty ordering");
    check(plan->expressions().empty() && plan->produced_attributes().empty() && plan->used_inputs().empty() && plan->metrics().empty() &&
        plan->need_copy_result() && plan->input_rdds().empty() && input->input_calls() == 1,
        "child-only case has source default expression/metric contracts and delegates codegen input/copy requirement");
    auto first_cell = plan->column_stats()->get(0);
    auto nested = plan->make_column_metrics();
    check(*first_cell == *nested && first_cell != nested, "native spelling of inner constructor retains actual outer identity and fresh cell");
    plan->tuple_count()->add(7); first_cell->element_types()->add(std::string("java.lang.Long"));
    plan->reset_metrics();
    check(plan->tuple_count()->value() == 7 && !first_cell->element_types()->is_zero(),
        "source resetMetrics only resets metrics map; Debug ordinary counters are not silently inserted into SQL metrics");
    rejects<std::logic_error>([&] { plan->clone(); });
    check(plan->with_new_children({input}) == plan,
        "clone without active Session follows source failure, while identical-child rewrite returns self without construction");
    auto other = make<Session>(session->native_rdd_backend());
    Borrow<Debug> public_copy, cloned, replaced;
    auto different_input = make<DebugInputProbe>(session, 2, Attrs{attr}, Attrs{attr});
    {
        auto active = other->activate_query();
        public_copy = access.cast<const Debug>(plan->make_copy({input}));
        cloned = access.cast<const Debug>(plan->clone());
        replaced = access.cast<const Debug>(plan->with_new_children({different_input}));
        check(e::QueryExecutionSession::active_session() == other, "public Debug copy restores caller Session");
    }
    check(public_copy->fast_equals(*plan) && cloned->fast_equals(*plan) && public_copy->hash_code() == plan->hash_code() &&
        public_copy->tuple_count() != plan->tuple_count() && public_copy->tuple_count()->value() == 0 &&
        public_copy->column_stats() != plan->column_stats() && public_copy->column_stats()->get(0)->element_types()->is_zero() &&
        *public_copy->column_stats()->get(0) != *first_cell, "tree copy rebuilds scope/array/eager cells; all derived state stays outside child-only key");
    auto a = session->spark_context_calls, b = other->spark_context_calls;
    public_copy->make_column_metrics();
    check(session->spark_context_calls == a + 1 && other->spark_context_calls == b, "public makeCopy captures original A for nested construction");
    cloned->make_column_metrics(); replaced->make_column_metrics();
    check(other->spark_context_calls == b + 2, "clone and changed child capture B for nested construction");
    auto array_alias = plan->column_stats(); array_alias->set(0, {});
    check(!plan->column_stats()->get(0) && plan->tuple_count()->value() == 7 && plan->hash_code() == public_copy->hash_code(),
        "columnStats returns the same mutable array, without changing source key or tuple count");
    const auto reads_before_mock = input->output_reads();
    bool row_mock = false, dump_mock = false;
    try { plan->execute(); } catch (const std::logic_error &error) {
        row_mock = std::string(error.what()) == "DebugExec execution is not implemented (definition-only translation)";
    }
    try { plan->dump_stats(); } catch (const std::logic_error &error) {
        dump_mock = std::string(error.what()) == "DebugExec dumpStats is not implemented (definition-only translation)";
    }
    check(row_mock && dump_mock && input->row_calls() == 0 && input->output_reads() == reads_before_mock,
        "exact row/dump mocks stop before child execution or display output lookup");
    rejects<std::runtime_error>([&] { plan->do_execute_columnar(); });
    rejects<std::runtime_error>([&] { plan->do_execute_broadcast(); });
    check(input->columnar_calls() == 1 && input->broadcast_calls() == 1, "public columnar/broadcast methods delegate to actual child entries and propagate failures");
    auto no_codegen = make<ColumnarPolicyProbe>(0);
    Borrow<Debug> invalid;
    { auto active = session->activate_query(); invalid = make<Debug>(no_codegen); }
    rejects<std::bad_cast>([&] { invalid->input_rdds(); });
    rejects<std::bad_cast>([&] { invalid->need_copy_result(); });
    check(invalid->num_columns() == 0 && invalid->column_stats()->size() == 0,
        "non-codegen empty child is legal at construction and rejected only at actual role cast");
}

void sample_metrics_definition(Borrow<Session> session) {
    using Sample = e::SampleExec;
    auto access = e::CurrentAccess::get();
    check(!e::QueryExecutionSession::active_session(), "Sample metric fixture starts without an active Session");
    auto child = make<e::EmptyRelationExec>(make<c::LocalRelation>(e::SparkPlan::Attributes{}));
    auto no_session = make<Sample>(0.0, 1.0, false, int64_t(3), child);
    for (int attempt = 0; attempt < 2; ++attempt) rejects<std::logic_error>([&] { no_session->metrics(); });
    const auto baseline = session->spark_context_calls;
    Borrow<Sample> plan;
    {
        auto active = session->activate_query();
        plan = make<Sample>(0.0, 1.0, false, int64_t(3), child);
        check(session->spark_context_calls == baseline, "Sample metric map is lazy; Session capture does not request SparkContext");
    }
    auto metrics = plan->metrics(); auto metric = metrics.at("numOutputRows");
    check(metrics.size() == 1 && metric->metric_type() == "sum" && metric->value() == 0 && session->spark_context_calls == baseline + 1,
        "first Sample metric access creates one real count metric using the captured Session");
    metric->add(8);
    check(plan->metrics().at("numOutputRows") == metric && plan->long_metric("numOutputRows")->value() == 8 && session->spark_context_calls == baseline + 1,
        "successful lazy map retains the actual accumulator and does not register again");
    auto other = make<Session>(session->native_rdd_backend());
    Borrow<Sample> copy, captured_from_null;
    const auto before_copy = session->spark_context_calls;
    {
        auto active = other->activate_query();
        copy = access.cast<const Sample>(plan->make_copy({child}));
        captured_from_null = access.cast<const Sample>(no_session->clone());
        rejects<std::logic_error>([&] { no_session->metrics(); });
        check(session->spark_context_calls == before_copy && other->spark_context_calls == 0,
            "copy does not initialize metrics; original null capture is not repaired by an unrelated active Session");
    }
    session->fail_context = true;
    rejects<std::runtime_error>([&] { copy->metrics(); });
    session->fail_context = false;
    auto copied_metric = copy->metrics().at("numOutputRows");
    check(copied_metric != metric && copied_metric->value() == 0 && session->spark_context_calls == before_copy + 2 && other->spark_context_calls == 0,
        "copy preserves non-null original Session, starts cold and retries after failed Context acquisition");
    check(captured_from_null->metrics().at("numOutputRows")->value() == 0 && other->spark_context_calls == 1 &&
        plan->fast_equals(*copy) && no_session->fast_equals(*captured_from_null), "source makeCopy null case captures current Session; Session/metrics remain outside source key");
    const auto calls = session->spark_context_calls;
    Borrow<Sample> mock;
    { auto active = session->activate_query(); mock = make<Sample>(0.0, 0.5, true, int64_t(4), child); }
    rejects<std::logic_error>([&] { mock->execute(); });
    check(session->spark_context_calls == calls, "execution mock does not force lazy metric registration");
    verify_metric_copy_context(plan, session);
}

void whole_stage_metrics_definition(Borrow<Session> session) {
    using Stage = e::WholeStageCodegenExec;
    auto access = e::CurrentAccess::get();
    check(!e::QueryExecutionSession::active_session(), "whole-stage metric fixture starts without an active Session");
    auto child = make<e::EmptyRelationExec>(make<c::LocalRelation>(e::SparkPlan::Attributes{}));
    auto no_session = make<Stage>(child, int32_t{7});
    rejects<std::logic_error>([&] { no_session->metrics(); });
    rejects<std::logic_error>([&] { no_session->metrics(); });
    const auto baseline = session->spark_context_calls;
    Borrow<Stage> plan;
    {
        auto active = session->activate_query();
        plan = make<Stage>(child, int32_t{7});
        check(session->spark_context_calls == baseline, "stage construction captures Session without eagerly creating pipeline metrics");
    }
    auto metric = plan->metrics().at("pipelineTime");
    check(plan->metrics().size() == 1 && metric->metric_type() == "timing" && metric->name() == std::optional<std::string>("duration") &&
        metric->value() == 0 && session->spark_context_calls == baseline + 1,
        "source pipelineTime lazily registers one real timing accumulator named duration");
    metric->add(19);
    check(plan->metrics().at("pipelineTime") == metric && plan->long_metric("pipelineTime")->value() == 19 &&
        session->spark_context_calls == baseline + 1, "successful pipeline map reuses the same registered native metric");
    auto other = make<Session>(session->native_rdd_backend());
    auto other_conf = std::const_pointer_cast<lemo::sql::internal::SQLConf>(other->sql_conf());
    other_conf->set_conf_string("spark.sql.codegen.useIdInClassName", "false");
    Borrow<Stage> copied, from_null;
    const auto before_copy = session->spark_context_calls;
    {
        auto active = other->activate_query();
        copied = access.cast<const Stage>(plan->make_copy({child}));
        from_null = access.cast<const Stage>(no_session->make_copy({child}));
        check(plan->generated_class_name() == "GeneratedIteratorForCodegenStage7" && copied->generated_class_name() == "GeneratedIteratorForCodegenStage7" &&
            from_null->generated_class_name() == "GeneratedIterator", "source class-name conf belongs to the captured Session across copy activation");
        check(session->spark_context_calls == before_copy && other->spark_context_calls == 0, "metadata/copy/conf access never forces pipeline registration");
        rejects<std::logic_error>([&] { no_session->metrics(); });
    }
    session->fail_context = true;
    rejects<std::runtime_error>([&] { copied->metrics(); });
    session->fail_context = false;
    auto copied_metric = copied->metrics().at("pipelineTime");
    check(copied_metric != metric && copied_metric->value() == 0 && session->spark_context_calls == before_copy + 2 &&
        other->spark_context_calls == 0 && copied->codegen_stage_id() == 7 && copied->fast_equals(*plan),
        "copied lazy pipeline map is cold, retains second-list ID/non-null original Session and retries after failed Context");
    check(from_null->metrics().at("pipelineTime")->value() == 0 && other->spark_context_calls == 1 &&
        from_null->fast_equals(*plan), "source null-session copy captures current Session without adding it to the case key");
    plan->reset_metrics();
    check(metric->value() == 0 && plan->metrics().at("pipelineTime") == metric, "source metric reset keeps the actual registered accumulator");
    const auto calls = session->spark_context_calls;
    Borrow<Stage> mock;
    { auto active = session->activate_query(); mock = make<Stage>(child, int32_t{-9}); }
    rejects<std::logic_error>([&] { mock->execute(); });
    check(session->spark_context_calls == calls, "generation mock does not force lazy pipeline metric initialization");
    verify_metric_copy_context(plan, session);
}

void columnar_to_row_metrics_definition(Borrow<Session> session) {
    using Convert = e::ColumnarToRowExec;
    auto access = e::CurrentAccess::get();
    auto leaf = make<e::EmptyRelationExec>(make<c::LocalRelation>(e::SparkPlan::Attributes{}));
    auto child = make<e::RowToColumnarExec>(leaf);
    auto no_session = make<Convert>(child);
    for (int attempt = 0; attempt < 2; ++attempt) rejects<std::logic_error>([&] { no_session->metrics(); });
    const auto baseline = session->spark_context_calls;
    Borrow<Convert> plan;
    { auto active = session->activate_query(); plan = make<Convert>(child); }
    check(session->spark_context_calls == baseline, "ColumnarToRow construction does not register metrics");
    auto metrics = plan->metrics();
    check(metrics.size() == 2 && session->spark_context_calls == baseline + 2 &&
        metrics.at("numOutputRows")->metric_type() == "sum" && metrics.at("numInputBatches")->metric_type() == "sum",
        "ColumnarToRow creates two source count metrics through actual captured Session");
    for (const auto &entry : metrics) check(entry.second->value() == 0 && entry.second->is_zero(), "ColumnarToRow counts start at zero");
    metrics.at("numOutputRows")->add(5);
    check(plan->metrics().at("numOutputRows") == metrics.at("numOutputRows") && session->spark_context_calls == baseline + 2,
        "ColumnarToRow successful lazy access reuses the actual accumulators");
    auto other = make<Session>(session->native_rdd_backend());
    Borrow<Convert> copy, captured_from_null;
    const auto before_copy = session->spark_context_calls;
    {
        auto active = other->activate_query();
        copy = access.cast<const Convert>(plan->make_copy({child}));
        captured_from_null = access.cast<const Convert>(no_session->clone());
        rejects<std::logic_error>([&] { no_session->metrics(); });
    }
    check(session->spark_context_calls == before_copy && other->spark_context_calls == 0, "ColumnarToRow copies start cold");
    session->fail_context = true;
    rejects<std::runtime_error>([&] { copy->metrics(); });
    session->fail_context = false;
    auto copied = copy->metrics();
    check(session->spark_context_calls == before_copy + 3 && other->spark_context_calls == 0,
        "ColumnarToRow metric retry preserves original Session");
    for (const auto &entry : metrics) check(copied.at(entry.first) != entry.second && copied.at(entry.first)->value() == 0,
        "ColumnarToRow copy has independent cold metrics");
    check(captured_from_null->metrics().size() == 2 && other->spark_context_calls == 2 && plan->fast_equals(*copy) &&
        no_session->fast_equals(*captured_from_null), "Session/cache are excluded from child-only source key");
    const auto before_mock = session->spark_context_calls;
    Borrow<Convert> mock;
    { auto active = session->activate_query(); mock = make<Convert>(child); }
    rejects<std::logic_error>([&] { mock->do_execute(); });
    check(session->spark_context_calls == before_mock, "ColumnarToRow execution mock precedes metrics and child execution");
    verify_metric_copy_context(plan, session);
}

// SortExec.scala: eager conf val, lazy timing/size cells; SparkPlan.makeCopy
// retains the original non-null Session and leaves the metric map cold.
void sort_metrics_definition(Borrow<Session> session) {
    using Sort = e::SortExec;
    using Conf = lemo::sql::internal::SQLConf;
    auto access = e::CurrentAccess::get();
    check(!e::QueryExecutionSession::active_session(), "Sort fixture starts without an active Session");
    auto child = make<e::EmptyRelationExec>(make<c::LocalRelation>(e::SparkPlan::Attributes{}));
    auto no_session = make<Sort>(c::SortOrder::Ordering{}, false, child);
    for (int attempt = 0; attempt < 2; ++attempt) rejects<std::logic_error>([&] { no_session->metrics(); });
    const auto baseline = session->spark_context_calls;
    Borrow<Sort> plan, changed_conf;
    {
        auto active = session->activate_query();
        check(Conf::get()->enable_radix_sort(), "source radix default is true");
        plan = make<Sort>(c::SortOrder::Ordering{}, false, child);
        Conf::get()->set_conf_string("spark.sql.sort.enableRadixSort", "false");
        check(!Conf::get()->enable_radix_sort(), "source boolean config honors explicit false");
        changed_conf = make<Sort>(c::SortOrder::Ordering{}, false, child);
        Conf::get()->unset_conf("spark.sql.sort.enableRadixSort");
        check(session->spark_context_calls == baseline && plan->fast_equals(*changed_conf) &&
            plan->hash_code() == changed_conf->hash_code(), "config capture is eager metadata outside case key and does not initialize metrics");
    }
    auto metrics = plan->metrics();
    check(metrics.size() == 3 && metrics.at("sortTime")->metric_type() == "timing" &&
        metrics.at("peakMemory")->metric_type() == "size" && metrics.at("spillSize")->metric_type() == "size" &&
        session->spark_context_calls == baseline + 3, "Sort registers three metrics from captured Session in source order");
    for (const auto &entry : metrics) check(entry.second->value() == 0 && entry.second->is_zero() &&
        std::any_cast<int64_t>(*entry.second->to_info_update().update) == -1,
        "Sort timing/size metric raw initial value is -1, with source empty observation zero");
    metrics.at("sortTime")->add(7);
    check(plan->metrics().at("sortTime") == metrics.at("sortTime") && session->spark_context_calls == baseline + 3,
        "successful lazy map retains cells without registration on repeat access");
    auto other = make<Session>(session->native_rdd_backend());
    Borrow<Sort> copy, captured_from_null;
    const auto before_copy = session->spark_context_calls;
    {
        auto active = other->activate_query();
        Conf::get()->set_conf_string("spark.sql.sort.enableRadixSort", "false");
        copy = access.cast<const Sort>(plan->make_copy({child}));
        captured_from_null = access.cast<const Sort>(no_session->clone());
        Conf::get()->unset_conf("spark.sql.sort.enableRadixSort");
        rejects<std::logic_error>([&] { no_session->metrics(); });
        check(session->spark_context_calls == before_copy && other->spark_context_calls == 0, "Sort copy metrics remain cold");
    }
    session->fail_context = true;
    rejects<std::runtime_error>([&] { copy->metrics(); });
    session->fail_context = false;
    auto copied = copy->metrics();
    check(session->spark_context_calls == before_copy + 4 && other->spark_context_calls == 0,
        "failed lazy initialization retries with original Session");
    for (const auto &entry : metrics) check(copied.at(entry.first) != entry.second && copied.at(entry.first)->value() == 0 &&
        copied.at(entry.first)->is_zero() && std::any_cast<int64_t>(*copied.at(entry.first)->to_info_update().update) == -1,
        "Sort clone has independent metric cells");
    check(captured_from_null->metrics().size() == 3 && other->spark_context_calls == 3 && plan->fast_equals(*copy) &&
        no_session->fast_equals(*captured_from_null), "null-origin copy captures active Session; lazy state stays outside case key");
    verify_metric_copy_context(plan, session);
}

// PhysicalWriteInfo.java has only numPartitions(): Int. The source case class
// has no non-negative check; the write caller normalizes zero-partition RDDs.
void physical_write_info_definition() {
    using Info = c::connector::PhysicalWriteInfo;
    using Impl = c::connector::PhysicalWriteInfoImpl;
    static_assert(std::is_abstract_v<Info> && std::is_final_v<Impl>);
    static_assert(std::is_base_of_v<Info, Impl> && std::is_convertible_v<const Impl *, const e::PlanningHeapObject *>);
    static_assert(std::is_same_v<decltype(std::declval<const Info &>().num_partitions()), int32_t>);
    static_assert(!std::is_base_of_v<e::SparkPlan, Impl>);
    for (int32_t count : {std::numeric_limits<int32_t>::min(), int32_t(-1), int32_t(0), int32_t(1), std::numeric_limits<int32_t>::max()}) {
        auto info = make<Impl>(count);
        auto access = e::CurrentAccess::get();
        auto role = access.cast<const Info>(info);
        check(role->num_partitions() == count, "physical write info preserves the full source Int domain without normalization");
        auto copy = info->copy();
        auto same = make<Impl>(count);
        check(copy != info && *copy == *info && *same == *info && copy->hash_code() == info->hash_code(),
            "case field equality is independent of managed identity and copy defaults to original field");
        const int32_t replacement = count == 0 ? 1 : 0;
        auto changed = info->copy(replacement);
        check(changed->num_partitions() == replacement && *changed != *info && info->num_partitions() == count,
            "copy can explicitly replace the single field, including zero, without mutating original");
    }
}

// BatchWrite.java defaults and WriteToDataSourceV2Exec.scala's same mutable
// WriterCommitMessage[] contract. Providers below throw: no actual sink is installed.
class DefinitionBatchWrite : public c::connector::BatchWrite {
protected:
    struct GCArgs {};
private:
    friend struct c::NodeFactory<DefinitionBatchWrite>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    DefinitionBatchWrite(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : BatchWrite(access) {}
    std::shared_ptr<lemo::connector::DataWriterFactory> create_batch_writer_factory(c::connector::PhysicalWriteInfo::Ptr info) const override {
        ++factory_calls;
        observed_partitions = info->num_partitions();
        throw std::logic_error("definition fixture has no writer factory");
    }
    void commit(lemo::connector::WriterCommitMessageArray::Ptr messages) const override {
        ++commit_calls;
        if (messages && messages->length()) messages->update(0, nullptr);
        throw std::logic_error("definition fixture cannot commit");
    }
    void abort(lemo::connector::WriterCommitMessageArray::Ptr messages) const override {
        ++abort_calls;
        observed_missing = messages && messages->length() && !messages->apply(0);
        throw std::logic_error("definition fixture cannot abort");
    }
    mutable int factory_calls = 0, commit_calls = 0, abort_calls = 0;
    mutable int32_t observed_partitions = 0;
    mutable bool observed_missing = false;
};
class DefinitionUncoordinatedBatchWrite final : public DefinitionBatchWrite {
    struct GCArgs {};
    friend struct c::NodeFactory<DefinitionUncoordinatedBatchWrite>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    DefinitionUncoordinatedBatchWrite(e::PlanningOwnerAccess &access, GCArgs &&) noexcept
        : DefinitionBatchWrite(access, DefinitionBatchWrite::GCArgs{}) {}
    bool use_commit_coordinator() const override { return false; }
    void on_data_writer_commit(std::shared_ptr<lemo::connector::WriterCommitMessage>) const override {
        throw std::runtime_error("definition fixture commit callback failure");
    }
};
void batch_write_definition() {
    using Batch = c::connector::BatchWrite;
    using Array = lemo::connector::WriterCommitMessageArray;
    static_assert(std::is_abstract_v<Batch> && !std::is_base_of_v<c::connector::Write, Batch>);
    static_assert(!std::is_base_of_v<e::PlanningHeapObject, Array> && !std::is_copy_constructible_v<Array>);
    static_assert(std::is_same_v<decltype(std::declval<const Batch &>().create_batch_writer_factory(
        std::declval<c::connector::PhysicalWriteInfo::Ptr>())), std::shared_ptr<lemo::connector::DataWriterFactory>>);
    struct Message final : lemo::connector::WriterCommitMessage { int value = 7; };
    auto empty = Array::create(0), another_empty = Array::create(0);
    Array::Ptr null_array;
    check(empty && !null_array && empty->length() == 0 && *empty != *another_empty,
        "null array and fresh empty arrays preserve reference distinctions");
    auto messages = Array::create(3);
    check(!messages->apply(0) && !messages->apply(1) && !messages->apply(2), "source new array slots initialize null");
    rejects<std::invalid_argument>([] { Array::create(-1); });
    rejects<std::out_of_range>([&] { messages->apply(-1); });
    rejects<std::out_of_range>([&] { messages->update(3, nullptr); });
    auto message = std::make_shared<Message>();
    messages->update(0, message); messages->update(2, message);
    auto alias = messages, clone = messages->clone_array();
    check(*alias == *messages && alias->hash_code() == messages->hash_code() && *clone != *messages &&
        clone->length() == 3 && clone->apply(0) == message && clone->apply(2) == message && !clone->apply(1),
        "array aliases preserve identity; clone preserves nullable slots and duplicate message references");
    clone->update(0, nullptr); message->value = 9;
    check(alias->apply(0) == message && !clone->apply(0) &&
        std::static_pointer_cast<Message>(clone->apply(2))->value == 9, "clone slots are independent but message references are shallow");
    auto provider = make<DefinitionBatchWrite>();
    auto role = e::CurrentAccess::get().cast<const Batch>(provider);
    check(role->use_commit_coordinator(), "BatchWrite source default enables coordinator");
    role->on_data_writer_commit(message); role->on_data_writer_commit(nullptr);
    check(provider->factory_calls == 0 && provider->commit_calls == 0 && provider->abort_calls == 0,
        "default callback is a true no-op, including a null argument");
    auto info = make<c::connector::PhysicalWriteInfoImpl>(-1);
    rejects<std::logic_error>([&] { role->create_batch_writer_factory(e::CurrentAccess::get().cast<const c::connector::PhysicalWriteInfo>(info)); });
    check(provider->factory_calls == 1 && provider->observed_partitions == -1, "factory receives actual managed write info without normalization");
    rejects<std::logic_error>([&] { role->commit(messages); });
    check(!alias->apply(0), "provider receives the same mutable array, not a detached message sequence");
    rejects<std::logic_error>([&] { role->abort(alias); });
    check(provider->commit_calls == 1 && provider->abort_calls == 1 && provider->observed_missing,
        "abort observes the same array and missing message; provider failures propagate");
    rejects<std::logic_error>([&] { role->commit(nullptr); });
    rejects<std::logic_error>([&] { role->abort(empty); });
    auto override_role = e::CurrentAccess::get().cast<const Batch>(make<DefinitionUncoordinatedBatchWrite>());
    check(!override_role->use_commit_coordinator(), "provider can disable the coordinator through the interface");
    rejects<std::runtime_error>([&] { override_role->on_data_writer_commit(message); });
}

// Concrete fixture only: query is stored once by the real UnaryExecNode.
// Metric constructor input is an override val/environment, not a source PP key.
class TableWriteDefinition final : public e::datasources::v2::V2TableWriteExec {
    using Base = e::datasources::v2::V2TableWriteExec;
    using Lease = c::QualifiedNative<e::metric::SQLMetricMapLease>;
    struct GCArgs { GCBase base; PreparedSession session; std::string name; std::optional<Lease> custom; };
    friend struct c::NodeFactory<TableWriteDefinition>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, e::QueryExecutionSession::Ptr session,
            Ptr query, std::string name, std::optional<e::metric::SQLMetricMap> custom = std::nullopt) {
        std::optional<Lease> stored;
        if (custom) stored = c::qualify_native(e::metric::SQLMetricMapLease::acquire(*custom));
        return {prepare_base(access, query), prepare_session(access, session), std::move(name), std::move(stored)};
    }
public:
    TableWriteDefinition(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access, std::move(args.base), args.session), fields_(std::make_tuple(std::move(args.name), std::move(args.custom), 0)) {}
    Ptr query() const override { return e::UnaryExecNode::child(); }
    std::string node_name() const override { return "TableWriteDefinition"; }
    std::string arg_string(int32_t) const override { return fields_.get<0>(); }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {}; }
    int calls() const { return fields_.get<2>(); }
    e::CollectedPlanResult::Ptr invoke_write(c::connector::BatchWrite::Ptr batch) const { return write_with_v2(batch); }
    void Trace(cppgc::Visitor *v) const override { Base::Trace(v); fields_.Trace(v); }
protected:
    e::metric::SQLMetricMap custom_metrics() const override {
        return fields_.get<1>() ? fields_.get<1>()->get().get() : Base::custom_metrics();
    }
    e::CollectedPlanResult::Ptr run() const override {
        ++fields_.get<2>();
        return write_with_v2({});
    }
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("TableWriteDefinition child arity");
        std::optional<e::metric::SQLMetricMap> custom;
        if (fields_.get<1>()) custom = fields_.get<1>()->get().get();
        return make<TableWriteDefinition>(session(), children[0], fields_.get<0>(), custom);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("TableWriteDefinition has no expression fields");
        return copy_with_children({query()});
    }
    bool same_parameters(const e::SparkPlan &other) const override {
        return fields_.get<0>() == static_cast<const TableWriteDefinition &>(other).fields_.get<0>();
    }
    size_t parameter_hash() const override { return std::hash<std::string>{}(fields_.get<0>()); }
private:
    mutable c::PlanningFields<std::string, std::optional<Lease>, int> fields_;
};
template<class T, class = void> struct HasPublicV2Write : std::false_type {};
template<class T> struct HasPublicV2Write<T, std::void_t<decltype(&T::write_with_v2)>> : std::true_type {};
template<class T, class = void> struct HasPublicCustomWriteMetrics : std::false_type {};
template<class T> struct HasPublicCustomWriteMetrics<T, std::void_t<decltype(&T::custom_metrics)>> : std::true_type {};
void v2_table_write_definition(Borrow<Session> session) {
    using Base = e::datasources::v2::V2TableWriteExec;
    using Role = e::datasources::v2::V2CommandExec;
    using Progress = e::datasources::v2::StreamWriterCommitProgress;
    static_assert(std::is_abstract_v<Base> && std::is_base_of_v<e::UnaryExecNode, Base> && std::is_base_of_v<Role, Base>);
    static_assert(std::is_convertible_v<const Base *, const e::SparkPlan *> &&
                  std::is_convertible_v<const Base *, const e::PlanningHeapObject *>);
    static_assert(!HasPublicV2Write<Base>::value && !HasPublicCustomWriteMetrics<Base>::value);
    auto access = e::CurrentAccess::get();
    auto query = make<e::EmptyRelationExec>(make<c::LocalRelation>(c::LogicalPlan::Attributes{
        make<c::AttributeReference>("input", d::LogicalType::INTEGER)}));
    auto plan = make<TableWriteDefinition>(session, query, "default");
    auto base = access.cast<const Base>(plan);
    auto role = access.cast<const Role>(plan);
    check(base->query() == query && base->child() == query && base->children().size() == 1 &&
          base->children()[0] == query && static_cast<const e::UnaryExecNode &>(*base).child() == query &&
          role->spark_plan() == access.cast<const e::SparkPlan>(plan),
        "query, child, unary traversal and V2 role refer to the same actual plan/child field");
    check(base->output().empty() && base->produced_attributes().empty() && base->output_ordering().empty() &&
          base->output_partitioning()->num_partitions() == 0 && base->metrics().empty() && !base->commit_progress(),
        "source empty output/custom metrics and None progress retain SparkPlan property defaults");
    check(base->writing_task() == e::datasources::v2::DataWritingSparkTask::instance(),
        "default writingTask is the exact source singleton, not null or an abstract placeholder");
    auto hash = plan->hash_code();
    auto progress = make<Progress>(int64_t(-7));
    base->set_commit_progress(Base::Progress{progress});
    check(base->commit_progress() && *base->commit_progress() == progress && plan->hash_code() == hash,
        "progress retains actual signed descriptor reference and is not a structural key");
    base->set_commit_progress(Base::Progress{Progress::Ptr{}});
    check(base->commit_progress().has_value() && !*base->commit_progress(), "Some(null) progress is distinct from None");
    base->set_commit_progress(std::nullopt);
    check(!base->commit_progress(), "public progress var can be reset to source None");
    base->set_commit_progress(Base::Progress{progress});
    auto copied = access.cast<const TableWriteDefinition>(plan->clone());
    check(copied && copied != plan && !copied->commit_progress() && copied->fast_equals(*plan) &&
          copied->hash_code() == hash && copied->writing_task() == base->writing_task(),
        "fresh node construction resets progress while preserving structural fields and default task");
    auto metric = e::metric::SQLMetric::create_native("sum");
    metric->set(int64_t(23));
    e::metric::SQLMetricMap custom{{"first", metric}, {"second", metric}};
    auto custom_plan = make<TableWriteDefinition>(session, query, "custom", custom);
    auto first = custom_plan->metrics(), again = custom_plan->metrics();
    check(first.size() == 2 && first.at("first") == metric && first.at("second") == metric && again == first,
        "metrics preserves actual custom map keys and shared canonical native metric identities");
    custom_plan->reset_metrics();
    check(metric->value() == 0 && custom_plan->metrics().at("first") == metric,
        "reset mutates the same metric rather than replacing the lazy cache");
    auto batch = make<DefinitionBatchWrite>();
    bool mocked = false;
    try { plan->invoke_write(batch); }
    catch (const std::logic_error &error) { mocked = std::string(error.what()) == "V2TableWriteExec.writeWithV2 is definition-only"; }
    check(mocked && batch->factory_calls == 0 && batch->commit_calls == 0 && batch->abort_calls == 0 &&
          base->commit_progress() && *base->commit_progress() == progress,
        "write mock refuses before batch factory/commit/abort, retaining previous progress");
    for (int attempt = 0; attempt < 2; ++attempt) {
        mocked = false;
        try { role->execute_collect(); }
        catch (const std::logic_error &error) { mocked = std::string(error.what()) == "V2TableWriteExec.writeWithV2 is definition-only"; }
        check(mocked, "public V2 collection retains exact write mock failure");
    }
    check(plan->calls() == 2 && base->commit_progress() && *base->commit_progress() == progress,
        "failed run is not cached as success or allowed to clear previous progress");
}

// Only control-flow fixtures. A supplied immutable completed empty result
// stands in for writeWithV2; no fixture starts a writer/Task or claims a commit.
class ExistingWriteState final : public e::PlanningHeapObject {
    using GCArgs = std::tuple<cppgc::Member<const e::CollectedPlanResult>>;
    friend struct c::NodeFactory<ExistingWriteState>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, e::CollectedPlanResult::Ptr rows) { return {access.member(rows)}; }
public:
    using Ptr = Borrow<ExistingWriteState>;
    ExistingWriteState(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::make_tuple(std::get<0>(args), std::vector<std::string>{}, 0, false, 0, 0)) {}
    e::CollectedPlanResult::Ptr rows() const { return e::CurrentAccess::get().local(fields_.get<0>()); }
    void record(std::string step) const { fields_.get<1>().push_back(std::move(step)); }
    std::vector<std::string> events() const { return fields_.get<1>(); }
    void reset(int failure = 0, bool delegate_mocks = false) const { fields_.get<1>().clear(); fields_.get<2>() = failure; fields_.get<3>() = delegate_mocks; }
    int failure() const { return fields_.get<2>(); }
    bool delegate_mocks() const { return fields_.get<3>(); }
    int &supported_calls() const { return fields_.get<4>(); }
    int &report_calls() const { return fields_.get<5>(); }
    void Trace(cppgc::Visitor *v) const override { PlanningHeapObject::Trace(v); fields_.Trace(v); }
private:
    mutable c::PlanningFields<cppgc::Member<const e::CollectedPlanResult>, std::vector<std::string>, int, bool, int, int> fields_;
};
class ExistingWriteProvider final : public c::connector::Write {
    using Metrics = std::vector<Borrow<c::connector::CustomMetric>>;
    using StoredMetrics = c::FieldCodec<Metrics>::Stored;
    using GCArgs = std::tuple<cppgc::Member<const ExistingWriteState>, cppgc::Member<const c::connector::BatchWrite>>;
    friend struct c::NodeFactory<ExistingWriteProvider>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, ExistingWriteState::Ptr state, c::connector::BatchWrite::Ptr batch) {
        return {access.member(state), access.member(batch)};
    }
public:
    ExistingWriteProvider(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : c::connector::Write(access), fields_(std::make_tuple(std::get<0>(args), std::get<1>(args), StoredMetrics{})) {}
    ExistingWriteState::Ptr state() const { return e::CurrentAccess::get().local(fields_.get<0>()); }
    c::connector::BatchWrite::Ptr to_batch() const override {
        auto value = state(); value->record("toBatch");
        if (value->failure() == 1) throw std::domain_error("toBatch failure");
        return e::CurrentAccess::get().local(fields_.get<1>());
    }
    Metrics supported_custom_metrics() const override {
        ++state()->supported_calls();
        auto access = e::CurrentAccess::get(); return c::FieldRead<StoredMetrics>::read(access, fields_.get<2>());
    }
    std::vector<Borrow<c::connector::CustomTaskMetric>> report_driver_metrics() const override { ++state()->report_calls(); return {}; }
    void set_metrics(Metrics metrics) const { auto access = e::CurrentAccess::get(); fields_.get<2>() = c::FieldCodec<Metrics>::store(access, metrics); }
    void Trace(cppgc::Visitor *v) const override { c::connector::Write::Trace(v); fields_.Trace(v); }
private:
    mutable c::PlanningFields<cppgc::Member<const ExistingWriteState>, cppgc::Member<const c::connector::BatchWrite>, StoredMetrics> fields_;
};
class ExistingWriteRefresh final : public e::UnitFunction0 {
    using GCArgs = std::tuple<cppgc::Member<const ExistingWriteState>>;
    friend struct c::NodeFactory<ExistingWriteRefresh>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, ExistingWriteState::Ptr state) { return {access.member(state)}; }
public:
    ExistingWriteRefresh(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnitFunction0(access), fields_(std::move(args)) {}
    void apply() const override {
        auto state = e::CurrentAccess::get().local(fields_.get<0>()); state->record("refresh");
        if (state->failure() == 4) throw std::domain_error("refresh failure");
    }
    void Trace(cppgc::Visitor *v) const override { UnitFunction0::Trace(v); fields_.Trace(v); }
private:
    c::PlanningFields<cppgc::Member<const ExistingWriteState>> fields_;
};
class ExistingWriteDefinition final : public e::datasources::v2::V2ExistingTableWriteExec {
    using Base = e::datasources::v2::V2ExistingTableWriteExec;
    struct GCArgs { GCBase base; PreparedSession session; PreparedExisting existing; cppgc::Member<const e::UnitFunction0> refresh; cppgc::Member<const ExistingWriteState> state; };
    friend struct c::NodeFactory<ExistingWriteDefinition>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, e::QueryExecutionSession::Ptr session, Ptr query,
            c::connector::Write::Ptr write, e::UnitFunction0::Ptr refresh, ExistingWriteState::Ptr state) {
        auto prepared_session = prepare_session(access, session);
        auto existing = prepare_existing(access, session, write);
        return {prepare_base(access, query), prepared_session, std::move(existing), access.member(refresh), access.member(state)};
    }
public:
    ExistingWriteDefinition(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access, std::move(args.base), args.session, std::move(args.existing)), fields_(std::make_tuple(args.refresh, args.state)) {}
    Ptr query() const override { return e::UnaryExecNode::child(); }
    c::connector::Write::Ptr write() const override { return prepared_write(); }
    e::UnitFunction0::Ptr refresh_cache() const override { return e::CurrentAccess::get().local(fields_.get<0>()); }
    ExistingWriteState::Ptr state() const { return e::CurrentAccess::get().local(fields_.get<1>()); }
    std::string node_name() const override { return "ExistingWriteDefinition"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    e::CollectedPlanResult::Ptr invoke_run() const { return Base::run(); }
    void Trace(cppgc::Visitor *v) const override { Base::Trace(v); fields_.Trace(v); }
protected:
    e::CollectedPlanResult::Ptr write_with_v2(c::connector::BatchWrite::Ptr batch) const override {
        auto value = state(); value->record("write");
        if (value->delegate_mocks()) return Base::write_with_v2(batch);
        if (value->failure() == 2) throw std::domain_error("write failure");
        return value->rows();
    }
    void post_driver_metrics() const override {
        auto value = state(); value->record("post");
        if (value->delegate_mocks()) { Base::post_driver_metrics(); return; }
        if (value->failure() == 3) throw std::domain_error("post failure");
    }
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("ExistingWriteDefinition child arity");
        return make<ExistingWriteDefinition>(session(), children[0], write(), refresh_cache(), state());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("ExistingWriteDefinition expressions");
        return copy_with_children({query()});
    }
    bool same_parameters(const e::SparkPlan &other) const override { return state() == static_cast<const ExistingWriteDefinition &>(other).state(); }
    size_t parameter_hash() const override { return e::CurrentAccess::get().identity_hash(state()); }
private:
    c::PlanningFields<cppgc::Member<const e::UnitFunction0>, cppgc::Member<const ExistingWriteState>> fields_;
};
class PartitionRoutingTable final : public c::Table, public c::SupportsPartitionManagement {
    struct GCArgs {}; friend struct c::NodeFactory<PartitionRoutingTable>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    PartitionRoutingTable(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : Table(access) {}
    std::string name() const override { return "partition-routing"; }
    c::PlanSchema schema() const override { return {{{"key", d::LogicalType::INTEGER, true, {}, {}}}}; }
    std::set<c::TableCapability> capabilities() const override { return {}; }
    c::PlanSchema partition_schema() const override { ++calls; return schema(); }
    void create_partition(Ident, const Properties &) const override { ++calls; throw std::logic_error("routing must not create partitions"); }
    bool drop_partition(Ident) const override { ++calls; throw std::logic_error("routing must not drop partitions"); }
    void replace_partition_metadata(Ident, const Properties &) const override { ++calls; throw std::logic_error("routing must not replace partition metadata"); }
    Properties load_partition_metadata(Ident) const override { ++calls; throw std::logic_error("routing must not load partition metadata"); }
    Idents list_partition_identifiers(const std::vector<std::string> &, Ident) const override { ++calls; throw std::logic_error("routing must not list partitions"); }
    void Trace(cppgc::Visitor *visitor) const override { Table::Trace(visitor); c::SupportsPartitionManagement::Trace(visitor); }
    mutable int calls = 0;
};
Borrow<c::LocalRelationData> partition_command_identity(const lemo::NativePlanningConnection &connection,
        const std::string &sql = "VALUES (7::INTEGER)") {
    auto result = connection.get()->Query(sql);
    if (result->HasError()) throw std::runtime_error(result->GetError());
    std::vector<d::unique_ptr<d::DataChunk>> chunks;
    std::vector<std::reference_wrapper<d::DataChunk>> references;
    while (auto chunk = result->Fetch()) chunks.push_back(std::move(chunk));
    for (auto &chunk : chunks) references.emplace_back(*chunk);
    return lemo::catalyst_local_relation_data(
        std::make_shared<lemo::NativeLocalRelationData>(connection, result->GetTypes(), references));
}
void partition_strategy_dispatch(Borrow<Session> session, const lemo::NativePlanningConnection &connection) {
    const auto active = session->activate_query();
    const auto strategy = make<e::datasources::v2::DataSourceV2Strategy>();
    const auto table = make<PartitionRoutingTable>();
    const auto catalog = make<DefinitionTableCatalog>("partition-catalog");
    const auto key = make<c::AttributeReference>("key", d::LogicalType::INTEGER);
    const auto target = make<c::ResolvedTable>(catalog, c::Identifier::of({"db"}, "t"), table, c::LogicalPlan::Attributes{key});
    const auto identity = partition_command_identity(connection);
    const auto spec = make<c::ResolvedPartitionSpec>(std::vector<std::string>{"key"}, identity);
    const auto only = [&](c::LogicalPlan::Ptr logical) {
        const auto candidates = strategy->apply(logical);
        check(candidates.size() == 1, "resolved partition command has one physical candidate");
        return candidates[0];
    };
    const c::partition_command_detail::Parts parts{spec, spec};
    const auto add = cast<e::datasources::v2::AddPartitionExec>(only(make<c::AddPartitions>(target, parts, true)));
    const auto drop = cast<e::datasources::v2::DropPartitionExec>(only(make<c::DropPartitions>(target, parts, true, true)));
    check(add && drop && add->table() == table && drop->table() == table && add->part_specs().size() == 2 &&
        add->part_specs()[0] == spec && add->part_specs()[1] == spec && drop->part_specs() == add->part_specs() &&
        add->ignore_if_exists() && drop->ignore_if_not_exists() && drop->purge() && add->refresh_cache() && drop->refresh_cache(),
        "partition add/drop routing preserves exact native identity occurrences, flags and callbacks");
    const auto rename = cast<e::datasources::v2::RenamePartitionExec>(only(make<c::RenamePartitions>(target, spec, spec)));
    const auto truncate = cast<e::datasources::v2::TruncatePartitionExec>(only(make<c::TruncatePartition>(target, spec)));
    check(rename && truncate && rename->table() == table && rename->from() == spec && rename->to() == spec &&
        truncate->part_spec() == spec && rename->refresh_cache() && truncate->refresh_cache() &&
        add->session() == session && drop->session() == session && rename->session() == session && truncate->session() == session,
        "partition rename/truncate routing preserves specs and active session without executing providers");
    const auto unresolved = make<c::UnresolvedPartitionSpec>(c::UnresolvedPartitionSpec::Spec{{"key", "7"}});
    check(strategy->apply(make<c::AddPartitions>(target, c::partition_command_detail::Parts{spec, unresolved}, false)).empty() &&
        strategy->apply(make<c::DropPartitions>(target, c::partition_command_detail::Parts{unresolved}, false, false)).empty() &&
        strategy->apply(make<c::RenamePartitions>(target, spec, unresolved)).empty() &&
        strategy->apply(make<c::TruncatePartition>(target, unresolved)).empty(),
        "unresolved partition specs decline before any partial physical candidate is produced");
    const auto show_command = make<c::ShowPartitions>(target, std::optional<c::PartitionSpec::Ref>{spec});
    const auto show_table_command = make<c::ShowTablePartition>(target, spec);
    const auto show = cast<e::datasources::v2::ShowPartitionsExec>(only(show_command));
    const auto show_table = cast<e::datasources::v2::ShowTablePartitionExec>(only(show_table_command));
    check(show && show_table && show->catalog() == catalog && show->table() == table &&
        show->partition_spec() && *show->partition_spec() == spec && show->output_attributes() == show_command->output() &&
        show_table->catalog() == catalog && show_table->table() == table && show_table->part_spec() == spec &&
        show_table->table_ident()->equals(*target->identifier()) && show_table->output_attributes() == show_table_command->output(),
        "partition SHOW routing preserves spec, catalog, table identifier and source output metadata");
    const auto all = cast<e::datasources::v2::ShowPartitionsExec>(only(make<c::ShowPartitions>(target, std::optional<c::PartitionSpec::Ref>{})));
    check(all && !all->partition_spec(), "SHOW PARTITIONS absent pattern remains absent");
    const auto copied = cast<e::datasources::v2::ShowPartitionsExec>(show->clone());
    check(copied && copied->partition_spec() == show->partition_spec() && copied->output_attributes() == show->output_attributes(),
        "partition SHOW cloning preserves native metadata fields");
    const auto formatter_missing = [&](auto physical, const std::string &name) {
        for (int attempt = 0; attempt < 2; ++attempt) {
            try { physical->execute_collect(); throw std::runtime_error("expected missing partition formatter"); }
            catch (const std::logic_error &error) {
                check(std::string(error.what()) == name + " native result formatting provider is not installed (definition-only translation)",
                    "partition SHOW explicitly refuses missing native formatter on every attempt");
            }
        }
    };
    formatter_missing(show, "ShowPartitionsExec");
    formatter_missing(show_table, "ShowTablePartitionExec");
    check(strategy->apply(make<c::ShowPartitions>(target, std::optional<c::PartitionSpec::Ref>{unresolved})).empty() &&
        strategy->apply(make<c::ShowTablePartition>(target, unresolved)).empty(), "unresolved partition SHOW spec declines");
    const auto no_partition_role = make<c::ResolvedTable>(catalog, target->identifier(), make<DefinitionTable>("plain"), c::LogicalPlan::Attributes{});
    check(strategy->apply(make<c::AddPartitions>(no_partition_role, parts, false)).empty() &&
        strategy->apply(make<c::DropPartitions>(no_partition_role, parts, false, false)).empty() &&
        strategy->apply(make<c::RenamePartitions>(no_partition_role, spec, spec)).empty() &&
        strategy->apply(make<c::ShowPartitions>(no_partition_role, std::optional<c::PartitionSpec::Ref>{})).empty(),
        "Add/Drop/Rename/ShowPartitions decline tables without partition management role");
    rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(make<c::TruncatePartition>(no_partition_role, spec)); });
    rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(make<c::ShowTablePartition>(no_partition_role, spec)); });
    check(table->calls == 0, "partition strategy does not consult partition schema, metadata or mutation provider");
}

class SinglePartitionMutationTable final : public c::Table, public c::SupportsPartitionManagement {
    struct GCArgs { cppgc::Member<const c::LocalRelationData> identity; };
    friend struct c::NodeFactory<SinglePartitionMutationTable>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Ident identity) { return {access.member(identity)}; }
public:
    SinglePartitionMutationTable(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : Table(access), identity_(args.identity) {}
    std::string name() const override { return "single-partition"; }
    c::PlanSchema schema() const override {
        c::PlanSchema result{{{"key", d::LogicalType::INTEGER, true, {}, {}}}};
        if (multi_column_schema) result.fields.push_back({"payload", d::LogicalType::VARCHAR, true, {}, {}});
        return result;
    }
    std::set<c::TableCapability> capabilities() const override { return {}; }
    c::PlanSchema partition_schema() const override { return schema(); }
    bool partition_exists(Ident ident) const override { validate(ident); ++exists_calls; return exists; }
    void create_partition(Ident ident, const Properties &properties) const override {
        validate(ident); ++creates;
        const auto expected = location_mode == 0 ? Properties{} :
            Properties{{"location", location_mode == 1 ? "file:///partition" : ""}};
        check(properties == expected, "single create distinguishes absent, explicit and empty location properties");
        if (fail_provider) throw std::domain_error("partition create failure");
        exists = true;
    }
    bool drop_partition(Ident ident) const override {
        validate(ident); ++drops;
        if (fail_provider) throw std::domain_error("partition drop failure");
        if (changed) exists = false;
        return changed;
    }
    bool purge_partition(Ident ident) const override { validate(ident); ++purges; if (changed) exists = false; return changed; }
    bool rename_partition(Ident from, Ident to) const override {
        validate(from); c::SupportsPartitionManagement::validate_partition_ident(to, schema()); ++renames;
        last_destination_ = c::CurrentAccess::get().member(to);
        if (fail_provider) throw std::domain_error("partition rename failure");
        return changed;
    }
    bool truncate_partition(Ident ident) const override {
        validate(ident); ++truncates;
        if (fail_provider) throw std::domain_error("partition truncate failure");
        return changed;
    }
    Ident last_destination() const { return c::CurrentAccess::get().local(last_destination_); }
    void replace_partition_metadata(Ident, const Properties &) const override { throw std::logic_error("unused metadata replace"); }
    Properties load_partition_metadata(Ident) const override { throw std::logic_error("unused metadata read"); }
    Idents list_partition_identifiers(const std::vector<std::string> &, Ident) const override { throw std::logic_error("unused partition list"); }
    void Trace(cppgc::Visitor *visitor) const override { Table::Trace(visitor); c::SupportsPartitionManagement::Trace(visitor); visitor->Trace(identity_); visitor->Trace(last_destination_); }
    mutable bool exists = false, changed = true, fail_provider = false, multi_column_schema = false;
    mutable int creates = 0, drops = 0, purges = 0, exists_calls = 0, renames = 0, truncates = 0, location_mode = 1;
private:
    void validate(Ident ident) const {
        check(ident == c::CurrentAccess::get().local(identity_), "provider receives exact native identity");
        c::SupportsPartitionManagement::validate_partition_ident(ident, schema());
    }
    cppgc::Member<const c::LocalRelationData> identity_;
    mutable cppgc::Member<const c::LocalRelationData> last_destination_;
};
void single_partition_mutation_contracts(Borrow<Session> session, const lemo::NativePlanningConnection &connection) {
    const auto identity = partition_command_identity(connection);
    const auto spec = make<c::ResolvedPartitionSpec>(std::vector<std::string>{"key"}, identity,
        std::optional<std::string>{"file:///partition"});
    using Specs = std::vector<Borrow<c::ResolvedPartitionSpec>>;
    const auto error_is = [&](auto action, const std::string &condition, const std::string &state) {
        try { action(); throw std::runtime_error("expected partition AnalysisException"); }
        catch (const c::AnalysisException &error) {
            check(error.condition == condition && error.sql_state == state && error.parameters.at("tableName") == "single-partition",
                "partition mutation preserves structured error identity");
        }
    };
    const auto table = make<SinglePartitionMutationTable>(identity);
    const auto refresh = make<DefinitionUnitFunction>(make<DefinitionTableCatalog>("refresh"));
    const auto add = make<e::datasources::v2::AddPartitionExec>(session, table, Specs{spec}, false, refresh);
    const auto added = add->execute_collect();
    check(added->row_count() == 0 && add->execute_collect() == added && table->creates == 1 && refresh->calls == 1,
        "single Add executes and refreshes once; successful empty result is cached");
    error_is([&] { make<e::datasources::v2::AddPartitionExec>(session, table, Specs{spec}, false, refresh)->execute_collect(); },
        "PARTITIONS_ALREADY_EXIST", "428FT");
    make<e::datasources::v2::AddPartitionExec>(session, table, Specs{spec}, true, refresh)->execute_collect();
    check(table->creates == 1 && refresh->calls == 1, "IF NOT EXISTS existing partition is a no-op");
    const auto drop = make<e::datasources::v2::DropPartitionExec>(session, table, Specs{spec}, false, false, refresh);
    const auto dropped = drop->execute_collect();
    check(dropped->row_count() == 0 && drop->execute_collect() == dropped && table->drops == 1 && table->purges == 0 && refresh->calls == 2,
        "single Drop chooses drop not purge and caches success");
    error_is([&] { make<e::datasources::v2::DropPartitionExec>(session, table, Specs{spec}, false, false, refresh)->execute_collect(); },
        "PARTITIONS_NOT_FOUND", "428FT");
    make<e::datasources::v2::DropPartitionExec>(session, table, Specs{spec}, true, true, refresh)->execute_collect();
    check(table->purges == 0 && refresh->calls == 2, "IF EXISTS absent partition skips purge and refresh");
    table->exists = true; table->changed = false;
    make<e::datasources::v2::DropPartitionExec>(session, table, Specs{spec}, false, true, refresh)->execute_collect();
    check(table->purges == 1 && refresh->calls == 2 && table->exists, "provider false alteration skips refresh");
    table->changed = true;
    make<e::datasources::v2::DropPartitionExec>(session, table, Specs{spec}, false, true, refresh)->execute_collect();
    check(table->purges == 2 && table->drops == 1 && refresh->calls == 3 && !table->exists, "purge true refreshes once");
    table->fail_provider = true;
    const auto retry_add = make<e::datasources::v2::AddPartitionExec>(session, table, Specs{spec}, true, refresh);
    rejects<std::domain_error>([&] { retry_add->execute_collect(); });
    check(!table->exists && refresh->calls == 3, "provider create failure skips refresh");
    table->fail_provider = false;
    retry_add->execute_collect();
    check(table->creates == 3 && refresh->calls == 4, "provider failure does not publish cached success and can retry");
    table->fail_provider = true;
    const auto retry_drop = make<e::datasources::v2::DropPartitionExec>(session, table, Specs{spec}, true, false, refresh);
    rejects<std::domain_error>([&] { retry_drop->execute_collect(); });
    check(table->exists && refresh->calls == 4, "provider drop failure skips refresh");
    table->fail_provider = false; refresh->reject_apply = true;
    rejects<std::domain_error>([&] { retry_drop->execute_collect(); });
    check(!table->exists && refresh->calls == 5, "refresh failure occurs after provider drop without rollback");
    refresh->reject_apply = false;
    retry_drop->execute_collect();
    check(table->drops == 3 && refresh->calls == 5, "retry rechecks provider state and IF EXISTS skips already removed partition");
    error_is([&] { make<e::datasources::v2::AddPartitionExec>(session, table, Specs{spec, spec}, false, refresh)->execute_collect(); },
        "_LEGACY_ERROR_TEMP_2241", "0A000");
    table->exists = true;
    error_is([&] { make<e::datasources::v2::DropPartitionExec>(session, table, Specs{spec, spec}, false, false, refresh)->execute_collect(); },
        "_LEGACY_ERROR_TEMP_2243", "0A000");
    check(table->creates == 3 && table->drops == 3 && refresh->calls == 5, "multi-partition calls require atomic capability before mutations");
    const auto exists_before = table->exists_calls;
    make<e::datasources::v2::AddPartitionExec>(session, table, Specs{}, false, refresh)->execute_collect();
    make<e::datasources::v2::DropPartitionExec>(session, table, Specs{}, false, false, refresh)->execute_collect();
    check(table->exists_calls == exists_before && table->creates == 3 && table->drops == 3 && refresh->calls == 5,
        "empty Add/Drop specs complete without existence reads, mutation or refresh");
    table->exists = false; table->location_mode = 0;
    const auto no_location = make<c::ResolvedPartitionSpec>(std::vector<std::string>{"key"}, identity);
    make<e::datasources::v2::AddPartitionExec>(session, table, Specs{no_location}, false, refresh)->execute_collect();
    table->exists = false; table->location_mode = 2;
    const auto empty_location = make<c::ResolvedPartitionSpec>(std::vector<std::string>{"key"}, identity, std::optional<std::string>{""});
    make<e::datasources::v2::AddPartitionExec>(session, table, Specs{empty_location}, false, refresh)->execute_collect();
    check(table->creates == 5 && refresh->calls == 7, "both location absence and explicit empty string reach provider without normalization");

}

void rename_truncate_partition_contracts(Borrow<Session> session, const lemo::NativePlanningConnection &connection) {
    const auto identity = partition_command_identity(connection);
    const auto destination = partition_command_identity(connection, "VALUES (8::INTEGER)");
    const auto from = make<c::ResolvedPartitionSpec>(std::vector<std::string>{"key"}, identity);
    const auto to = make<c::ResolvedPartitionSpec>(std::vector<std::string>{"key"}, destination);
    const auto table = make<SinglePartitionMutationTable>(identity);
    const auto refresh = make<DefinitionUnitFunction>(make<DefinitionTableCatalog>("refresh"));
    table->changed = false;
    const auto unchanged = make<e::datasources::v2::RenamePartitionExec>(session, table, from, to, refresh);
    const auto empty = unchanged->execute_collect();
    check(empty->row_count() == 0 && unchanged->execute_collect() == empty && table->renames == 1 &&
        table->last_destination() == destination && refresh->calls == 0, "rename false retains native destination and caches success without refresh");
    table->changed = true; table->fail_provider = true;
    const auto retry_rename = make<e::datasources::v2::RenamePartitionExec>(session, table, from, to, refresh);
    rejects<std::domain_error>([&] { retry_rename->execute_collect(); });
    check(table->renames == 2 && refresh->calls == 0, "rename provider failure skips refresh");
    table->fail_provider = false; refresh->reject_apply = true;
    rejects<std::domain_error>([&] { retry_rename->execute_collect(); });
    check(table->renames == 3 && refresh->calls == 1, "rename refresh failure follows successful provider call");
    refresh->reject_apply = false;
    const auto renamed = retry_rename->execute_collect();
    check(retry_rename->execute_collect() == renamed && table->renames == 4 && refresh->calls == 2,
        "rename retry repeats provider call; only completed success is cached");
    table->changed = false;
    make<e::datasources::v2::TruncatePartitionExec>(session, table, from, refresh)->execute_collect();
    check(table->truncates == 1 && refresh->calls == 2, "full truncate provider false skips refresh");
    table->changed = true; table->fail_provider = true;
    const auto retry_truncate = make<e::datasources::v2::TruncatePartitionExec>(session, table, from, refresh);
    rejects<std::domain_error>([&] { retry_truncate->execute_collect(); });
    check(table->truncates == 2 && refresh->calls == 2, "truncate provider failure skips refresh");
    table->fail_provider = false;
    const auto truncated = retry_truncate->execute_collect();
    check(truncated->row_count() == 0 && retry_truncate->execute_collect() == truncated && table->truncates == 3 && refresh->calls == 3,
        "full truncate retries provider failure and caches completed empty result");
    const auto wrong_type = make<c::ResolvedPartitionSpec>(std::vector<std::string>{"key"},
        partition_command_identity(connection, "VALUES ('wrong'::VARCHAR)"));
    rejects<std::invalid_argument>([&] { make<e::datasources::v2::TruncatePartitionExec>(session, table, wrong_type, refresh)->execute_collect(); });
    const auto wrong_width = make<c::ResolvedPartitionSpec>(std::vector<std::string>{"key"},
        partition_command_identity(connection, "VALUES (9::INTEGER, 'extra'::VARCHAR)"));
    rejects<std::invalid_argument>([&] { make<e::datasources::v2::TruncatePartitionExec>(session, table, wrong_width, refresh)->execute_collect(); });
    table->multi_column_schema = true;
    const auto partial = from;
    try {
        make<e::datasources::v2::TruncatePartitionExec>(session, table, partial, refresh)->execute_collect();
        throw std::runtime_error("partial truncate must require atomic capability");
    } catch (const c::AnalysisException &error) {
        check(error.condition == "_LEGACY_ERROR_TEMP_2244" && error.sql_state == "0A000",
            "partial truncate preserves atomic-capability refusal identity");
    }
    check(table->truncates == 3 && refresh->calls == 3, "invalid full identity and unsupported partial truncate refuse before mutation/refresh");
}

class AtomicPartitionMutationTable final : public c::Table, public c::SupportsAtomicPartitionManagement {
    using StoredIds = c::FieldCodec<Idents>::Stored;
    using Fields = c::PlanningFields<StoredIds, StoredIds, StoredIds, cppgc::Member<const c::LocalRelationData>>;
    struct GCArgs { Fields fields; }; friend struct c::NodeFactory<AtomicPartitionMutationTable>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Idents ids, Ident partial) {
        if (ids.size() != 2 || !partial) throw std::invalid_argument("atomic partition fixture requires two identities and a partial identity");
        return {Fields(std::make_tuple(c::FieldCodec<Idents>::store(access, ids), c::FieldCodec<Idents>::store(access, ids),
            StoredIds{}, access.member(partial)))};
    }
public:
    AtomicPartitionMutationTable(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : Table(access), fields_(std::move(args.fields)) {}
    std::string name() const override { return "atomic-partitions"; }
    c::PlanSchema schema() const override {
        return {{{"key", d::LogicalType::INTEGER, true, {}, {}}, {"payload", d::LogicalType::VARCHAR, true, {}, {}}}};
    }
    std::set<c::TableCapability> capabilities() const override { return {}; }
    c::PlanSchema partition_schema() const override { return schema(); }
    Idents ids() const { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredIds>::read(access, fields_.get<0>()); }
    Idents observed() const { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredIds>::read(access, fields_.get<2>()); }
    void set_listed(Idents ids) const { auto access = c::CurrentAccess::get(); fields_.get<1>() = c::FieldCodec<Idents>::store(access, ids); }
    bool partition_exists(Ident ident) const override { return (present_mask & (1 << index(ident))) != 0; }
    void create_partitions(const Idents &values, const std::vector<Properties> &properties) const override {
        ++creates; observe(values);
        check(properties.size() == values.size(), "atomic create property/identity order has equal arity");
        for (size_t i = 0; i < values.size(); ++i) {
            const auto expected = index(values[i]) == 0 ? Properties{{"location", "file:///first"}} : Properties{};
            check(properties[i] == expected, "atomic create preserves location presence by identity");
        }
        if (fail_provider) throw std::domain_error("atomic create failure");
        for (auto ident : values) present_mask |= 1 << index(ident);
    }
    bool drop_partitions(const Idents &values) const override { ++drops; return remove(values); }
    bool purge_partition(Ident ident) const override { return purge_partitions({ident}); }
    bool purge_partitions(const Idents &values) const override { ++purges; return remove(values); }
    bool truncate_partitions(const Idents &values) const override {
        ++truncates; observe(values);
        if (fail_provider) throw std::domain_error("atomic truncate failure");
        return changed;
    }
    void replace_partition_metadata(Ident, const Properties &) const override { throw std::logic_error("unused metadata replacement"); }
    Properties load_partition_metadata(Ident) const override { throw std::logic_error("unused metadata read"); }
    Idents list_partition_identifiers(const std::vector<std::string> &names, Ident partial) const override {
        ++lists;
        check(names == std::vector<std::string>{"key"} && partial == c::CurrentAccess::get().local(fields_.get<3>()),
            "partial truncate lists using exact native partial identity and names");
        auto access = c::CurrentAccess::get();
        return c::FieldRead<StoredIds>::read(access, fields_.get<1>());
    }
    void Trace(cppgc::Visitor *visitor) const override { Table::Trace(visitor); c::SupportsAtomicPartitionManagement::Trace(visitor); fields_.Trace(visitor); }
    mutable int present_mask = 0, creates = 0, drops = 0, purges = 0, truncates = 0, lists = 0;
    mutable bool fail_provider = false, changed = true;
private:
    int index(Ident ident) const {
        c::SupportsPartitionManagement::validate_partition_ident(ident, schema());
        const auto known = ids();
        for (size_t i = 0; i < known.size(); ++i) if (known[i] == ident) return static_cast<int>(i);
        throw std::logic_error("unexpected atomic partition identity");
    }
    void observe(const Idents &values) const {
        for (auto ident : values) (void)index(ident);
        auto access = c::CurrentAccess::get();
        fields_.get<2>() = c::FieldCodec<Idents>::store(access, values);
    }
    bool remove(const Idents &values) const {
        observe(values);
        if (fail_provider) throw std::domain_error("atomic removal failure");
        if (changed) for (auto ident : values) present_mask &= ~(1 << index(ident));
        return changed;
    }
    mutable Fields fields_;
};
void atomic_partition_mutation_contracts(Borrow<Session> session, const lemo::NativePlanningConnection &connection) {
    using Idents = c::SupportsPartitionManagement::Idents;
    using Specs = std::vector<Borrow<c::ResolvedPartitionSpec>>;
    const auto first = partition_command_identity(connection, "VALUES (7::INTEGER, 'a'::VARCHAR)");
    const auto second = partition_command_identity(connection, "VALUES (8::INTEGER, 'b'::VARCHAR)");
    const auto partial = partition_command_identity(connection);
    const auto table = make<AtomicPartitionMutationTable>(Idents{first, second}, partial);
    const auto names = std::vector<std::string>{"key", "payload"};
    const auto first_spec = make<c::ResolvedPartitionSpec>(names, first, std::optional<std::string>{"file:///first"});
    const auto second_spec = make<c::ResolvedPartitionSpec>(names, second);
    const Specs reversed{second_spec, first_spec};
    const auto refresh = make<DefinitionUnitFunction>(make<DefinitionTableCatalog>("refresh"));
    table->fail_provider = true;
    const auto add = make<e::datasources::v2::AddPartitionExec>(session, table, reversed, true, refresh);
    rejects<std::domain_error>([&] { add->execute_collect(); });
    check(table->creates == 1 && table->present_mask == 0 && refresh->calls == 0, "atomic create failure does not refresh or cache success");
    table->fail_provider = false;
    const auto added = add->execute_collect();
    check(add->execute_collect() == added && table->creates == 2 && table->present_mask == 3 &&
        table->observed() == Idents{second, first} && refresh->calls == 1, "multi Add preserves native input order and caches completed success");
    table->present_mask = 1;
    rejects<c::AnalysisException>([&] { make<e::datasources::v2::AddPartitionExec>(session, table, reversed, false, refresh)->execute_collect(); });
    check(table->creates == 2 && table->present_mask == 1, "existing partition refusal prevents mutation of other absent partition");
    make<e::datasources::v2::AddPartitionExec>(session, table, reversed, true, refresh)->execute_collect();
    check(table->creates == 3 && table->observed() == Idents{second} && refresh->calls == 2, "IF NOT EXISTS filters existing identities before provider call");
    table->present_mask = 1;
    rejects<c::AnalysisException>([&] { make<e::datasources::v2::DropPartitionExec>(session, table, reversed, false, false, refresh)->execute_collect(); });
    check(table->drops == 0 && table->present_mask == 1, "missing partition refusal prevents dropping existing identities");
    make<e::datasources::v2::DropPartitionExec>(session, table, reversed, true, false, refresh)->execute_collect();
    check(table->drops == 1 && table->observed() == Idents{first} && refresh->calls == 3, "IF EXISTS filters absent identities before drop");
    table->present_mask = 3; table->changed = false;
    make<e::datasources::v2::DropPartitionExec>(session, table, reversed, false, true, refresh)->execute_collect();
    check(table->purges == 1 && table->drops == 1 && refresh->calls == 3 && table->present_mask == 3,
        "multi purge false does not substitute drop or refresh");
    table->changed = true; table->fail_provider = true;
    const auto purge = make<e::datasources::v2::DropPartitionExec>(session, table, reversed, true, true, refresh);
    rejects<std::domain_error>([&] { purge->execute_collect(); });
    check(refresh->calls == 3 && table->present_mask == 3, "atomic purge failure skips refresh");
    table->fail_provider = false; refresh->reject_apply = true;
    rejects<std::domain_error>([&] { purge->execute_collect(); });
    check(table->present_mask == 0 && refresh->calls == 4, "refresh failure follows successful atomic removal");
    refresh->reject_apply = false;
    purge->execute_collect();
    check(table->purges == 3 && refresh->calls == 4, "retry IF EXISTS sees provider state and skips already removed batch");
    const auto partial_spec = make<c::ResolvedPartitionSpec>(std::vector<std::string>{"key"}, partial);
    const auto truncate = make<e::datasources::v2::TruncatePartitionExec>(session, table, partial_spec, refresh);
    table->set_listed({second, first}); table->fail_provider = true;
    rejects<std::domain_error>([&] { truncate->execute_collect(); });
    check(table->lists == 1 && table->truncates == 1 && refresh->calls == 4, "partial truncate failure skips refresh");
    table->fail_provider = false;
    const auto truncated = truncate->execute_collect();
    check(truncate->execute_collect() == truncated && table->lists == 2 && table->truncates == 2 &&
        table->observed() == Idents{second, first} && refresh->calls == 5, "partial truncate validates listed full identities and preserves order");
    const auto wrong_width = partial;
    const auto wrong_type = partition_command_identity(connection, "VALUES (9::BIGINT, 'x'::VARCHAR)");
    for (auto malformed : Idents{wrong_width, wrong_type, c::SupportsPartitionManagement::Ident{}}) {
        table->set_listed({first, malformed});
        rejects<std::invalid_argument>([&] { make<e::datasources::v2::TruncatePartitionExec>(session, table, partial_spec, refresh)->execute_collect(); });
        check(table->truncates == 2 && refresh->calls == 5, "all listed identities validate before atomic truncate, including after a valid prefix");
    }
    table->set_listed({}); table->changed = false;
    make<e::datasources::v2::TruncatePartitionExec>(session, table, partial_spec, refresh)->execute_collect();
    check(table->truncates == 3 && table->observed().empty() && refresh->calls == 5,
        "empty listing still reaches atomic provider; false alteration skips refresh");
    table->present_mask = 3; table->changed = true;
    const auto drop = make<e::datasources::v2::DropPartitionExec>(session, table, reversed, false, false, refresh);
    const auto dropped = drop->execute_collect();
    check(drop->execute_collect() == dropped && table->drops == 2 && table->purges == 3 && table->present_mask == 0 &&
        table->observed() == Idents{second, first} && refresh->calls == 6,
        "multi Drop uses atomic drop rather than purge, preserves order and caches success");
}

void view_metadata_strategy_dispatch(Borrow<Session> session) {
    const auto active = session->activate_query();
    const auto strategy = make<e::datasources::v2::DataSourceV2Strategy>();
    const auto catalog = make<DefinitionCatalog>("spark_catalog");
    const auto metadata = [](c::TableIdentifier name) {
        return c::CatalogTable(std::move(name), c::CatalogTableType::VIEW, c::CatalogStorageFormat{},
            c::PlanSchema{}, {}, {}, {}, "owner", 0, 0, "", {}, {}, {}, {}, {}, {}, false, true, {}, {});
    };
    const c::TableIdentifier persistent_name("v.a`b", "MiXed", "spark_catalog");
    const auto persistent = make<c::ResolvedPersistentView>(catalog, c::Identifier::of({"MiXed"}, "v.a`b"), metadata(persistent_name));
    const c::TableIdentifier local_name("local_view");
    const c::TableIdentifier global_name("global_view", "global_temp");
    const auto local = make<c::ResolvedTempView>(c::Identifier::of({}, "local_view"), metadata(local_name));
    const auto global = make<c::ResolvedTempView>(c::Identifier::of({"global_temp"}, "global_view"), metadata(global_name));
    const std::map<std::string, std::string> properties{{"kept", "MiXed"}, {"empty", ""}};
    const std::vector<std::string> keys{"kept", "kept", "empty"};
    const auto only = [&](c::LogicalPlan::Ptr logical) {
        const auto candidates = strategy->apply(logical);
        check(candidates.size() == 1, "resolved view metadata command has one physical candidate");
        const auto physical = cast<cmd::ExecutedCommandExec>(candidates[0]);
        check(physical && physical->session() == session, "view metadata command retains active Session");
        return physical;
    };
    for (const auto &entry : std::vector<std::pair<c::LogicalPlan::Ptr, c::TableIdentifier>>{
            {persistent, persistent_name}, {local, local_name}, {global, global_name}}) {
        const auto bound = cast<cmd::AlterViewSchemaBindingCommand>(only(make<c::AlterViewSchemaBinding>(entry.first, c::ViewSchemaMode::Binding))->cmd());
        check(bound && bound->name() == entry.second && bound->view_schema_mode() == c::ViewSchemaMode::Binding,
            "view binding dispatch preserves persistent/local/global identity without introducing a temporary catalog");
        const auto set = cast<cmd::AlterTableSetPropertiesCommand>(only(make<c::SetViewProperties>(entry.first, properties))->cmd());
        check(set && set->is_view() && set->table_name() == entry.second && set->properties() == properties,
            "view SET PROPERTIES retains raw properties and explicit view role");
        const auto unset = cast<cmd::AlterTableUnsetPropertiesCommand>(only(make<c::UnsetViewProperties>(entry.first, keys, true))->cmd());
        check(unset && unset->is_view() && unset->table_name() == entry.second && unset->prop_keys() == keys && unset->if_exists(),
            "view UNSET preserves duplicate key order and IF EXISTS");
    }
    const auto reject_all = [&](c::LogicalPlan::Ptr target) {
        rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(make<c::AlterViewSchemaBinding>(target, c::ViewSchemaMode::Binding)); });
        rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(make<c::SetViewProperties>(target, properties)); });
        rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(make<c::UnsetViewProperties>(target, keys, false)); });
    };
    reject_all(make<c::ResolvedPersistentView>(make<DefinitionCatalog>("external"), c::Identifier::of({"db"}, "view"),
        metadata(c::TableIdentifier("view", "db", "external"))));
    reject_all(make<c::ResolvedPersistentView>(catalog, c::Identifier::of({"a", "b"}, "view"), metadata(persistent_name)));
    reject_all(make<c::ResolvedTempView>(c::Identifier::of({"a", "b"}, "view"), metadata(local_name)));
    const auto unresolved = make<c::UnresolvedView>(std::vector<std::string>{"view"}, "ALTER VIEW", true);
    check(strategy->apply(make<c::AlterViewSchemaBinding>(unresolved, c::ViewSchemaMode::Binding)).empty() &&
        strategy->apply(make<c::SetViewProperties>(unresolved, properties)).empty() &&
        strategy->apply(make<c::UnsetViewProperties>(unresolved, keys, false)).empty(), "view metadata strategy declines unresolved view targets");
}

void persistent_function_strategy_dispatch(Borrow<Session> session) {
    const auto active = session->activate_query();
    auto access = e::CurrentAccess::get();
    const auto strategy = make<e::datasources::v2::DataSourceV2Strategy>();
    const auto catalog = make<DefinitionFunctionCatalog>("spark_catalog");
    const auto id = c::Identifier::of({"MiXed"}, "f.a`b");
    const auto name = make<c::ResolvedIdentifier>(catalog, id);
    const std::vector<c::FunctionResource> resources{{c::FunctionResourceType::FILE, u"file:///Mixed path"},
        {c::FunctionResourceType::JAR, u"file:///f.jar"}};
    const auto declaration = make<c::CreateFunction>(name, "example.Function", resources, true, false);
    const auto only = [&](c::LogicalPlan::Ptr logical) {
        const auto candidates = strategy->apply(logical);
        check(candidates.size() == 1, "resolved persistent function command has one candidate");
        const auto physical = cast<cmd::ExecutedCommandExec>(candidates[0]);
        check(physical && physical->session() == session, "function command retains active Session");
        return physical;
    };
    const auto created = cast<cmd::CreateFunctionCommand>(only(declaration)->cmd());
    const std::vector<std::string> parts{"spark_catalog", "MiXed", "f.a`b"};
    check(created && created->identifier().name_parts() == parts && created->function_class_name() == "example.Function" &&
        created->resources() == resources && !created->is_temp() && created->ignore_if_exists() && !created->replace(),
        "persistent CREATE FUNCTION retains raw qualified identifier, class/resources and flags");
    const auto info = make<c::ExpressionInfo>(std::optional<std::string>{"example.Function"}, std::string{"f.a`b"});
    const auto function = make<c::V1Function>(info);
    const auto persistent = make<c::ResolvedPersistentFunc>(access.cast<const c::FunctionCatalog>(catalog), id, function);
    const auto dropped = cast<cmd::DropFunctionCommand>(only(make<c::DropFunction>(persistent, true))->cmd());
    check(dropped && dropped->identifier().name_parts() == parts && dropped->if_exists() && !dropped->is_temp(),
        "persistent DROP FUNCTION retains qualified identity and IF EXISTS without becoming temporary");
    const auto refreshed = cast<cmd::RefreshFunctionCommand>(only(make<c::RefreshFunction>(persistent))->cmd());
    check(refreshed && refreshed->database_name() == std::optional<std::string>{"MiXed"} && refreshed->function_name() == "f.a`b",
        "REFRESH FUNCTION retains resolved raw database and function name");
    const auto external = make<DefinitionFunctionCatalog>("external");
    const auto external_function = make<c::ResolvedPersistentFunc>(access.cast<const c::FunctionCatalog>(external), id, function);
    rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(make<c::CreateFunction>(make<c::ResolvedIdentifier>(external, id),
        "example.Function", resources, false, false)); });
    rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(make<c::DropFunction>(external_function, false)); });
    rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(make<c::RefreshFunction>(external_function)); });
    for (const auto &ns : std::vector<std::vector<std::string>>{{}, {"a", "b"}}) {
        const auto invalid_id = c::Identifier::of(ns, "f.a`b");
        const auto invalid_function = make<c::ResolvedPersistentFunc>(access.cast<const c::FunctionCatalog>(catalog), invalid_id, function);
        rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(make<c::CreateFunction>(make<c::ResolvedIdentifier>(catalog, invalid_id),
            "example.Function", resources, false, false)); });
        rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(make<c::DropFunction>(invalid_function, false)); });
        rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(make<c::RefreshFunction>(invalid_function)); });
    }
    const auto unresolved = make<c::UnresolvedFunctionName>(std::vector<std::string>{"f"}, "FUNCTION", true, std::optional<std::string>{});
    check(strategy->apply(make<c::CreateFunction>(unresolved, "example.Function", resources, false, false)).empty() &&
        strategy->apply(make<c::DropFunction>(unresolved, false)).empty() && strategy->apply(make<c::RefreshFunction>(unresolved)).empty(),
        "function strategy declines unresolved identifiers instead of loading or executing a function");
}

void unsupported_v2_command_routes(Borrow<Session> session) {
    const auto active = session->activate_query();
    const auto strategy = make<e::datasources::v2::DataSourceV2Strategy>();
    const auto catalog = make<DefinitionTableCatalog>("unsupported-v2");
    const auto table = make<PartitionRoutingTable>();
    const auto target = make<c::ResolvedTable>(catalog, c::Identifier::of({"db"}, "table"), table,
        c::LogicalPlan::Attributes{make<c::AttributeReference>("key", d::LogicalType::INTEGER, true)});
    const auto commands = [&](c::LogicalPlan::Ptr relation) {
        using Entry = std::pair<c::LogicalPlan::Ptr, std::string>;
        return std::vector<Entry>{
            {make<c::AnalyzeTable>(relation, std::map<std::string, std::optional<std::string>>{}, false), "ANALYZE TABLE is not supported for V2 tables"},
            {make<c::AnalyzeColumn>(relation, std::optional<std::vector<std::string>>{}, true), "ANALYZE TABLE is not supported for V2 tables"},
            {make<c::SetTableSerDeProperties>(relation, std::optional<std::string>{"example.SerDe"},
                std::optional<std::map<std::string, std::string>>{}, std::optional<std::map<std::string, std::string>>{}),
                "ALTER TABLE SET SERDE PROPERTIES is not supported for V2 tables"},
            {make<c::RecoverPartitions>(relation), "ALTER TABLE RECOVER PARTITIONS is not supported for V2 tables"},
            {make<c::LoadData>(relation, "/not-opened-by-planning", true, false,
                std::optional<std::map<std::string, std::string>>{}), "LOAD DATA is not supported for V2 tables"},
            {make<c::RepairTable>(relation, true, true), "REPAIR TABLE is not supported for V2 tables"}};
    };
    for (const auto &entry : commands(target)) {
        try { strategy->apply(entry.first); throw std::runtime_error("unsupported V2 command did not refuse"); }
        catch (const e::UnsupportedQueryExecutionPath &error) {
            check(std::string(error.what()).find(entry.second) != std::string::npos,
                "unsupported V2 command reports its specific capability instead of an empty successful candidate");
        }
    }
    const auto unresolved = make<c::UnresolvedTable>(std::vector<std::string>{"db", "table"}, "COMMAND");
    for (const auto &entry : commands(unresolved))
        check(strategy->apply(entry.first).empty(), "unresolved command remains available for later resolution instead of rejecting as resolved V2");
    check(table->calls == 0 && catalog->calls == 0, "unsupported V2 command routes refuse before any provider access");
}

void table_description_strategy_dispatch(Borrow<Session> original) {
    const auto session = make<Session>(original->native_rdd_backend());
    const auto active = session->activate_query();
    const auto strategy = make<e::datasources::v2::DataSourceV2Strategy>();
    const auto catalog = make<DefinitionTableCatalog>("describe-catalog");
    const auto table = make<PartitionRoutingTable>();
    const auto key = make<c::AttributeReference>("key", d::LogicalType::INTEGER, true);
    const auto target = make<c::ResolvedTable>(catalog, c::Identifier::of({"MiXed", "db"}, "table"), table,
        c::LogicalPlan::Attributes{key});
    const auto only = [&](c::LogicalPlan::Ptr logical) {
        const auto candidates = strategy->apply(logical);
        check(candidates.size() == 1, "resolved table metadata command has one candidate");
        return candidates[0];
    };
    const auto description = make<c::DescribeRelation>(target, c::DescribeRelation::PartitionSpec{}, true);
    const auto described = cast<e::datasources::v2::DescribeTableExec>(only(description));
    check(described && described->table() == table && described->is_extended() && described->session() == session &&
        described->output() == description->output(), "DESCRIBE TABLE preserves table, extended flag and original output identities");
    const auto column_description = make<c::DescribeColumn>(target, key, true);
    const auto column = cast<e::datasources::v2::DescribeColumnExec>(only(column_description));
    check(column && column->table() == table && column->column() == key && column->is_extended() &&
        column->output() == column_description->output(), "DESCRIBE COLUMN preserves actual resolved attribute and output");
    rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(make<c::DescribeRelation>(target,
        c::DescribeRelation::PartitionSpec{{"key", "7"}}, false)); });
    const auto show_create = make<c::ShowCreateTable>(target, false);
    const auto created = cast<e::datasources::v2::ShowCreateTableExec>(only(show_create));
    check(created && created->resolved_table() == target && created->output() == show_create->output(),
        "SHOW CREATE TABLE retains resolved identity and source output");
    rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(make<c::ShowCreateTable>(target, true)); });
    const auto properties = make<c::ShowTableProperties>(target, std::optional<std::string>{"raw.key"});
    const auto shown_properties = cast<e::datasources::v2::ShowTablePropertiesExec>(only(properties));
    check(shown_properties && shown_properties->catalog_table() == table &&
        shown_properties->property_key() == std::optional<std::string>{"raw.key"} && shown_properties->output() == properties->output(),
        "SHOW TBLPROPERTIES forwards property selector and original output");
    lemo::sql::internal::SQLConf::get()->set_conf_string("spark.sql.caseSensitive", "false");
    const auto insensitive = make<c::ShowColumns>(target, std::optional<std::vector<std::string>>{std::vector<std::string>{"mixed", "DB"}});
    const auto columns = cast<e::datasources::v2::ShowColumnsExec>(only(insensitive));
    check(columns && columns->resolved_table() == target && columns->output() == insensitive->output(),
        "SHOW COLUMNS validates explicit namespace with active case-insensitive resolver");
    rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(make<c::ShowColumns>(target,
        std::optional<std::vector<std::string>>{std::vector<std::string>{"MiXed"}})); });
    lemo::sql::internal::SQLConf::get()->set_conf_string("spark.sql.caseSensitive", "true");
    rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(insensitive); });
    const auto implicit = cast<e::datasources::v2::ShowColumnsExec>(only(make<c::ShowColumns>(target,
        std::optional<std::vector<std::string>>{})));
    check(implicit && implicit->resolved_table() == target, "SHOW COLUMNS absent namespace skips qualification check");
    const auto pending = make<c::UnresolvedTable>(std::vector<std::string>{"db", "table"}, "DESCRIBE");
    check(strategy->apply(make<c::DescribeRelation>(pending, c::DescribeRelation::PartitionSpec{}, false)).empty() &&
        strategy->apply(make<c::DescribeColumn>(pending, key, false)).empty() &&
        strategy->apply(make<c::ShowCreateTable>(pending, false)).empty(), "table metadata routes decline unresolved target");
    check(table->calls == 0 && catalog->load_calls == 0 && catalog->last_change_count == 0,
        "description planning never accesses partition provider or submits table load/changes");
}

void namespace_strategy_dispatch(Borrow<Session> session) {
    const auto active = session->activate_query();
    const auto strategy = make<e::datasources::v2::DataSourceV2Strategy>();
    const auto catalog = make<DefinitionNamespaceCatalog>("namespace-catalog");
    const std::vector<std::string> parts{"MiXed", "a.b"};
    const auto target = make<c::ResolvedNamespace>(catalog, parts, c::ResolvedNamespace::Properties{});
    const std::map<std::string, std::string> properties{{"location", "relative path"}, {"kept", "MiXed"}};
    const auto baseline = catalog->calls;
    const auto only = [&](c::LogicalPlan::Ptr logical) {
        const auto candidates = strategy->apply(logical);
        check(candidates.size() == 1, "resolved namespace command has one physical candidate");
        return candidates[0];
    };
    const auto create = cast<e::datasources::v2::CreateNamespaceExec>(only(make<c::CreateNamespace>(target, true, properties)));
    check(create && create->catalog() == catalog && create->namespace_parts() == parts && create->if_not_exists() &&
        create->session() == session && create->fast_equals(*make<e::datasources::v2::CreateNamespaceExec>(session, catalog, parts, true, properties)),
        "CREATE NAMESPACE retains raw multipart namespace/properties/IF NOT EXISTS without inspecting private props");
    const auto set = cast<e::datasources::v2::AlterNamespaceSetPropertiesExec>(only(make<c::SetNamespaceProperties>(target, properties)));
    check(set && set->catalog() == catalog && set->namespace_parts() == parts && set->props() == properties && set->session() == session,
        "SET NAMESPACE dispatch preserves properties and active session");
    const auto comment = cast<e::datasources::v2::AlterNamespaceSetPropertiesExec>(only(make<c::CommentOnNamespace>(target, " raw comment ")));
    check(comment && comment->catalog() == catalog && comment->namespace_parts() == parts &&
        comment->props() == std::map<std::string, std::string>{{c::SupportsNamespaces::PROP_COMMENT, " raw comment "}},
        "COMMENT ON NAMESPACE lowers to exact comment property");
    const auto drop = cast<e::datasources::v2::DropNamespaceExec>(only(make<c::DropNamespace>(target, true, true)));
    check(drop && drop->catalog() == catalog && drop->namespace_parts() == parts && drop->if_exists() && drop->cascade() && drop->session() == session,
        "DROP NAMESPACE preserves catalog identity, IF EXISTS and CASCADE");
    rejects<std::invalid_argument>([&] { strategy->apply(make<c::CreateNamespace>(target, false,
        std::map<std::string, std::string>{{c::SupportsNamespaces::PROP_LOCATION, ""}})); });
    const auto no_role = make<c::ResolvedNamespace>(make<DefinitionCatalog>("plain"), parts, c::ResolvedNamespace::Properties{});
    rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(make<c::CreateNamespace>(no_role, false, properties)); });
    rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(make<c::SetNamespaceProperties>(no_role, properties)); });
    rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(make<c::CommentOnNamespace>(no_role, "comment")); });
    const auto unresolved = make<c::UnresolvedNamespace>(parts);
    check(strategy->apply(make<c::CreateNamespace>(unresolved, false, properties)).empty() &&
        strategy->apply(make<c::SetNamespaceProperties>(unresolved, properties)).empty() &&
        strategy->apply(make<c::CommentOnNamespace>(unresolved, "comment")).empty() &&
        strategy->apply(make<c::DropNamespace>(unresolved, false, false)).empty(), "namespace commands decline unresolved target before provider lookup");
    check(catalog->calls == baseline && !catalog->exists && catalog->create_calls == 0,
        "namespace strategy constructs metadata without provider creation, mutation or lookup");
}

void index_strategy_dispatch(Borrow<Session> session) {
    const auto active = session->activate_query();
    const auto strategy = make<e::datasources::v2::DataSourceV2Strategy>();
    const auto catalog = make<DefinitionTableCatalog>("index-catalog");
    const auto table = make<DefinitionIndexTable>("indexed"); table->with_key = true;
    const auto id = c::Identifier::of({"db"}, "t");
    const auto target = make<c::ResolvedTable>(catalog, id, table,
        c::LogicalPlan::Attributes{make<c::AttributeReference>("key", d::LogicalType::INTEGER, true)});
    const auto field = make<c::ResolvedFieldName>(std::vector<std::string>{}, c::StructField{"key", d::LogicalType::INTEGER, true, {}});
    const c::CreateIndex::Properties column_properties{{"order", "descending"}}, properties{{"kept", "MiXed"}};
    const auto command = make<c::CreateIndex>(target, "idx.a`b", "btree", true,
        c::CreateIndex::Columns{{field, column_properties}}, properties);
    check(command->resolved(), "index declaration has resolved target and column metadata");
    const auto baseline = table->calls;
    const auto candidates = strategy->apply(command);
    check(candidates.size() == 1, "CREATE INDEX has one physical candidate");
    const auto create = cast<e::datasources::v2::CreateIndexExec>(candidates[0]);
    check(create && create->table() == table && create->session() == session && create->index_name() == "idx.a`b" &&
        create->index_type() == "btree" && create->ignore_if_exists() && create->properties() == properties,
        "CREATE INDEX strategy preserves provider role, session, raw name/type/flag and properties");
    const auto columns = create->columns();
    check(columns.size() == 1 && columns[0].first->field_names() == std::vector<std::string>{"key"} &&
        columns[0].second == column_properties, "resolved index field becomes actual connector reference with column properties");
    const auto dropped = strategy->apply(make<c::DropIndex>(target, "idx.a`b", true));
    check(dropped.size() == 1, "DROP INDEX has one physical candidate");
    const auto drop = cast<e::datasources::v2::DropIndexExec>(dropped[0]);
    check(drop && drop->table() == table && drop->session() == session && drop->index_name() == "idx.a`b" &&
        drop->ignore_if_not_exists(), "DROP INDEX preserves exact identity and IF EXISTS flag");
    const auto unresolved = make<c::UnresolvedFieldName>(std::vector<std::string>{"key"});
    check(strategy->apply(make<c::CreateIndex>(target, "pending", "btree", false,
        c::CreateIndex::Columns{{unresolved, column_properties}}, properties)).empty(), "unresolved index field declines before physical construction");
    const auto no_role = make<c::ResolvedTable>(catalog, id, make<DefinitionTable>("plain"), c::LogicalPlan::Attributes{});
    rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(make<c::CreateIndex>(no_role, "i", "btree", false,
        c::CreateIndex::Columns{}, properties)); });
    rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(make<c::DropIndex>(no_role, "i", false)); });
    const auto pending = make<c::UnresolvedTable>(std::vector<std::string>{"db", "t"}, "INDEX");
    check(strategy->apply(make<c::CreateIndex>(pending, "i", "btree", false, c::CreateIndex::Columns{}, properties)).empty() &&
        strategy->apply(make<c::DropIndex>(pending, "i", false)).empty(), "unresolved index targets decline before provider role lookup");
    check(table->calls == baseline && catalog->calls == 0, "index strategy never creates, drops, lists or loads indexes/tables");
}

void alter_property_strategy_dispatch(Borrow<Session> session) {
    const auto active = session->activate_query();
    const auto strategy = make<e::datasources::v2::DataSourceV2Strategy>();
    const auto catalog = make<DefinitionTableCatalog>("alter");
    const auto id = c::Identifier::of({"MiXed"}, "Table");
    const auto target = make<c::ResolvedTable>(catalog, id, make<DefinitionTable>("table"), c::LogicalPlan::Attributes{});
    const auto calls_before = catalog->calls;
    const auto only = [&](c::LogicalPlan::Ptr logical) {
        check(logical->resolved(), "alter property command enters strategy resolved");
        const auto candidates = strategy->apply(logical);
        check(candidates.size() == 1, "resolved alter command has one physical candidate");
        const auto physical = cast<e::datasources::v2::AlterTableExec>(candidates[0]);
        check(physical && physical->catalog() == catalog && physical->ident()->equals(*id) && physical->session() == session,
            "alter strategy retains resolved catalog/identifier and active session");
        return physical;
    };
    const auto set = only(make<c::SetTableProperties>(target, c::SetTableProperties::Properties{{"b", ""}, {"A", "MiXed"}}));
    const auto set_changes = set->changes();
    check(set_changes.size() == 2, "set properties keeps both exact keys");
    const auto first = cast<c::TableChange::SetProperty>(set_changes[0]);
    const auto second = cast<c::TableChange::SetProperty>(set_changes[1]);
    check(first && second && first->property() == "A" && first->value() == "MiXed" && second->property() == "b" && second->value().empty(),
        "set properties preserve raw names and values in source map order");
    const auto unset = only(make<c::UnsetTableProperties>(target, std::vector<std::string>{"b", "A", "b"}, true));
    const auto removed = unset->changes();
    check(removed.size() == 3, "unset properties retains duplicate occurrences");
    for (size_t i = 0; i < removed.size(); ++i) {
        const auto change = cast<c::TableChange::RemoveProperty>(removed[i]);
        check(change && change->property() == (i == 1 ? "A" : "b"), "unset order is forwarded without deduplication");
    }
    const auto comment = only(make<c::CommentOnTable>(target, " raw comment "));
    const auto comment_change = cast<c::TableChange::SetProperty>(comment->changes().at(0));
    check(comment_change && comment_change->property() == c::TableCatalog::PROP_COMMENT && comment_change->value() == " raw comment ",
        "COMMENT dispatch lowers to actual comment property without text normalization");
    const auto collation = only(make<c::AlterTableCollation>(target, "UTF8_BINARY"));
    const auto collation_change = cast<c::TableChange::SetProperty>(collation->changes().at(0));
    check(collation_change && collation_change->property() == c::TableCatalog::PROP_COLLATION && collation_change->value() == "UTF8_BINARY",
        "collation dispatch forwards its source table property");
    const auto pending = make<c::UnresolvedTable>(std::vector<std::string>{"db", "table"}, "ALTER TABLE");
    check(strategy->apply(make<c::SetTableProperties>(pending, c::SetTableProperties::Properties{{"k", "v"}})).empty() &&
        strategy->apply(make<c::UnsetTableProperties>(pending, std::vector<std::string>{"k"}, false)).empty(),
        "unresolved alter targets decline before change submission");
    check(strategy->apply(make<c::CommentOnTable>(make<c::OneRowRelation>(), "comment")).empty(),
        "resolved non-table command target is declined");
    check(catalog->calls == calls_before && catalog->last_change_count == 0, "alter strategy constructs descriptors without provider access");
}

void alter_column_strategy_dispatch(Borrow<Session> session) {
    const auto active = session->activate_query();
    const auto strategy = make<e::datasources::v2::DataSourceV2Strategy>();
    const auto catalog = make<DefinitionTableCatalog>("columns");
    const auto table = make<DefinitionTable>("columns"); table->with_key = true;
    const auto target = make<c::ResolvedTable>(catalog, c::Identifier::of({"db"}, "t"), table,
        c::LogicalPlan::Attributes{make<c::AttributeReference>("key", d::LogicalType::INTEGER, true)});
    const auto field = make<c::ResolvedFieldName>(std::vector<std::string>{}, c::StructField{"key", d::LogicalType::INTEGER, true, {}});
    const auto unresolved = make<c::UnresolvedFieldName>(std::vector<std::string>{"key"});
    const auto added = make<c::QualifiedColType>(Borrow<c::FieldName>{}, "added", c::AnnotatedType(d::LogicalType::INTEGER), false,
        std::optional<std::string>{}, Borrow<c::FieldPosition>{}, std::optional<std::string>{});
    using Columns = std::vector<Borrow<c::QualifiedColType>>;
    using Fields = std::vector<Borrow<c::FieldName>>;
    const auto only = [&](c::LogicalPlan::Ptr logical) {
        check(logical->resolved(), "column strategy fixture is resolved before dispatch");
        const auto candidates = strategy->apply(logical);
        check(candidates.size() == 1, "resolved column command has one candidate");
        const auto physical = cast<e::datasources::v2::AlterTableExec>(candidates[0]);
        check(physical && physical->catalog() == catalog && physical->ident()->equals(*target->identifier()) && physical->session() == session,
            "column commands route to AlterTableExec with actual target and session");
        return physical;
    };
    const auto add = only(make<c::AddColumns>(target, Columns{added}));
    const auto add_changes = add->changes();
    const auto add_change = cast<c::TableChange::AddColumn>(add_changes.at(0));
    check(add_changes.size() == 1 && add_change && add_change->field_names()->apply(0) == "added",
        "ADD dispatch retains qualified column conversion");
    const auto replace = only(make<c::ReplaceColumns>(target, Columns{added}));
    const auto replaced = replace->changes();
    check(replaced.size() == 2 && cast<c::TableChange::DeleteColumn>(replaced[0])->field_names()->apply(0) == "key" &&
        cast<c::TableChange::AddColumn>(replaced[1])->field_names()->apply(0) == "added", "REPLACE dispatch preserves delete-before-add schema order");
    const auto drop = only(make<c::DropColumns>(target, Fields{field, field}, true));
    const auto removed = drop->changes();
    check(removed.size() == 2 && cast<c::TableChange::DeleteColumn>(removed[0])->if_exists()->boolean_value() &&
        cast<c::TableChange::DeleteColumn>(removed[1])->field_names()->apply(0) == "key", "DROP dispatch preserves duplicate field changes and IF EXISTS");
    const auto rename = only(make<c::RenameColumn>(target, field, "renamed.key"));
    const auto renamed = cast<c::TableChange::RenameColumn>(rename->changes().at(0));
    check(renamed && renamed->new_name() == "renamed.key" && renamed->field_names()->apply(0) == "key",
        "RENAME dispatch preserves raw new name without splitting dotted text");
    const auto spec = make<c::AlterColumnSpec>(field, std::optional<c::AnnotatedType>{c::AnnotatedType(d::LogicalType::BIGINT)},
        std::optional<bool>{false}, std::optional<std::string>{"comment"}, Borrow<c::FieldPosition>{}, std::optional<std::string>{""});
    const auto alter = only(make<c::AlterColumns>(target, std::vector<Borrow<c::AlterColumnSpec>>{spec}));
    const auto updates = alter->changes();
    check(updates.size() == 4 && cast<c::TableChange::UpdateColumnType>(updates[0]) &&
        cast<c::TableChange::UpdateColumnNullability>(updates[1]) && cast<c::TableChange::UpdateColumnComment>(updates[2]) &&
        cast<c::TableChange::UpdateColumnDefaultValue>(updates[3])->new_default_value().empty(),
        "ALTER dispatch preserves source change order and permits empty default removal without evaluator");
    const auto nonempty_default = make<c::AlterColumnSpec>(field, std::optional<c::AnnotatedType>{}, std::optional<bool>{},
        std::optional<std::string>{}, Borrow<c::FieldPosition>{}, std::optional<std::string>{"42"});
    rejects<c::UnsupportedMetadataOperation>([&] { strategy->apply(make<c::AlterColumns>(target, std::vector<Borrow<c::AlterColumnSpec>>{nonempty_default})); });
    const auto pending_column = make<c::QualifiedColType>(unresolved, "added", c::AnnotatedType(d::LogicalType::INTEGER), true,
        std::optional<std::string>{}, Borrow<c::FieldPosition>{}, std::optional<std::string>{});
    check(strategy->apply(make<c::AddColumns>(target, Columns{pending_column})).empty() &&
        strategy->apply(make<c::DropColumns>(target, Fields{unresolved}, false)).empty() &&
        strategy->apply(make<c::RenameColumn>(target, unresolved, "next")).empty(), "unresolved field metadata declines before TableChange generation");
    check(catalog->alter_calls == 0 && catalog->last_change_count == 0, "column planning never submits changes to catalog provider");
}

void ctas_strategy_dispatch(Borrow<Session> session) {
    const auto active = session->activate_query();
    c::CurrentUserContext::Scope owner(std::string("ut_owner"));
    const auto strategy = make<e::datasources::v2::DataSourceV2Strategy>();
    const auto context = make<c::AnalysisContext>();
    const auto catalog = make<DefinitionTableCatalog>("ordinary");
    const auto staged = make<DefinitionStagedTable>();
    const auto staging = make<DefinitionStagingCatalog>(staged, make<c::TransformArray>(c::TransformArray::Values{}));
    const auto id = c::Identifier::of({"MiXed"}, "Target");
    const auto spec = make<c::TableSpec>(c::TableSpec::Properties{{"kept", "yes"}}, std::optional<std::string>{"parquet"},
        c::TableSpec::Properties{}, std::optional<std::string>{}, std::optional<std::string>{},
        std::optional<std::string>{}, c::SerdeInfo::Ptr{}, false);
    const c::TableSpec::Properties options{{"write.option", "MiXed"}};
    const auto query = make<c::LocalRelation>(c::LogicalPlan::Attributes{make<c::AttributeReference>("key", d::LogicalType::INTEGER)});
    const auto transform = make<c::connector::ApplyTransform>("identity", c::connector::Expression::Children{
        make<c::connector::FieldReference>(std::vector<std::string>{"key"})});
    const c::V2CreateTablePlan::Transforms transforms{transform};
    const auto only = [&](c::LogicalPlan::Ptr logical) {
        const auto candidates = strategy->apply(logical);
        check(candidates.size() == 1, "analyzed CTAS/RTAS has one physical candidate");
        return candidates[0];
    };
    const auto verify = [&](auto physical) {
        check(physical && physical->ident()->equals(*id) && physical->query() == query &&
            physical->partitioning() == transforms && physical->table_spec() == spec &&
            physical->write_options() == options && physical->session() == session,
            "CTAS/RTAS dispatch preserves identifier, logical query, transforms, spec, write options and session");
    };
    const auto execution_calls = session->execute_plan_calls;
    for (const bool atomic : {false, true}) {
        Borrow<c::CatalogPlugin> plugin = atomic ? Borrow<c::CatalogPlugin>(staging) : Borrow<c::CatalogPlugin>(catalog);
        const auto name = make<c::ResolvedIdentifier>(plugin, id);
        const auto create = make<c::CreateTableAsSelect>(name, transforms, query, c::TableSpecification{spec}, options, true);
        const auto replace = make<c::ReplaceTableAsSelect>(name, transforms, query, c::TableSpecification{spec}, options, false);
        check(create->resolved() && replace->resolved() && !create->is_analyzed() && !replace->is_analyzed(),
            "CTAS/RTAS resolved inputs still require analysis transition before dispatch");
        check(strategy->apply(create).empty() && strategy->apply(replace).empty(), "unanalyzed CTAS/RTAS are declined");
        const auto analyzed_create = cast<c::CreateTableAsSelect>(create->mark_as_analyzed(*context));
        const auto analyzed_replace = cast<c::ReplaceTableAsSelect>(replace->mark_as_analyzed(*context));
        check(analyzed_create && analyzed_replace && analyzed_create->is_analyzed() && analyzed_replace->is_analyzed() &&
            analyzed_create->children().empty() && analyzed_replace->children().empty(), "actual analysis transition hides query children");
        if (atomic) {
            const auto created = cast<e::datasources::v2::AtomicCreateTableAsSelectExec>(only(analyzed_create));
            const auto replaced = cast<e::datasources::v2::AtomicReplaceTableAsSelectExec>(only(analyzed_replace));
            verify(created); verify(replaced);
            check(created->catalog() == staging && replaced->catalog() == staging && created->if_not_exists() &&
                !replaced->or_create() && replaced->invalidate_cache(), "staging catalog selects Atomic CTAS/RTAS and preserves flags/callback");
        } else {
            const auto created = cast<e::datasources::v2::CreateTableAsSelectExec>(only(analyzed_create));
            const auto replaced = cast<e::datasources::v2::ReplaceTableAsSelectExec>(only(analyzed_replace));
            verify(created); verify(replaced);
            check(created->catalog() == catalog && replaced->catalog() == catalog && created->if_not_exists() &&
                !replaced->or_create() && replaced->invalidate_cache(), "ordinary catalog selects non-atomic CTAS/RTAS and preserves flags/callback");
        }
        check(!create->is_analyzed() && !replace->is_analyzed(), "analysis transition leaves input commands unchanged");
    }
    check(session->execute_plan_calls == execution_calls && catalog->load_calls == 0 && staging->creates == 0 && staging->replaces == 0 && staging->upserts == 0 &&
        staged->commits == 0 && staged->aborts == 0, "CTAS/RTAS routing never executes the query or starts a catalog stage");
}

void create_replace_strategy_dispatch(Borrow<Session> session) {
    const auto active = session->activate_query();
    c::CurrentUserContext::Scope owner(std::string("ut_owner"));
    const auto strategy = make<e::datasources::v2::DataSourceV2Strategy>();
    const auto catalog = make<DefinitionTableCatalog>("ordinary");
    const auto staged = make<DefinitionStagedTable>();
    const auto staging = make<DefinitionStagingCatalog>(staged, make<c::TransformArray>(c::TransformArray::Values{}));
    const auto id = c::Identifier::of({"MiXed"}, "Table");
    const auto normal_name = make<c::ResolvedIdentifier>(catalog, id);
    const auto staged_name = make<c::ResolvedIdentifier>(staging, id);
    const auto spec = make<c::TableSpec>(c::TableSpec::Properties{{"kept", "yes"}}, std::optional<std::string>{"parquet"},
        c::TableSpec::Properties{}, std::optional<std::string>{"file:///tmp/ut-table"}, std::optional<std::string>{},
        std::optional<std::string>{}, c::SerdeInfo::Ptr{}, false);
    const c::V2CreateTablePlan::Columns columns{make<c::ColumnDefinition>("key", c::AnnotatedType(d::LogicalType::INTEGER), false)};
    const auto create = make<c::CreateTable>(normal_name, columns, c::V2CreateTablePlan::Transforms{},
        c::TableSpecification{spec}, true);
    check(create->resolved(), "CREATE TABLE strategy fixture is resolved");
    const auto only = [&](c::LogicalPlan::Ptr logical) {
        const auto candidates = strategy->apply(logical);
        check(candidates.size() == 1, "table definition has one physical candidate");
        return candidates[0];
    };
    const auto created = cast<e::datasources::v2::CreateTableExec>(only(create));
    check(created && created->catalog() == catalog && created->identifier()->equals(*id) &&
        created->table_spec() == spec && created->ignore_if_exists() && created->columns()->length() == 1 &&
        created->columns()->apply(0)->name() == "key" && !created->columns()->apply(0)->nullable(),
        "CREATE dispatch converts actual typed columns and retains identifier/spec/IF NOT EXISTS");
    const auto replace = make<c::ReplaceTable>(normal_name, columns, c::V2CreateTablePlan::Transforms{},
        c::TableSpecification{spec}, true);
    const auto replaced = cast<e::datasources::v2::ReplaceTableExec>(only(replace));
    check(replaced && replaced->catalog() == catalog && replaced->ident()->equals(*id) && replaced->table_spec() == spec &&
        replaced->or_create() && replaced->invalidate_cache(), "ordinary catalog selects non-atomic replacement with invalidation callback");
    const auto atomic_command = make<c::ReplaceTable>(staged_name, columns, c::V2CreateTablePlan::Transforms{},
        c::TableSpecification{spec}, false);
    const auto atomic = cast<e::datasources::v2::AtomicReplaceTableExec>(only(atomic_command));
    check(atomic && atomic->catalog() == staging && atomic->identifier()->equals(*id) && atomic->table_spec() == spec &&
        !atomic->or_create() && atomic->invalidate_cache(), "staging catalog selects Atomic replacement without starting a stage");
    const auto bad_location = make<c::TableSpec>(c::TableSpec::Properties{}, std::optional<std::string>{},
        c::TableSpec::Properties{}, std::optional<std::string>{"/tmp/ut-table"}, std::optional<std::string>{},
        std::optional<std::string>{}, c::SerdeInfo::Ptr{}, false);
    rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(make<c::CreateTable>(normal_name, columns,
        c::V2CreateTablePlan::Transforms{}, c::TableSpecification{bad_location}, false)); });
    rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(make<c::ReplaceTable>(normal_name, columns,
        c::V2CreateTablePlan::Transforms{}, c::TableSpecification{bad_location}, false)); });
    const auto default_value = make<c::DefaultValueExpression>(make<c::Literal>(d::Value::INTEGER(1)), "1");
    const c::V2CreateTablePlan::Columns default_columns{make<c::ColumnDefinition>("key", c::AnnotatedType(d::LogicalType::INTEGER),
        false, std::optional<std::string>{}, default_value)};
    rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(make<c::CreateTable>(normal_name, default_columns,
        c::V2CreateTablePlan::Transforms{}, c::TableSpecification{spec}, false)); });
    const c::V2CreateTablePlan::Columns generated_columns{make<c::ColumnDefinition>("key", c::AnnotatedType(d::LogicalType::INTEGER),
        false, std::optional<std::string>{}, Borrow<c::DefaultValueExpression>{}, std::optional<std::string>{"1 + 1"})};
    rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(make<c::CreateTable>(normal_name, generated_columns,
        c::V2CreateTablePlan::Transforms{}, c::TableSpecification{spec}, false)); });
    const auto unsupported_name = make<c::ResolvedIdentifier>(make<DefinitionCatalog>("plain"), id);
    rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(make<c::CreateTable>(unsupported_name, columns,
        c::V2CreateTablePlan::Transforms{}, c::TableSpecification{spec}, false)); });
    check(catalog->load_calls == 0 && staging->creates == 0 && staging->replaces == 0 &&
        staging->upserts == 0 && staged->commits == 0 && staged->aborts == 0,
        "definition routing performs no catalog creation/load/staging/commit/abort");
}

void ordinary_write_strategy_dispatch(Borrow<Session> session, e::CollectedPlanResult::Ptr empty_rows) {
    const auto active = session->activate_query();
    const auto table = make<DefinitionWritableTable>();
    const auto relation = make<c::DataSourceV2Relation>(table, c::LogicalPlan::Attributes{});
    const auto query = make<c::LocalRelation>(c::LogicalPlan::Attributes{});
    const auto state = make<ExistingWriteState>(empty_rows);
    const auto write = make<ExistingWriteProvider>(state, make<DefinitionBatchWrite>());
    const auto append = c::AppendData::by_position(relation, query);
    const auto overwrite = c::OverwriteByExpression::by_position(relation, query, c::Literal::true_literal());
    const auto dynamic = c::OverwritePartitionsDynamic::by_position(relation, query);
    const auto strategy = make<e::datasources::v2::DataSourceV2Strategy>();
    check(strategy->apply(append).empty() && strategy->apply(overwrite).empty() && strategy->apply(dynamic).empty(),
        "ordinary writes without a prepared Write are declined before physical construction");
    const auto context_calls = session->spark_context_calls;
    const auto verify = [&](c::LogicalPlan::Ptr logical, const std::string &name) {
        check(logical->resolved(), "ordinary write dispatch fixture enters resolved");
        const auto candidates = strategy->apply(logical);
        check(candidates.size() == 1, "prepared ordinary write has one physical candidate");
        const auto physical = cast<e::datasources::v2::V2ExistingTableWriteExec>(candidates[0]);
        check(physical && physical->node_name() == name && physical->session() == session &&
            physical->write() == write && physical->refresh_cache(),
            "ordinary write dispatch retains actual write/session and supplies refresh callback");
        const auto later = cast<e::PlanLater>(physical->query());
        check(later && later->plan() == query, "ordinary write defers its exact original query");
    };
    verify(append->with_write_and_query(write, query), "AppendData");
    verify(overwrite->with_write_and_query(write, query), "OverwriteByExpression");
    verify(dynamic->with_write_and_query(write, query), "OverwritePartitionsDynamic");
    check(state->supported_calls() == 3 && state->events().empty() && state->report_calls() == 0 &&
        session->spark_context_calls == context_calls && table->builder_calls == 0,
        "dispatch captures only empty custom metric metadata, without obtaining a batch or executing a write");
    check(!append->write() && !overwrite->write() && !dynamic->write(), "original unprepared commands remain unchanged");
}

void v1_write_strategy_dispatch(Borrow<Session> session, e::CollectedPlanResult::Ptr empty_rows) {
    const auto active = session->activate_query();
    const auto strategy = make<e::datasources::v2::DataSourceV2Strategy>();
    const auto table = make<DefinitionWritableTable>();
    table->v1_batch_write = true;
    const auto relation = make<c::DataSourceV2Relation>(table, c::LogicalPlan::Attributes{});
    const auto analyzed = make<c::LocalRelation>(c::LogicalPlan::Attributes{});
    const auto rewritten = make<c::LocalRelation>(c::LogicalPlan::Attributes{});
    check(analyzed != rewritten, "analyzed and current query are distinct occurrences");
    const auto append = c::AppendData::by_position(relation, analyzed);
    const auto overwrite = c::OverwriteByExpression::by_position(relation, analyzed, c::Literal::true_literal());
    const auto write = make<DefinitionV1Write>();
    rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(append->with_write_and_query(write, rewritten)); });
    rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(overwrite->with_write_and_query(write, rewritten)); });
    const auto captured_append = cast<c::AppendData>(append->store_analyzed_query());
    const auto captured_overwrite = cast<c::OverwriteByExpression>(overwrite->store_analyzed_query());
    const auto app_candidates = strategy->apply(captured_append->with_write_and_query(write, rewritten));
    const auto overwrite_candidates = strategy->apply(captured_overwrite->with_write_and_query(write, rewritten));
    check(app_candidates.size() == 1 && overwrite_candidates.size() == 1, "prepared V1 writes each have one candidate");
    const auto app_exec = cast<e::datasources::v2::AppendDataExecV1>(app_candidates[0]);
    const auto overwrite_exec = cast<e::datasources::v2::OverwriteByExpressionExecV1>(overwrite_candidates[0]);
    check(app_exec && overwrite_exec && app_exec->plan() == analyzed && overwrite_exec->plan() == analyzed &&
        app_exec->write() == write && overwrite_exec->write() == write && app_exec->session() == session &&
        overwrite_exec->session() == session && app_exec->refresh_cache() && overwrite_exec->refresh_cache(),
        "V1 routing uses captured analyzed query rather than current rewritten query and retains metadata");
    const auto state = make<ExistingWriteState>(empty_rows);
    const auto ordinary_write = make<ExistingWriteProvider>(state, make<DefinitionBatchWrite>());
    rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(captured_append->with_write_and_query(ordinary_write, rewritten)); });
    rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(captured_overwrite->with_write_and_query(ordinary_write, rewritten)); });
    check(write->supported_calls == 2 && write->relation_calls == 0 && write->report_calls == 0 &&
        state->supported_calls() == 0 && state->events().empty() && table->builder_calls == 0,
        "V1 capability validates actual write role before provider metadata and never executes insertable relation");
    check(!append->analyzed_query() && !overwrite->analyzed_query() && !append->write() && !overwrite->write(),
        "capturing analyzed queries and planning do not mutate original commands");
}

void v2_existing_write_definition(Borrow<Session> session, e::CollectedPlanResult::Ptr empty_rows) {
    using Base = e::datasources::v2::V2ExistingTableWriteExec;
    using Parent = e::datasources::v2::V2TableWriteExec;
    static_assert(std::is_abstract_v<Base> && std::is_base_of_v<Parent, Base> && std::is_base_of_v<e::UnaryExecNode, Base>);
    static_assert(HasPublicCustomWriteMetrics<Base>::value && !HasPublicCustomWriteMetrics<Parent>::value);
    static_assert(std::is_convertible_v<const Base *, const e::PlanningHeapObject *>);
    auto query = make<e::EmptyRelationExec>(make<c::LocalRelation>(c::LogicalPlan::Attributes{}));
    auto batch = make<DefinitionBatchWrite>();
    auto state = make<ExistingWriteState>(empty_rows);
    auto write = make<ExistingWriteProvider>(state, batch);
    auto refresh = make<ExistingWriteRefresh>(state);
    const auto context_calls = session->spark_context_calls;
    auto plan = make<ExistingWriteDefinition>(session, query, write, refresh, state);
    check(state->supported_calls() == 1 && session->spark_context_calls == context_calls,
        "empty customMetrics is captured eagerly exactly once without reading SparkContext");
    check(plan->write() == write && plan->refresh_cache() == refresh && plan->query() == query &&
          plan->custom_metrics().empty() && plan->metrics().empty() && plan->metrics().empty() && state->supported_calls() == 1,
        "exact abstract getters and lazy metrics do not repeat the eager provider capture");
    auto copied = e::CurrentAccess::get().cast<const ExistingWriteDefinition>(plan->clone());
    check(copied && copied->write() == write && copied->refresh_cache() == refresh && state->supported_calls() == 2,
        "node reconstruction repeats source eager metric capture and preserves actual field references");
    for (int failure = 0; failure <= 4; ++failure) {
        state->reset(failure);
        std::string observed;
        e::CollectedPlanResult::Ptr result;
        try { result = plan->invoke_run(); } catch (const std::domain_error &error) { observed = error.what(); }
        const std::vector<std::string> expected = failure == 1 ? std::vector<std::string>{"toBatch", "post"} :
            failure == 2 || failure == 3 ? std::vector<std::string>{"toBatch", "write", "post"} :
            std::vector<std::string>{"toBatch", "write", "post", "refresh"};
        check(state->events() == expected, "source try/finally and refresh order hold on every control-flow branch");
        check(failure ? observed == (failure == 1 ? "toBatch failure" : failure == 2 ? "write failure" : failure == 3 ? "post failure" : "refresh failure") :
              result == empty_rows && observed.empty(), "run returns the exact already-completed fixture result or preserves the source branch failure");
    }
    // The real helper mocks both throw: finally must replace write failure,
    // must run once, and must not invoke refresh or report driver metrics.
    state->reset(0, true);
    bool mock_post = false;
    try { plan->invoke_run(); } catch (const std::logic_error &error) {
        mock_post = std::string(error.what()) == "V2ExistingTableWriteExec.postDriverMetrics is definition-only";
    }
    check(mock_post && state->events() == std::vector<std::string>({"toBatch", "write", "post"}) &&
          state->report_calls() == 0 && batch->factory_calls == 0 && batch->commit_calls == 0 && batch->abort_calls == 0,
        "actual default helper mocks cannot report write/metrics/refresh success or hide finally failure");
    state->reset(1, true); mock_post = false;
    try { plan->invoke_run(); } catch (const std::logic_error &error) { mock_post = std::string(error.what()) == "V2ExistingTableWriteExec.postDriverMetrics is definition-only"; }
    check(mock_post && state->events() == std::vector<std::string>({"toBatch", "post"}),
        "toBatch failure remains inside the finally boundary and is replaced when post also fails");
    auto metric = make<DefinitionCustomMetric>(); write->set_metrics({metric});
    session->fail_context = true;
    bool context_failed = false;
    try { make<ExistingWriteDefinition>(session, query, write, refresh, state); }
    catch (const std::runtime_error &error) { context_failed = std::string(error.what()) == "fixture SparkContext failure"; }
    session->fail_context = false;
    check(context_failed && metric->name_calls == 1 && metric->description_calls == 0,
        "nonempty eager capture evaluates name before context, preserving context failure");
    bool metric_mock = false;
    try { make<ExistingWriteDefinition>(session, query, write, refresh, state); }
    catch (const std::logic_error &error) { metric_mock = std::string(error.what()).find("SQLMetrics.createV2CustomMetric is not implemented") == 0; }
    check(metric_mock && metric->name_calls == 2 && metric->description_calls == 0,
        "nonempty capture reaches the real custom metric factory mock during construction, never lazily inventing metrics");
    write->set_metrics({});
}

template<class T, class = void> struct HasPublicWritingTaskWrite : std::false_type {};
template<class T> struct HasPublicWritingTaskWrite<T, std::void_t<decltype(&T::write)>> : std::true_type {};
// Fixed WritingSparkTask trait and DataWritingSparkTask singleton. All actual
// execution stays mock; counters check refusal, not a successful Task path.
void writing_spark_task_definition() {
    using Writer = lemo::connector::DataWriter<c::InternalRow>;
    using Task = e::datasources::v2::WritingSparkTask<Writer>;
    using View = e::datasources::v2::AnyWritingSparkTask;
    using Singleton = e::datasources::v2::DataWritingSparkTask;
    static_assert(std::is_same_v<typename Task::Writer, Writer> && std::is_abstract_v<Task>);
    static_assert(std::is_base_of_v<Task, Singleton> && std::is_final_v<Singleton> && !std::is_abstract_v<Singleton>);
    static_assert(!std::is_base_of_v<e::PlanningHeapObject, Task> && !std::is_base_of_v<e::SparkPlan, Singleton>);
    static_assert(!std::is_default_constructible_v<Singleton> && !std::is_copy_constructible_v<Singleton>);
    static_assert(!HasPublicWritingTaskWrite<Task>::value && !HasPublicWritingTaskWrite<Singleton>::value);
    static_assert(!std::is_same_v<View::RowIterator, View::JavaRowIterator>);
    static_assert(std::is_same_v<decltype(std::declval<const Task &>().run(
        std::shared_ptr<lemo::connector::DataWriterFactory>{}, std::shared_ptr<lemo::TaskContext>{},
        View::RowIterator{}, false, std::declval<const e::metric::SQLMetricMap &>())),
        e::datasources::v2::DataWritingSparkTaskResult::Ptr>);
    struct Provider final : lemo::connector::DataWriterFactory {
        std::shared_ptr<Writer> create_writer(int32_t, int64_t) override {
            ++calls; throw std::logic_error("mock fixture must not create writer");
        }
        int calls = 0;
    };
    struct Input final : lemo::Iterator<c::InternalRow> {
        bool has_next() override { ++reads; throw std::logic_error("mock fixture must not inspect input"); }
        std::shared_ptr<c::InternalRow> next() override { ++reads; throw std::logic_error("mock fixture must not read rows"); }
        int reads = 0;
    };
    struct Probe final : Task {
        mutable int writes = 0;
        void write(std::shared_ptr<Writer>, JavaRowIterator) const override {
            ++writes; throw std::logic_error("mock fixture must not call write");
        }
    } probe;
    auto factory = std::make_shared<Provider>();
    auto input = std::make_shared<Input>();
    auto context = std::make_shared<lemo::TaskContextImpl>(1, 0, 0, int64_t(1), 0, 1,
        std::shared_ptr<lemo::memory::TaskMemoryManager>{}, std::make_shared<lemo::LocalProperties>(),
        std::shared_ptr<lemo::metrics::MetricsSystem>{}, std::shared_ptr<lemo::executor::TaskMetrics>{}, 1);
    auto metric = e::metric::SQLMetric::create_native("sum");
    metric->set(int64_t(17));
    e::metric::SQLMetricMap metrics{{"unchanged", metric}};
    auto singleton = Singleton::instance(), same = Singleton::instance();
    View::Ptr erased = singleton;
    check(singleton == same && erased.get() == static_cast<const View *>(singleton.get()),
        "source object retains one instance and wildcard view is the same runtime object");
    for (bool coordinator : {false, true}) {
        for (const View *view : {static_cast<const View *>(&probe), erased.get()}) {
            bool mocked = false;
            try { view->run(factory, context, input, coordinator, metrics); }
            catch (const std::logic_error &error) { mocked = std::string(error.what()) == "WritingSparkTask.run is definition-only"; }
            check(mocked, "run explicitly refuses before interpreting coordinator, input, factory or metrics");
        }
    }
    check(factory->calls == 0 && input->reads == 0 && probe.writes == 0 && metric->value() == 17,
        "mock cannot report successful writer, consume rows, commit or mutate counters");
}

// Spark WriteToDataSourceV2Exec.scala:706-708; Scala2.13.16
// SyntheticMethods.equalsCore/equalsCaseClassMethod; Java17 Object defaults.
void data_writing_spark_task_result_definition() {
    using Result = e::datasources::v2::DataWritingSparkTaskResult;
    using Message = lemo::connector::WriterCommitMessage;
    static_assert(!std::is_base_of_v<e::PlanningHeapObject, Result> &&
        !std::is_base_of_v<e::SparkPlan, Result> && !std::is_final_v<Result>);
    static_assert(!std::is_default_constructible_v<Result> && !std::is_constructible_v<Result, int64_t>);
    struct ValueMessage final : Message {
        explicit ValueMessage(int value) : value(value) {}
        bool equals(const Message *other) const override {
            const auto value_message = dynamic_cast<const ValueMessage *>(other);
            return value_message && value == value_message->value;
        }
        size_t hash_code() const override { ++hash_calls; return std::hash<int>{}(value); }
        int value;
        mutable int hash_calls = 0;
    };
    struct RejectingResult final : Result {
        using Result::Result;
        bool can_equal(const Result *) const override { return false; }
    };
    struct FailingMessage final : Message {
        bool equals(const Message *) const override { throw std::domain_error("message equality failure"); }
        size_t hash_code() const override { throw std::domain_error("message hash failure"); }
    };
    auto message = std::make_shared<ValueMessage>(7);
    auto equal_message = std::make_shared<ValueMessage>(7);
    auto different_message = std::make_shared<ValueMessage>(8);
    Result first(4, message), equal(4, equal_message), different_rows(5, equal_message), different_value(4, different_message);
    check(first == equal && first.hash_code() == equal.hash_code() && first != different_rows && first != different_value,
        "both source fields participate in result equality and provider hash, including distinct value-equal messages");
    check(message->hash_calls == 1 && equal_message->hash_calls == 1 && different_message->hash_calls == 0,
        "result hash observes its actual provider instead of substituting pointer identity");
    auto identity_a = std::make_shared<Message>(), identity_b = std::make_shared<Message>();
    check(identity_a->equals(identity_a.get()) && !identity_a->equals(identity_b.get()) && !identity_a->equals(nullptr),
        "message providers without overrides retain Object identity equality and null rejection");
    check(Result(1, identity_a) == Result(1, identity_a) && Result(1, identity_a) != Result(1, identity_b),
        "result equality respects actual identity-only providers");
    for (int64_t rows : {std::numeric_limits<int64_t>::min(), int64_t(-1), int64_t(0), int64_t(2147483648LL), std::numeric_limits<int64_t>::max()}) {
        Result null_result(rows, nullptr), same(rows, nullptr);
        check(null_result.num_rows() == rows && !null_result.writer_commit_message() && null_result == same &&
              null_result.hash_code() == same.hash_code() && null_result != Result(rows, message),
            "full signed Long domain and nullable message field survive without normalization");
    }
    auto copy = first.copy();
    auto cleared = first.copy(int64_t(0), Result::Message{});
    auto replaced = first.copy(std::nullopt, different_message);
    check(copy.get() != &first && *copy == first && copy->writer_commit_message() == message &&
          cleared->num_rows() == 0 && !cleared->writer_commit_message() &&
          replaced->num_rows() == 4 && replaced->writer_commit_message() == different_message,
        "copy defaults retain source references; explicit null replacement differs from omitted message");
    message->value = 9;
    check(copy->writer_commit_message() == message && first == *copy && first != equal,
        "copy is shallow and does not snapshot provider values or cache equality/hash");
    RejectingResult rejecting(4, message);
    check(!first.equals(&rejecting) && rejecting.equals(&rejecting) && !first.equals(nullptr) && !first.can_equal(nullptr),
        "non-final case class retains other.canEqual and identity shortcut");
    auto failing_message = std::make_shared<FailingMessage>();
    Result failing(4, failing_message), failing_other(4, std::make_shared<FailingMessage>());
    check(failing.equals(&failing) && failing != Result(5, equal_message),
        "result identity and primitive comparisons precede provider equality");
    Result aliased_message(4, failing_message), null_message(4, nullptr);
    rejects<std::domain_error>([&] { failing.equals(&failing_other); });
    rejects<std::domain_error>([&] { failing.equals(&aliased_message); });
    rejects<std::domain_error>([&] { failing.equals(&null_message); });
    check(null_message != failing, "null left message rejects before calling the non-null right provider");
    rejects<std::domain_error>([&] { failing.hash_code(); });
    std::weak_ptr<Message> lifetime;
    Result::Ptr retained;
    {
        auto owned = std::make_shared<ValueMessage>(11); lifetime = owned;
        auto result = std::make_shared<Result>(12, owned); retained = result->copy();
    }
    check(!lifetime.expired() && retained->num_rows() == 12, "runtime result copy retains its actual message");
    retained.reset();
    check(lifetime.expired(), "last runtime result releases message; no planning root or native qualification is introduced");
}

// The fixed case class has one Long field and no validation. Commit success
// ordering is owned by writeWithV2, not by this description object's constructor.
void stream_writer_commit_progress_definition() {
    using Progress = e::datasources::v2::StreamWriterCommitProgress;
    static_assert(std::is_final_v<Progress> && !std::is_base_of_v<e::SparkPlan, Progress>);
    static_assert(std::is_convertible_v<const Progress *, const e::PlanningHeapObject *>);
    static_assert(std::is_same_v<decltype(std::declval<const Progress &>().num_output_rows()), int64_t>);
    for (int64_t count : {std::numeric_limits<int64_t>::min(), int64_t(-1), int64_t(0), int64_t(1),
                         int64_t(1) << 40, std::numeric_limits<int64_t>::max()}) {
        auto progress = make<Progress>(count), same = make<Progress>(count), copy = progress->copy();
        check(progress->num_output_rows() == count && same != progress && copy != progress &&
            *same == *progress && *copy == *progress && same->hash_code() == progress->hash_code(),
            "commit progress retains full source Long domain and single-field structural equality/copy");
        const int64_t replacement = count == 0 ? 1 : 0;
        auto changed = progress->copy(replacement);
        check(changed->num_output_rows() == replacement && *changed != *progress && progress->num_output_rows() == count,
            "commit progress copy preserves explicit zero replacement and original immutable field");
    }
}

// DataWriterFactory.java uses Int partitionId and Long taskAttemptId, not a
// partition-local attempt number. Definition fixture throws before any writer exists.
void data_writer_factory_definition() {
    using Factory = lemo::connector::DataWriterFactory;
    using Writer = lemo::connector::DataWriter<c::InternalRow>;
    static_assert(std::is_abstract_v<Factory> && !std::is_base_of_v<e::PlanningHeapObject, Factory>);
    static_assert(std::is_same_v<decltype(std::declval<Factory &>().create_writer(int32_t{}, int64_t{})), std::shared_ptr<Writer>>);
    struct Failure final : std::runtime_error { Failure() : std::runtime_error("no actual writer installed") {} };
    struct Provider final : Factory {
        std::shared_ptr<Writer> create_writer(int32_t partition_id, int64_t task_id) override {
            ++calls; observed_partition = partition_id; observed_task = task_id;
            throw Failure();
        }
        int calls = 0;
        int32_t observed_partition = 0;
        int64_t observed_task = 0;
    } provider;
    Factory &role = provider;
    int calls = 0;
    for (int32_t partition : {std::numeric_limits<int32_t>::min(), int32_t(-1), int32_t(0), std::numeric_limits<int32_t>::max()}) {
        for (int64_t task : {std::numeric_limits<int64_t>::min(), int64_t(-1), int64_t(0), int64_t(1) << 40,
                            std::numeric_limits<int64_t>::max()}) {
            rejects<Failure>([&] { role.create_writer(partition, task); });
            check(provider.calls == ++calls && provider.observed_partition == partition && provider.observed_task == task,
                "factory dispatch preserves full signed source id widths/order and propagates provider failure");
        }
    }
}

class ScanRelationDefinition final : public lemo::sql::sources::BaseRelation {
    using Fields = c::PlanningFields<cppgc::Member<const e::QueryExecutionSession>, std::string>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<ScanRelationDefinition>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Borrow<e::QueryExecutionSession> session, std::string text) {
        return {Fields({access.member(session), std::move(text)})};
    }
public:
    ScanRelationDefinition(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : BaseRelation(access), fields_(std::move(args.fields)) {}
    e::QueryExecutionSession::Ptr spark_session() const override { ++session_reads; return e::CurrentAccess::get().local(fields_.get<0>()); }
    c::PlanSchema schema() const override { ++schema_reads; throw std::logic_error("scan definition must not read schema"); }
    std::string to_string() const override { ++name_reads; return fields_.get<1>(); }
    void set_text(std::string text) const { fields_.get<1>() = std::move(text); }
    void Trace(cppgc::Visitor *v) const override { BaseRelation::Trace(v); fields_.Trace(v); }
    mutable int name_reads = 0, session_reads = 0, schema_reads = 0;
private:
    mutable Fields fields_;
};
class DataSourceScanDefinition final : public e::DataSourceScanExec {
    using Id = std::optional<c::QualifiedNative<c::TableIdentifier>>;
    using Fields = c::PlanningFields<cppgc::Member<const ScanRelationDefinition>, Id, bool>;
    struct GCArgs { GCBase base; PreparedScan scan; Fields fields; };
    friend struct c::NodeFactory<DataSourceScanDefinition>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Borrow<ScanRelationDefinition> relation,
            std::optional<c::TableIdentifier> id = std::nullopt, bool prefix = false) {
        auto scan = prepare_scan(access, access.cast<const lemo::sql::sources::BaseRelation>(relation), id);
        Id stored; if (id) stored = c::qualify_native(*id);
        return {prepare_base(access), std::move(scan), Fields({access.member(relation), std::move(stored), prefix})};
    }
public:
    DataSourceScanDefinition(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : DataSourceScanExec(access, std::move(args.base), std::move(args.scan)), fields_(std::move(args.fields)) {}
    lemo::sql::sources::BaseRelation::Ptr relation() const override {
        auto access = e::CurrentAccess::get(); return access.cast<const lemo::sql::sources::BaseRelation>(access.local(fields_.get<0>()));
    }
    std::optional<c::TableIdentifier> table_identifier() const override {
        if (fields_.get<1>()) return fields_.get<1>()->get(); return {};
    }
    Borrow<c::SparkDataStream> get_stream() const override { return {}; }
    std::vector<e::PlanningRDD::Ptr> input_rdds() const override { throw std::logic_error("no actual scan RDD"); }
    Attributes output() const override { return {}; }
    const std::string &prefix() const { return node_name_prefix(); }
    int32_t metadata_length() const { return max_metadata_value_length(); }
    e::QueryExecutionSession::Ptr captured_session() const { return copy_context_session(); }
    std::string redact_for_definition(const std::string &text) const { return redact(text); }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *v) const override { DataSourceScanExec::Trace(v); fields_.Trace(v); }
    mutable int metadata_reads = 0;
protected:
    const std::string &node_name_prefix() const override {
        static const std::string file = "File";
        return fields_.get<2>() ? file : DataSourceScanExec::node_name_prefix();
    }
    Metadata metadata() const override { ++metadata_reads; return {{"Location", "private"}}; }
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        check(children.empty(), "scan definition is a source leaf");
        auto access = e::CurrentAccess::get();
        return make<DataSourceScanDefinition>(access.local(fields_.get<0>()), table_identifier(), fields_.get<2>());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        check(expressions.empty(), "scan definition has no expression fields"); return copy_with_children({});
    }
    bool same_parameters(const e::SparkPlan &other) const override { return this == &other; }
    size_t parameter_hash() const override { return 0; }
    e::PlanningRDD::Ptr do_execute() const override { throw std::logic_error("no scan execution installed"); }
private:
    Fields fields_;
};
void data_source_scan_definition(Borrow<Session> session) {
    using Scan = e::DataSourceScanExec;
    using Conf = lemo::sql::internal::SQLConf;
    static_assert(std::is_abstract_v<Scan> && std::is_base_of_v<e::LeafExecNode, Scan> &&
        std::is_base_of_v<e::StreamSourceAwareSparkPlan, Scan> && std::is_convertible_v<const Scan *, const e::SparkPlan *>);
    static_assert(std::is_same_v<decltype(std::declval<const Scan &>().relation()), lemo::sql::sources::BaseRelation::Ptr>);
    static_assert(std::is_same_v<decltype(std::declval<const Scan &>().table_identifier()), std::optional<c::TableIdentifier>>);
    auto relation = make<ScanRelationDefinition>(session, "provider");
    auto conf = Conf::get(); conf->set_conf_string("spark.sql.maxMetadataStringLength", "101");
    auto plain = make<DataSourceScanDefinition>(relation);
    check(plain->node_name() == "Scan provider " && plain->prefix().empty() && plain->metadata_length() == 101 &&
        !plain->captured_session() && !plain->table_identifier() && !plain->get_stream(),
        "source eager name retains trailing space without table; null Session uses actual fallback SQLConf");
    conf->set_conf_string("spark.sql.maxMetadataStringLength", "103");
    check(plain->metadata_length() == 101 && relation->name_reads == 1, "eager name and metadata length do not refresh on getters");
    Borrow<DataSourceScanDefinition> original;
    {
        auto active = session->activate_query(); Conf::get()->set_conf_string("spark.sql.maxMetadataStringLength", "37");
        original = make<DataSourceScanDefinition>(relation, c::TableIdentifier("tab", "db", "cat"), true);
        check(original->node_name() == "Scan provider cat.db.tab" && original->prefix() == "File" &&
            original->metadata_length() == 37 && original->captured_session() == session,
            "prefix is independent of eager nodeName and actual active Session owns conf");
        Conf::get()->set_conf_string("spark.sql.maxMetadataStringLength", "41");
    }
    auto other = make<Session>(session->native_rdd_backend());
    relation->set_text("changed");
    {
        auto active = other->activate_query(); Conf::get()->set_conf_string("spark.sql.maxMetadataStringLength", "53");
        auto copy = e::CurrentAccess::get().cast<const DataSourceScanDefinition>(original->make_copy({}));
        auto clone = e::CurrentAccess::get().cast<const DataSourceScanDefinition>(original->clone());
        check(copy->captured_session() == session && copy->metadata_length() == 41 && clone->captured_session() == other &&
            clone->metadata_length() == 53 && copy->node_name() == "Scan changed cat.db.tab" &&
            original->node_name() == "Scan provider cat.db.tab" && original->metadata_length() == 37 &&
            e::QueryExecutionSession::active_session() == other && Conf::get()->max_metadata_string_length() == 53,
            "public makeCopy uses original Session; clone uses current Session; eager values reconstruct and caller restores");
    }
    // Literal source-oracle expectations, independent of native formatting branches.
    const std::vector<std::pair<c::TableIdentifier, std::string>> names{
        {c::TableIdentifier(""), ""}, {c::TableIdentifier("t", ""), ".t"},
        {c::TableIdentifier("t", "", ""), "..t"}, {c::TableIdentifier("t", "d", ""), ".d.t"},
        {c::TableIdentifier("t", "d", "c"), "c.d.t"}};
    for (const auto &entry : names) {
        const auto &id = entry.first;
        const auto &expected = entry.second;
        check(id.unquoted_string() == expected, "source identifier preserves defined empty name segments");
        auto named = make<DataSourceScanDefinition>(relation, id);
        check(named->table_identifier() && *named->table_identifier() == id && named->node_name() == "Scan changed " + expected,
            "Some empty identifier remains Some and eager name follows source unquotedString");
    }
    rejects<std::logic_error>([&] { original->simple_string(); });
    rejects<std::logic_error>([&] { original->verbose_string_with_operator_id(); });
    rejects<std::logic_error>([&] { original->redact_for_definition("private"); });
    rejects<std::logic_error>([&] { original->input_rdds(); });
    check(original->metadata_reads == 0 && relation->schema_reads == 0 && relation->session_reads == 0 &&
        std::string(Scan::num_output_rows_key) == "numOutputRows", "display mocks do not claim redaction or query provider metadata/schema/Session");
    conf->unset_conf("spark.sql.maxMetadataStringLength");
    { auto active = session->activate_query(); Conf::get()->unset_conf("spark.sql.maxMetadataStringLength"); }
}

// JLS 4.2.1/4.12.5 and 10.2/10.4/10.7: byte is signed, new cells
// initialize zero, aliases share cells, clone has new identity and separate cells.
void code_byte_array_definition() {
    using Bytes = c::ByteArray;
    static_assert(std::is_final_v<Bytes> && std::is_base_of_v<e::PlanningHeapObject, Bytes> && !std::is_base_of_v<e::SparkPlan, Bytes>);
    static_assert(std::is_same_v<Bytes::Value, int8_t> && std::is_same_v<decltype(std::declval<const Bytes &>().length()), int32_t>);
    auto access = e::CurrentAccess::get();
    Bytes::Ptr null_bytes;
    auto empty = make<Bytes>(int32_t(0)), other_empty = make<Bytes>(Bytes::Values{});
    check(!null_bytes && empty && empty->length() == 0 && !access.same_identity(empty, other_empty),
        "null and fresh zero-length byte arrays remain distinct references");
    auto bytes = make<Bytes>(int32_t(4));
    for (int32_t i = 0; i < bytes->length(); ++i) check(bytes->apply(i) == 0, "new primitive byte cells initialize zero");
    const auto hash = access.identity_hash(bytes);
    auto alias = bytes;
    bytes->update(0, int8_t(-128)); alias->update(1, int8_t(-1)); bytes->update(3, int8_t(127));
    check(access.same_identity(alias, bytes) && alias->apply(0) == -128 && bytes->apply(1) == -1 && bytes->apply(2) == 0 &&
        bytes->apply(3) == 127 && access.identity_hash(bytes) == hash, "signed byte boundaries and alias mutations preserve array identity/hash");
    auto clone = bytes->clone();
    check(!access.same_identity(clone, bytes) && clone->length() == 4 && clone->apply(0) == -128 &&
        clone->apply(1) == -1 && clone->apply(2) == 0 && clone->apply(3) == 127, "clone has new identity and preserves primitive values");
    clone->update(1, int8_t(11));
    check(bytes->apply(1) == -1 && clone->apply(1) == 11, "cloned primitive cells do not share mutable storage");
    auto same_values = make<Bytes>(Bytes::Values{int8_t(-128), int8_t(-1), int8_t(0), int8_t(127)});
    check(!access.same_identity(bytes, same_values), "equal byte contents do not imply source array identity");
    Bytes::Values input{int8_t(2), int8_t(0)};
    auto initialized = make<Bytes>(input); input[0] = 3;
    check(initialized->apply(0) == 2 && initialized->apply(1) == 0, "native initializer snapshot creates an actual independent array");
    rejects<std::length_error>([] { make<Bytes>(int32_t(-1)); });
    rejects<std::out_of_range>([&] { bytes->apply(-1); });
    rejects<std::out_of_range>([&] { bytes->update(4, int8_t(1)); });
    rejects<std::out_of_range>([&] { empty->apply(0); });
    rejects<std::out_of_range>([&] { empty->update(0, int8_t(1)); });
}

void contracts(){
    code_byte_array_definition();
    data_writer_factory_definition();
    stream_writer_commit_progress_definition();
    data_writing_spark_task_result_definition();
    writing_spark_task_definition();
    physical_write_info_definition();
    batch_write_definition();
    auto runtime=lemo::NativePlanningRuntime::create_native_safe();
    auto context=lemo::NativeSparkContext::create_native_safe(&command_call_site);
    auto services=lemo::NativePlanningServicesAttachment::create_runtime(runtime,context);
    auto backend=make<lemo::NativeSparkPlanRDDBackend>(services);auto session=make<Session>(backend);
    v2_table_write_definition(session);
    auto empty_lease = lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(runtime->database()));
    auto empty_write_result = lemo::collected_native_subquery_result(
        std::make_shared<lemo::NativeLocalRelationData>(empty_lease, d::vector<d::LogicalType>{}));
    v2_existing_write_definition(session, empty_write_result);
    ordinary_write_strategy_dispatch(session, empty_write_result);
    create_replace_strategy_dispatch(session);
    ctas_strategy_dispatch(session);
    alter_property_strategy_dispatch(session);
    index_strategy_dispatch(session);
    namespace_strategy_dispatch(session);
    table_description_strategy_dispatch(session);
    unsupported_v2_command_routes(session);
    persistent_function_strategy_dispatch(session);
    view_metadata_strategy_dispatch(session);
    alter_column_strategy_dispatch(session);
    partition_strategy_dispatch(session, empty_lease);
    single_partition_mutation_contracts(session, empty_lease);
    rename_truncate_partition_contracts(session, empty_lease);
    atomic_partition_mutation_contracts(session, empty_lease);
    v1_write_strategy_dispatch(session, empty_write_result);
    data_source_scan_definition(session);
    sample_metrics_definition(session);
    whole_stage_metrics_definition(session);
    sort_metrics_definition(session);
    columnar_to_row_metrics_definition(session);
    copy_context_guard_definition(session);
    debug_metric_lease_definition(session);
    debug_column_metrics_definition(session);
    debug_exec_definition(session);
    atomic_replace_table_as_select_definition(session);
    replace_table_as_select_definition(session);
    atomic_create_table_as_select_definition(session);
    create_table_as_select_definition(session);
    atomic_replace_table_definition(session);
    overwrite_by_expression_v1_definition(session);
    append_data_v1_definition(session);
    drop_variable_definition(session);
    set_variable_definition(session);
    create_variable_definition(session);
    variable_strategy_dispatch(session);
    listing_strategy_dispatch(session);
    describe_table_definition(session);
    describe_column_definition(session);
    show_table_properties_definition(session);
    drop_namespace_definition(session);
    alter_namespace_set_properties_definition(session);
    unset_namespace_properties_command_execution(session);
    create_namespace_definition(session);
    describe_namespace_definition(session);
    show_columns_definition(session);
    show_create_table_definition(session);
    show_functions_definition(session);
    show_namespaces_definition(session);
    show_tables_definition(session);
    create_view_resolution();
    alter_view_as_resolution();
    analyzed_view_command_planning(session);
    resolved_view_command_planning(session);
    resolved_sql_function_planning(session);
    hive_projection_planning(session);
    show_tables_extended_definition(session);
    refresh_table_definition(session);
    drop_table_definition(session);
    truncate_table_definition(session);
    catalog_control_command_execution(session);
    refresh_resource_command_execution(session);
    set_catalog_and_namespace_definition(session);
    drop_index_definition(session);
    create_index_definition(session);
    delete_from_table_definition(session);
    rename_table_definition(session);
    alter_table_definition(session);
    create_table_definition(session);
    replace_table_definition(session);
    auto connection=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(runtime->database()));
    auto rows=collect(connection,"SELECT i::INTEGER FROM range(3) t(i)");
    auto state=make<State>(rows);auto logical=make<Run>(state);auto executed=make<cmd::ExecutedCommandExec>(logical,session);
    check(executed->children().empty()&&executed->inner_children().size()==1&&executed->inner_children()[0]==logical&&
        executed->output()==logical->output()&&executed->node_name()=="Execute FixtureCommand"&&executed->metrics().empty(),"ExecutedCommand source tree/output/metric roles");
    auto unbound_state = make<State>(rows);
    auto unbound = make<cmd::ExecutedCommandExec>(make<Run>(unbound_state), session);
    rejects<std::logic_error>([&] { unbound->execute(); });
    check(unbound_state->calls == 0, "missing command RDD backend must reject before effects");
    check(unbound->execute_collect() == rows && unbound_state->calls == 1,
        "direct command collection does not require an RDD backend");
    shared_entry_points(executed,state,backend);
    auto build=make<c::LocalRelation>(logical->output());auto physical=make<e::EmptyRelationExec>(build);
    auto unary=make<UnaryRun>(make<State>(rows),build);
    check(unary->children().size()==1&&unary->child()==build&&unary->clone()->children().size()==1,
        "source UnaryRunnableCommand preserves its actual logical child");
    auto unary_exec=make<cmd::ExecutedCommandExec>(unary,session);
    check(unary_exec->execute_collect()==rows,"executed command supports the source unary runnable trait");
    auto write_state=make<State>(rows);auto write=make<Write>(write_state,build);auto writing=make<cmd::DataWritingCommandExec>(write,physical,session);
    auto unbound_write_state = make<State>(rows);
    auto unbound_write = make<cmd::DataWritingCommandExec>(make<Write>(unbound_write_state, build), physical, session);
    rejects<std::logic_error>([&] { unbound_write->execute(); });
    check(unbound_write_state->calls == 0, "missing write RDD backend must reject before effects");
    check(write->query()==build&&write->output_columns()[0]->name()=="renamed"&&
        write->output_columns()[0]->expr_id()==build->output()[0]->expr_id()&&writing->arg_string(25)=="write-args","DataWriting retains query/output names and physical display contract");
    static_assert(std::is_abstract_v<cmd::DataWritingCommand>, "source write command requires concrete names and run");
    const auto original_attribute = build->output()[0]->with_qualifier({"db", "target"})->with_metadata(
        c::MetadataBuilder{}.put("write-description", std::string("retained")).build());
    const auto duplicate_input = make<c::LocalRelation>(c::LogicalPlan::Attributes{original_attribute, original_attribute});
    const auto renamed = cmd::DataWritingCommand::logical_plan_output_with_names(duplicate_input, {"same", "same"});
    check(renamed.size() == 2 && renamed[0]->name() == "same" && renamed[1]->name() == "same" &&
        renamed[0]->expr_id() == original_attribute->expr_id() && renamed[1]->expr_id() == original_attribute->expr_id() &&
        renamed[0]->qualifier() == original_attribute->qualifier() && renamed[0]->metadata() == original_attribute->metadata() &&
        renamed[0]->data_type() == original_attribute->data_type() && renamed[0]->nullable() == original_attribute->nullable(),
        "write output renaming is positional, preserves attributes and does not deduplicate names or identities");
    check(cmd::DataWritingCommand::logical_plan_output_with_names(make<c::OneRowRelation>(), {}).empty(),
        "empty analyzed output and empty names stay empty");
    rejects<std::invalid_argument>([&]{cmd::DataWritingCommand::logical_plan_output_with_names({}, {});});
    const auto cte_write = e::CurrentAccess::get().cast<const Write>(write->with_cte_defs({}));
    const auto cte_query = e::CurrentAccess::get().cast<const c::WithCTE>(cte_write->query());
    check(cte_query && cte_query->plan() == build && cte_write->child() == cte_query &&
        cte_write->output_column_names() == write->output_column_names(),
        "CTEInChildren wraps the sole query without replacing the command's name field");
    const auto metric_attempts = session->spark_context_calls;
    session->fail_context = true;
    rejects<std::runtime_error>([&]{(void)write->metrics(session);});
    session->fail_context = false;
    auto actual_metrics=write->metrics(session);auto forwarded=writing->metrics();
    check(session->spark_context_calls == metric_attempts + 2 && write->metrics({}) == actual_metrics,
        "failed lazy write metric initialization retries; successful cache does not re-read its Session");
    const auto write_clone = e::CurrentAccess::get().cast<const Write>(write->clone());
    rejects<std::invalid_argument>([&]{(void)write_clone->metrics({});});
    check(write_clone->query() != write->query() && write_clone->query()->fast_equals(*write->query()),
        "ordinary command clone copies its actual child and rebuilds lazy write metrics");

    check(actual_metrics.size()==6&&forwarded==actual_metrics&&write->metrics(session)==actual_metrics,"DataWriting source six registered metrics are shared by command and exec");
    actual_metrics.at("numFiles")->add(7);check(writing->metrics().at("numFiles")->value()==7,"physical metrics alias actual logical command accumulators");
    auto target=e::datasources::BasicWriteJobStatsTracker::metrics(*context);cmd::DataWritingCommand::propogate_metrics(session,*write,target);
    check(target.at("numFiles")->value()==7,"write metric propagation retains the source copy direction");
    shared_entry_points(writing,write_state,backend);check(write_state->observed_child()==physical,"writing command receives the exact planned physical child");
    auto v2_state=make<State>(rows);auto v2=make<V2>(v2_state,session);check(v2->produced_attributes()==v2->output_set(),"V2 produces its declared output");
    shared_entry_points(v2,v2_state,backend);
    v2_composition_definition(session,rows,backend);
    auto one=rows->take(1);check(v2->adapt_row(one)==one,"immutable native row safely supplies V2 encoder role");
    rejects<std::invalid_argument>([&]{v2->adapt_row(rows);});
    auto v2_invalid_state=make<State>(rows);auto v2_invalid=make<V2>(v2_invalid_state,session);
    v2_invalid_state->result(collect(connection,"SELECT 1::DOUBLE"));
    rejects<std::invalid_argument>([&]{e::CurrentAccess::get().cast<const e::datasources::v2::V2CommandExec>(v2_invalid)->execute_collect();});
    v2_invalid_state->result(rows);check(v2_invalid->execute_collect()==rows&&v2_invalid_state->calls==2,
        "V2 schema conversion failure does not publish the role cache");
    auto invalid_state=make<State>(rows);auto invalid=make<cmd::ExecutedCommandExec>(make<Run>(invalid_state),session);
    invalid_state->result(collect(connection,"SELECT 1::DOUBLE"));rejects<std::invalid_argument>([&]{invalid->execute_collect();});
    invalid_state->result(rows);check(invalid->execute_collect()==rows&&invalid_state->calls==2,"failed native schema conversion is not cached as command success");
    rejects<c::CatalystInternalError>([&]{cmd::DataWritingCommand::logical_plan_output_with_names(build,{});});
    auto empty=lemo::collected_native_plan_result(std::make_shared<lemo::NativeLocalRelationData>(connection,d::vector<d::LogicalType>{}));
    auto empty_exec=make<cmd::ExecutedCommandExec>(make<Run>(make<State>(empty)),session);
    check(empty_exec->execute_collect()->row_count()==0&&empty_exec->output().empty(),"zero-column command has an actual completed empty result");
    text_commands(session,connection);
    describe_function_planning(session, connection);
    show_catalogs_command_execution(session, connection);
    show_current_namespace_command_execution(session, connection);
}
void retained_result(){
    e::PlanningHeapHost host;std::weak_ptr<d::Connection> connection;
    auto root=host.export_root([&](e::PlanningOwnerAccess &){
        auto thread=lemo::util::ThreadContext::bind_root();lemo::test::initialize_planner_conf();
        auto runtime=lemo::NativePlanningRuntime::create_native_safe();
        auto context=lemo::NativeSparkContext::create_native_safe(&command_call_site);
        auto backend=make<lemo::NativeSparkPlanRDDBackend>(lemo::NativePlanningServicesAttachment::create_runtime(runtime,context));
        auto lease=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(runtime->database()));connection=lease.get();
        auto state=make<State>(collect(lease,"SELECT i::INTEGER FROM range(3)t(i)"));
        auto plan=make<cmd::ExecutedCommandExec>(make<Run>(state),make<Session>(backend));
        check(plan->execute_collect()->row_count()==3,"retained command completed once");return plan;
    });
    host.collect();check(!connection.expired(),"command result retains its native data/connection across GC");
    host.invoke([&](e::PlanningOwnerAccess &access){
        auto thread=lemo::util::ThreadContext::bind_root();lemo::test::initialize_planner_conf();
        auto plan=access.borrow(root);check(plan->execute_tail(1)->row_count()==1,"cached command data survives owner-frame replacement");
        auto logical=access.cast<const Run>(plan->cmd());check(logical->state()->calls==1,"collection cannot repeat completed side effects");
    });
    root.reset();host.collect();check(connection.expired(),"last command root releases native completed data/connection");host.close();
}
void retained_v2_role_result() {
    e::PlanningHeapHost host;
    std::weak_ptr<d::Connection> connection;
    using Role = e::datasources::v2::V2CommandExec;
    using Unary = ComposedV2<e::UnaryExecNode>;
    auto root = host.export_root([&](e::PlanningOwnerAccess &access) {
        auto thread = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        auto runtime = lemo::NativePlanningRuntime::create_native_safe();
        auto context = lemo::NativeSparkContext::create_native_safe(&command_call_site);
        auto backend = make<lemo::NativeSparkPlanRDDBackend>(lemo::NativePlanningServicesAttachment::create_runtime(runtime, context));
        auto lease = lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(runtime->database()));
        connection = lease.get();
        auto state = make<State>(collect(lease, "SELECT i::INTEGER FROM range(3)t(i)"));
        auto child = make<e::EmptyRelationExec>(make<c::LocalRelation>(state->output()));
        auto plan = make<Unary>(state, make<Session>(backend), e::SparkPlan::Children{child});
        auto role = access.cast<const Role>(plan);
        check(role->execute_collect()->row_count() == 3, "V2 role retains one actual completed native result");
        return role; // Persist the mixin view only, not an additional plan root.
    });
    host.collect();
    check(!connection.expired(), "V2 role root traces its actual plan, Session and completed native result");
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto thread = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        auto role = access.borrow(root);
        auto plan = access.cast<const Unary>(role->spark_plan());
        check(plan && plan->child()->output().size() == 1 && role->session() &&
            role->execute_tail(1)->row_count() == 1 && plan->execute_collect()->row_count() == 3 && plan->state()->calls == 1,
            "V2 mixin root survives GC/frame changes with one plan cache and its real child");
    });
    root.reset();
    host.collect();
    check(connection.expired(), "last V2 role root releases completed native ownership");
    host.close();
}
void retained_v2_table_write_definition() {
    using Role = e::datasources::v2::V2CommandExec;
    using Progress = e::datasources::v2::StreamWriterCommitProgress;
    e::PlanningHeapHost host;
    std::weak_ptr<e::metric::SQLMetric> metric;
    auto root = host.export_root([&](e::PlanningOwnerAccess &access) {
        auto thread = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        auto runtime = lemo::NativePlanningRuntime::create_native_safe();
        auto context = lemo::NativeSparkContext::create_native_safe(&command_call_site);
        auto backend = make<lemo::NativeSparkPlanRDDBackend>(lemo::NativePlanningServicesAttachment::create_runtime(runtime, context));
        auto query = make<e::EmptyRelationExec>(make<c::LocalRelation>(c::LogicalPlan::Attributes{
            make<c::AttributeReference>("kept", d::LogicalType::INTEGER)}));
        auto handle = e::metric::SQLMetric::create_native("sum");
        handle->set(int64_t(37)); metric = handle;
        auto plan = make<TableWriteDefinition>(make<Session>(backend), query, "kept", e::metric::SQLMetricMap{{"kept", handle}});
        plan->set_commit_progress(TableWriteDefinition::Progress{make<Progress>(int64_t(-22))});
        check(plan->metrics().at("kept") == handle, "resolve actual metric map before exporting only the V2 role root");
        return access.cast<const Role>(plan);
    });
    host.collect();
    check(!metric.expired(), "V2 table write role root retains custom/lazy metric handles across owner frames and GC");
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto thread = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        auto role = access.borrow(root);
        auto plan = access.cast<const TableWriteDefinition>(role->spark_plan());
        auto progress = plan->commit_progress();
        check(role->session() && plan->query()->output()[0]->name() == "kept" && progress && *progress &&
              (*progress)->num_output_rows() == -22 && plan->metrics().at("kept")->value() == 37,
            "one role root traces Session, query, optional progress and cached native metrics");
    });
    root.reset(); host.collect();
    check(metric.expired(), "last table write role root releases custom and cached metric ownership");
    host.close();
}
void retained_v2_existing_write_definition() {
    using Role = e::datasources::v2::V2CommandExec;
    e::PlanningHeapHost host;
    std::weak_ptr<d::Connection> connection;
    auto root = host.export_root([&](e::PlanningOwnerAccess &access) {
        auto thread = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        auto runtime = lemo::NativePlanningRuntime::create_native_safe();
        auto context = lemo::NativeSparkContext::create_native_safe(&command_call_site);
        auto backend = make<lemo::NativeSparkPlanRDDBackend>(lemo::NativePlanningServicesAttachment::create_runtime(runtime, context));
        auto lease = lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(runtime->database()));
        connection = lease.get();
        auto rows = lemo::collected_native_subquery_result(
            std::make_shared<lemo::NativeLocalRelationData>(lease, d::vector<d::LogicalType>{}));
        auto state = make<ExistingWriteState>(rows);
        auto writer = make<ExistingWriteProvider>(state, make<DefinitionBatchWrite>());
        auto refresh = make<ExistingWriteRefresh>(state);
        auto query = make<e::EmptyRelationExec>(make<c::LocalRelation>(c::LogicalPlan::Attributes{}));
        auto plan = make<ExistingWriteDefinition>(make<Session>(backend), query, writer, refresh, state);
        (void)plan->metrics();
        return access.cast<const Role>(plan);
    });
    host.collect(); check(!connection.expired(), "existing-write fixture result is retained through its managed role graph");
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto thread = lemo::util::ThreadContext::bind_root(); lemo::test::initialize_planner_conf();
        auto role = access.borrow(root);
        auto plan = access.cast<const ExistingWriteDefinition>(role->spark_plan());
        auto writer = access.cast<const ExistingWriteProvider>(plan->write());
        check(writer && writer->state() == plan->state() && writer->state()->supported_calls() == 1 &&
              plan->query() && plan->refresh_cache() && role->session() && plan->metrics().empty(),
            "base write Member/eager metrics and concrete query/callback survive GC without re-running provider capture");
        plan->state()->reset();
        check(plan->invoke_run() == plan->state()->rows() && plan->state()->events() ==
              std::vector<std::string>({"toBatch", "write", "post", "refresh"}),
            "retained fixtures exercise only the source control-flow skeleton with an already-completed native result");
    });
    root.reset(); host.collect();
    check(connection.expired(), "last existing-write role root releases the fixture's native completed backing");
    host.close();
}
struct Directory{fs::path path;Directory(){auto pattern=(fs::temp_directory_path()/"lemo-command-XXXXXX").string();check(mkdtemp(pattern.data()),"create command fixture directory");path=pattern;}~Directory(){std::error_code ignored;fs::remove_all(path,ignored);}};
void path_guard(){
    Directory dir;cmd::LocalCommandRootPathInspector files;
    auto conf=c::NativeSQLConfLease::create();lemo::sql::internal::SQLConf::ExistingScope scope(conf.get());
    check(!conf.get()->allow_non_empty_location_in_ctas(),"CTAS nonempty location flag retains fixed default false");
    struct RootProbe final : cmd::CommandRootPathInspector {
        bool present = false, directory = false, nonempty = false;
        mutable std::vector<std::string> calls;
        bool exists(const std::string &) const override { calls.push_back("exists"); return present; }
        bool is_directory(const std::string &) const override { calls.push_back("directory"); return directory; }
        bool has_children(const std::string &) const override { calls.push_back("children"); return nonempty; }
    } probe;
    using Mode = lemo::sql::SaveMode;
    for (auto mode : {Mode::Append, Mode::Overwrite, Mode::Ignore})
        cmd::DataWritingCommand::assert_empty_root_path("metadata-only", mode, probe);
    check(probe.calls.empty(), "non-ErrorIfExists modes never consult the filesystem inspector");
    cmd::DataWritingCommand::assert_empty_root_path("metadata-only", Mode::ErrorIfExists, probe);
    check(probe.calls == std::vector<std::string>{"exists"}, "missing root short-circuits directory/list lookup");
    probe.calls.clear(); probe.present = true;
    cmd::DataWritingCommand::assert_empty_root_path("metadata-only", Mode::ErrorIfExists, probe);
    check(probe.calls == std::vector<std::string>({"exists", "directory"}), "regular file short-circuits list lookup");
    probe.calls.clear(); probe.directory = true;
    cmd::DataWritingCommand::assert_empty_root_path("metadata-only", Mode::ErrorIfExists, probe);
    check(probe.calls == std::vector<std::string>({"exists", "directory", "children"}), "empty directory checks statuses in source order");
    probe.calls.clear(); probe.nonempty = true;
    rejects<c::AnalysisException>([&]{cmd::DataWritingCommand::assert_empty_root_path("metadata-only", Mode::ErrorIfExists, probe);});
    conf.get()->set_conf_string("spark.sql.legacy.allowNonEmptyLocationInCTAS", "true"); probe.calls.clear();
    cmd::DataWritingCommand::assert_empty_root_path("metadata-only", Mode::ErrorIfExists, probe);
    check(probe.calls.empty(), "explicit legacy location opt-out never consults the inspector");
    conf.get()->set_conf_string("spark.sql.legacy.allowNonEmptyLocationInCTAS", "false");

    cmd::DataWritingCommand::assert_empty_root_path((dir.path/"missing").string(),lemo::sql::SaveMode::ErrorIfExists,files);
    cmd::DataWritingCommand::assert_empty_root_path(dir.path.string(),lemo::sql::SaveMode::ErrorIfExists,files);
    {std::ofstream out(dir.path/"data");out<<"existing";}
    bool failed=false;try{cmd::DataWritingCommand::assert_empty_root_path(dir.path.string(),lemo::sql::SaveMode::ErrorIfExists,files);}
    catch(const c::AnalysisException &error){failed=error.condition=="_LEGACY_ERROR_TEMP_1241"&&error.parameters.at("tablePath")==dir.path.string();}
    check(failed,"CTAS rejects an actually nonempty local directory using original error identity");
    for(auto mode:{lemo::sql::SaveMode::Append,lemo::sql::SaveMode::Overwrite,lemo::sql::SaveMode::Ignore})cmd::DataWritingCommand::assert_empty_root_path(dir.path.string(),mode,files);
    cmd::DataWritingCommand::assert_empty_root_path((dir.path/"data").string(),lemo::sql::SaveMode::ErrorIfExists,files);
    conf.get()->set_conf_string("spark.sql.legacy.allowNonEmptyLocationInCTAS","true");cmd::DataWritingCommand::assert_empty_root_path(dir.path.string(),lemo::sql::SaveMode::ErrorIfExists,files);
    rejects<std::invalid_argument>([&]{files.exists("hdfs://authority/path");});
}
}

static int run_contract() {
try{e::PlanningHeapHost host;host.invoke([](e::PlanningOwnerAccess &){auto root=lemo::util::ThreadContext::bind_root();lemo::test::initialize_planner_conf();contracts();path_guard();});retained_result();retained_v2_role_result();retained_v2_table_write_definition();retained_v2_existing_write_definition();}catch(const std::exception &error){ADD_FAILURE() <<error.what()<<'\n';return 1;}
    return 0;
}

TEST(SparkCommandExec, CommandExecutionAndRetainedResultLifetime) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
