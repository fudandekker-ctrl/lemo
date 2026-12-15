#include "gtest_runner.hpp"
#include "lemo/execution/datasources/insert_into_hadoop_fs_relation_command.hpp"
#include "lemo/execution/datasources/logical_relation.hpp"
#include "lemo/execution/datasources/write_files.hpp"
#include "lemo/execution/adaptive/logical_query_stage.hpp"
#include "lemo/execution/local_table_scan_exec.hpp"
#include "lemo/catalyst/plans/logical/row_level_predicate_commands.hpp"
#include "lemo/catalyst/plans/logical/v2_write_commands.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "../../catalyst/tests/project_schema_description_fixture.hpp"
#include "../../catalyst/tests/cache_description_fixture.hpp"
#include "lemo/catalyst/plans/logical/pivot.hpp"
#include "lemo/catalyst/plans/logical/unpivot.hpp"
#include "lemo/catalyst/plans/logical/transpose.hpp"
#include "lemo/catalyst/plans/logical/v2_column_commands.hpp"
#include "lemo/catalyst/plans/logical/procedure_descriptions.hpp"
#include "lemo/execution/existing_rdd_descriptions.hpp"
#include "lemo/execution/datasources/save_into_data_source_command.hpp"
#include "lemo/execution/hive/hive_write_descriptions.hpp"
#include "lemo/catalyst/plans/logical/r_object_descriptions.hpp"
#include "lemo/catalyst/plans/logical/object_group_descriptions.hpp"
#include "lemo/catalyst/plans/logical/map_partitions_description.hpp"
#include "lemo/catalyst/plans/logical/python_batch_map_descriptions.hpp"
#include "lemo/execution/datasources/v2/write_to_data_source_v2.hpp"
#include "lemo/execution/command_result.hpp"
#include "lemo/execution/empty_relation_exec.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/duckdb/local_relation_data.hpp"
#include "lemo/execution/datasources/v2/scan_builder_holder.hpp"
#include "lemo/catalyst/plans/logical/as_of_join.hpp"
#include "lemo/catalyst/plans/logical/merge_rows.hpp"
#include "../../catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/catalyst/plans/logical/v2_partition_commands.hpp"
#include "lemo/catalyst/plans/logical/unresolved_data_source.hpp"
#include "lemo/execution/command/external_command_executor.hpp"
#include "lemo/execution/command/explain_command.hpp"
#include "lemo/catalyst/plans/logical/sql_scripting_control_descriptions.hpp"
#include "lemo/catalyst/analysis/unresolved_relation.hpp"
#include "lemo/execution/command/create_view_command.hpp"
#include "lemo/execution/datasources/create_temp_view_using.hpp"
#include "lemo/execution/command/alter_view_schema_binding_command.hpp"
#include "lemo/catalyst/expressions/replicate_rows.hpp"
#include "lemo/catalyst/expressions/generators.hpp"
#include "lemo/catalyst/plans/logical/insert_into_statement.hpp"
#include "lemo/catalyst/plans/logical/v2_create_table_as_select.hpp"
#include "lemo/execution/datasources/create_table.hpp"
#include "lemo/catalyst/analysis/sql_function_node.hpp"
#include "lemo/catalyst/plans/logical/v2_create_table_commands.hpp"
#include "lemo/native_planning/catalyst_ranking_window.hpp"
#include "lemo/catalyst/plans/logical/create_index.hpp"
#include "lemo/execution/datasources/insert_into_data_source_command.hpp"
#include "lemo/execution/command/create_data_source_table_as_select_command.hpp"
#include "lemo/execution/command/table_creation_descriptions.hpp"
#include "lemo/execution/command/legacy_column_schema_descriptions.hpp"
#include "lemo/catalyst/plans/logical/v2_column_identity_commands.hpp"
#include "lemo/execution/command/create_sql_function_command.hpp"
#include "lemo/execution/command/insert_into_data_source_dir_command.hpp"
#include "lemo/execution/command/legacy_describe_commands.hpp"
#include "lemo/execution/command/legacy_table_metadata_descriptions.hpp"
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
#include "lemo/execution/command/configuration_descriptions.hpp"
#include "lemo/execution/command/describe_relation_json_command.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/command/partition_command_descriptions.hpp"
#include "lemo/execution/command/table_listing_descriptions.hpp"
#include "lemo/catalyst/expressions/pipe_operators.hpp"
#include "lemo/catalyst/optimizer/cost_based_join_reorder.hpp"
#include "lemo/catalyst/plans/logical/script_transformation.hpp"
#include "lemo/catalyst/plans/logical/resolved_function_plans.hpp"
#include "lemo/catalyst/catalog/functions/v1_function.hpp"
#include "lemo/catalyst/plans/logical/empty_relation.hpp"
/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
#include "lemo/execution/command/table_descriptions.hpp"
#include "lemo/catalyst/plans/logical/domain_join.hpp"
#include "lemo/execution/command/database_descriptions.hpp"
#include "lemo/execution/command/legacy_function_descriptions.hpp"
#include "lemo/execution/command/catalog_control_descriptions.hpp"
#include "lemo/execution/command/resource_descriptions.hpp"
#include "lemo/catalyst/plans/logical/object.hpp"
#include "lemo/catalyst/plans/logical/hint_nodes.hpp"
#include "lemo/catalyst/plans/logical/sql_scripting_descriptions.hpp"
#include "lemo/catalyst/plans/logical/attach_distributed_sequence.hpp"
#include "lemo/catalyst/plans/logical/python_group_descriptions.hpp"
#include "lemo/catalyst/plans/logical/python_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/range.hpp"
#include "lemo/catalyst/plans/logical/hive_table_relation.hpp"
#include "lemo/catalyst/plans/logical/view.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/return_answer.hpp"
#include "lemo/catalyst/plans/logical/subquery.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/plans/logical/cache_table.hpp"
#include "lemo/catalyst/plans/logical/v2_commands.hpp"
#include "lemo/catalyst/analysis/unresolved_table_valued_function.hpp"
#include "lemo/catalyst/plans/logical/with_window_definition.hpp"
#include "lemo/catalyst/analysis/parameterized_query.hpp"
#include "lemo/catalyst/analysis/unresolved_having.hpp"
#include "lemo/catalyst/analysis/unresolved_subquery_column_aliases.hpp"
#include "lemo/catalyst/analysis/unresolved_inline_table.hpp"
#include "lemo/catalyst/analysis/execute_immediate_query.hpp"
#include "lemo/catalyst/encoders/dummy_expression_holder.hpp"
#include "lemo/catalyst/plans/logical/v2_view_commands.hpp"
#include "lemo/catalyst/plans/logical/v2_describe_commands.hpp"
#include "lemo/catalyst/plans/logical/v2_function_commands.hpp"
#include "lemo/catalyst/plans/logical/set_variable.hpp"
#include "lemo/catalyst/plans/logical/catalog_relation_descriptions.hpp"

#include "lemo/catalyst/analysis/plan_with_unresolved_identifier.hpp"
#include "lemo/catalyst/analysis/relation_time_travel.hpp"
#include "lemo/catalyst/plans/logical/v2_show_commands.hpp"
#include "lemo/catalyst/plans/logical/v2_control_commands.hpp"
#include "lemo/catalyst/plans/logical/data_frame_drop_columns.hpp"
#include "lemo/catalyst/plans/logical/insert_into_dir.hpp"
#include "lemo/catalyst/plans/logical/multi_result.hpp"
#include "lemo/catalyst/analysis/unresolved_transpose.hpp"
#include "lemo/catalyst/plans/logical/v2_alter_table_commands.hpp"
#include "lemo/catalyst/analysis/unresolved_catalog_relations.hpp"
#include "lemo/catalyst/plans/logical/v2_catalog_commands.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/native_planning/catalyst_analyzer_read.hpp"
#include "lemo/native_planning/catalyst_optimizer_read.hpp"
#include "lemo/duckdb/builtin_identity.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <duckdb.hpp>
#include <iostream>

namespace {
namespace c = lemo::catalyst;
namespace d = duckdb;
namespace execution = lemo::execution;
using lemo::validate_native_analyzer_read_plan;
using lemo::validate_native_optimizer_read_plan;
template<class F> void rejects(F action, const std::string &expected, int line = __builtin_LINE()) {
    try { action(); }
    catch (const std::exception &error) {
        if (std::string(error.what()).find(expected) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("logical_descriptions_test.cpp:" + std::to_string(line) +
        ": expected rejection: " + expected);
}
class DescriptionExternalRunner final : public execution::command::ExternalCommandRunner {
    using GCArgs = std::tuple<>;
    friend struct c::NodeFactory<DescriptionExternalRunner>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {}; }
public:
    DescriptionExternalRunner(c::PlanningOwnerAccess &access, GCArgs &&) noexcept : ExternalCommandRunner(access) {}
    mutable int calls = 0;
    std::vector<std::string> execute_command(const std::string &, const c::CaseInsensitiveStringMap &) const override { ++calls; return {}; }
};

template<class Role> class DescriptionMappingFunction final : public Role {
    struct GCArgs {}; friend struct c::NodeFactory<DescriptionMappingFunction>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {}; }
public: DescriptionMappingFunction(c::PlanningOwnerAccess &access, GCArgs &&) noexcept : Role(access) {}
};
class AdmissionOpaqueObjectFunction final : public c::NativeFunctionDefinition {
    struct GCArgs {}; friend struct c::NodeFactory<AdmissionOpaqueObjectFunction>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {}; }
public:
    AdmissionOpaqueObjectFunction(c::PlanningOwnerAccess &access,GCArgs &&) noexcept : NativeFunctionDefinition(access) {}
    bool equals(const c::NativeFunctionDefinition &other) const override {return this==&other;}
    size_t hash_code() const override {return c::CurrentAccess::get().identity_hash(local_self<AdmissionOpaqueObjectFunction>());}
};
class AdmissionProcedureCatalog final : public c::ProcedureCatalogDescription {
    struct GCArgs {}; friend struct c::NodeFactory<AdmissionProcedureCatalog>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {}; }
public:
    AdmissionProcedureCatalog(c::PlanningOwnerAccess &access, GCArgs &&) noexcept : ProcedureCatalogDescription(access) {}
    mutable int calls = 0;
    void initialize(std::string, c::CaseInsensitiveStringMap) const override { ++calls; throw std::runtime_error("unexpected catalog initialization"); }
    std::string name() const override { ++calls; throw std::runtime_error("unexpected catalog name"); }
};
class AdmissionBoundProcedure final : public c::BoundProcedureDescription {
    struct GCArgs {}; friend struct c::NodeFactory<AdmissionBoundProcedure>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {}; }
public:
    AdmissionBoundProcedure(c::PlanningOwnerAccess &access, GCArgs &&) noexcept : BoundProcedureDescription(access) {}
    mutable int calls = 0;
    std::vector<c::AnnotatedType> parameter_types() const override { ++calls; throw std::runtime_error("unexpected bound procedure parameters"); }
};
class AdmissionRDDSession final : public execution::QueryExecutionSession {
    struct GCArgs {}; friend struct c::NodeFactory<AdmissionRDDSession>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {}; }
public:
    AdmissionRDDSession(c::PlanningOwnerAccess &access, GCArgs &&) noexcept : QueryExecutionSession(access) {}
    mutable int calls = 0;
    std::unique_ptr<ActiveScope> activate() const override { ++calls; throw std::runtime_error("unexpected RDD session"); }
    c::PlanningBorrow<const c::Analyzer> analyzer() const override { ++calls; throw std::runtime_error("unexpected RDD analyzer"); }
    c::PlanningBorrow<const c::Optimizer> optimizer() const override { ++calls; throw std::runtime_error("unexpected RDD optimizer"); }
    c::PlanningBorrow<const execution::SparkPlanner> planner() const override { ++calls; throw std::runtime_error("unexpected RDD planner"); }
    std::shared_ptr<const lemo::sql::internal::SQLConf> sql_conf() const override { ++calls; throw std::runtime_error("unexpected RDD SQLConf"); }
    LogicalRules plan_normalization_rules() const override { ++calls; throw std::runtime_error("unexpected RDD normalization rules"); }
    bool unsupported_operation_check_enabled() const override { ++calls; throw std::runtime_error("unexpected RDD checker"); }
    void check_for_batch(LogicalPtr) const override { ++calls; throw std::runtime_error("unexpected RDD batch checker"); }
    void analysis_error(c::PlanningBorrow<const execution::QueryExecution>, c::PlanningFailure::Ptr) const override { ++calls; throw std::runtime_error("unexpected RDD error callback"); }
};
class AdmissionHiveFormat final : public execution::datasources::FileFormat {
    struct GCArgs {}; friend struct c::NodeFactory<AdmissionHiveFormat>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {}; }
public:
    AdmissionHiveFormat(c::PlanningOwnerAccess &access, GCArgs &&) noexcept : FileFormat(access) {}
    mutable int calls = 0;
    std::optional<c::PlanSchema> infer_schema(execution::QueryExecutionSession::Ptr, const std::map<std::string, std::string> &, const std::vector<execution::datasources::FileFormatFileStatus> &) const override { ++calls; throw std::runtime_error("unexpected Hive schema"); }
    execution::datasources::OutputWriterFactory::Ptr prepare_write(execution::QueryExecutionSession::Ptr, execution::datasources::FileWriteJobContext &, const c::CaseInsensitiveStringMap &, const c::PlanSchema &) const override { ++calls; throw std::runtime_error("unexpected Hive write"); }
};
class DescriptionMappingClass final : public c::ObjectClassDescription {
    struct GCArgs {}; friend struct c::NodeFactory<DescriptionMappingClass>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {}; }
public: DescriptionMappingClass(c::PlanningOwnerAccess &access, GCArgs &&) noexcept : ObjectClassDescription(access) {}
    bool is_primitive() const override { throw std::runtime_error("unexpected object class metadata callback"); }
};
class DescriptionResourceProfile final : public c::ResourceProfileDescription {
    struct GCArgs { std::tuple<int> fields; };
    friend struct c::NodeFactory<DescriptionResourceProfile>;
    static GCArgs prepare(c::PlanningOwnerAccess &, int identity) { return {{identity}}; }
public:
    DescriptionResourceProfile(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : ResourceProfileDescription(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { ResourceProfileDescription::Trace(visitor); fields_.Trace(visitor); }
    mutable int metadata_calls = 0;
    bool same_profile(const c::ResourceProfileDescription &other) const override {
        ++metadata_calls;
        const auto *profile = dynamic_cast<const DescriptionResourceProfile *>(&other);
        return profile && fields_.get<0>() == profile->fields_.get<0>();
    }
    size_t profile_hash() const override { ++metadata_calls; return 0; }
private:
    c::PlanningFields<int> fields_;
};

class DescriptionBatchWrite final : public c::connector::BatchWrite {
    struct GCArgs {};
    friend struct c::NodeFactory<DescriptionBatchWrite>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {}; }
public:
    DescriptionBatchWrite(c::PlanningOwnerAccess &access, GCArgs &&) noexcept : BatchWrite(access) {}
    mutable int calls = 0;
    std::shared_ptr<lemo::connector::DataWriterFactory> create_batch_writer_factory(c::connector::PhysicalWriteInfo::Ptr) const override { ++calls; throw std::logic_error("description cannot create writer factory"); }
    bool use_commit_coordinator() const override { ++calls; return true; }
    void on_data_writer_commit(std::shared_ptr<lemo::connector::WriterCommitMessage>) const override { ++calls; throw std::logic_error("description cannot commit writer"); }
    void commit(lemo::connector::WriterCommitMessageArray::Ptr) const override { ++calls; throw std::logic_error("description cannot commit"); }
    void abort(lemo::connector::WriterCommitMessageArray::Ptr) const override { ++calls; throw std::logic_error("description cannot abort"); }
};
class DescriptionCustomMetric final : public c::connector::CustomMetric {
    struct GCArgs {};
    friend struct c::NodeFactory<DescriptionCustomMetric>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {}; }
public:
    DescriptionCustomMetric(c::PlanningOwnerAccess &access, GCArgs &&) noexcept : CustomMetric(access) {}
    mutable int calls = 0;
    std::string name() const override { ++calls; return "opaque metric"; }
    std::string description() const override { ++calls; return "opaque metric description"; }
    std::string aggregate_task_metrics(const std::vector<int64_t> &) const override { ++calls; throw std::logic_error("description cannot aggregate metrics"); }
};

class DescriptionScanBuilder final : public c::ScanBuilder {
    struct GCArgs {};
    friend struct c::NodeFactory<DescriptionScanBuilder>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {}; }
public:
    DescriptionScanBuilder(c::PlanningOwnerAccess &access, GCArgs &&) noexcept : ScanBuilder(access) {}
    mutable int calls = 0;
    c::Scan::Ptr build() const override { ++calls; throw std::logic_error("description cannot build scan"); }
};
class ResolvedDescriptionCatalog final : public c::CatalogPlugin, public c::TableCatalog {
    struct GCArgs {};
    friend struct c::NodeFactory<ResolvedDescriptionCatalog>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {}; }
public:
    ResolvedDescriptionCatalog(c::PlanningOwnerAccess &access, GCArgs &&) noexcept : CatalogPlugin(access) {}
    void Trace(cppgc::Visitor *visitor) const override { CatalogPlugin::Trace(visitor); TableCatalog::Trace(visitor); }
    void initialize(std::string, c::CaseInsensitiveStringMap) const override { throw std::logic_error("description catalog initialization forbidden"); }
    std::string name() const override { return "catalog.a"; }
    std::vector<std::shared_ptr<const c::Identifier>> list_tables(const std::vector<std::string> &) const override { throw std::logic_error("description catalog listing forbidden"); }
    TablePtr load_table(const c::Identifier &) const override { throw std::logic_error("description catalog loading forbidden"); }
    TablePtr alter_table(const c::Identifier &, const std::vector<c::TableChange::Ptr> &) const override { throw std::logic_error("description catalog mutation forbidden"); }
    bool drop_table(const c::Identifier &) const override { throw std::logic_error("description catalog mutation forbidden"); }
    void rename_table(const c::Identifier &, const c::Identifier &) const override { throw std::logic_error("description catalog mutation forbidden"); }
};
class ResolvedDescriptionTable final : public c::Table {
    using StoredColumns = std::vector<cppgc::Member<const c::Column>>;
    struct GCArgs { std::tuple<StoredColumns, int> fields; };
    friend struct c::NodeFactory<ResolvedDescriptionTable>;
    static GCArgs prepare(c::PlanningOwnerAccess &access, const std::vector<c::Column::Ptr> &columns) {
        StoredColumns stored; for (const auto &column : columns) stored.push_back(access.member(column)); return {{std::move(stored), 0}};
    }
public:
    ResolvedDescriptionTable(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : Table(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Table::Trace(visitor); fields_.Trace(visitor); }
    std::string name() const override { return "opaque table"; }
    c::PlanSchema schema() const override { throw std::logic_error("factory must use V2 columns rather than schema"); }
    std::vector<c::Column::Ptr> columns() const override {
        ++fields_.get<1>(); auto access = c::CurrentAccess::get(); return c::FieldRead<StoredColumns>::read(access, fields_.get<0>());
    }
    std::set<c::TableCapability> capabilities() const override { return {c::TableCapability::BATCH_READ}; }
    int column_reads() const { return fields_.get<1>(); }
private:
    mutable c::PlanningFields<StoredColumns, int> fields_;
};

class DescriptionFunctionCatalog final : public c::CatalogPlugin, public c::FunctionCatalog {
    struct GCArgs {};
    friend struct c::NodeFactory<DescriptionFunctionCatalog>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {}; }
public:
    DescriptionFunctionCatalog(c::PlanningOwnerAccess &access, GCArgs &&) noexcept : CatalogPlugin(access) {}
    void Trace(cppgc::Visitor *visitor) const override { CatalogPlugin::Trace(visitor); FunctionCatalog::Trace(visitor); }
    void initialize(std::string, c::CaseInsensitiveStringMap) const override { throw std::logic_error("no initialization in LP description"); }
    std::string name() const override { return "function_catalog"; }
    std::vector<std::shared_ptr<const c::Identifier>> list_functions(const std::vector<std::string> &) const override { throw std::logic_error("no function listing in LP description"); }
    c::PlanningBorrow<const c::UnboundFunction> load_function(const c::Identifier &) const override { throw std::logic_error("no function loading in LP description"); }
};
class DescriptionUnboundFunction final : public c::UnboundFunction {
    struct GCArgs {};
    friend struct c::NodeFactory<DescriptionUnboundFunction>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {}; }
public:
    DescriptionUnboundFunction(c::PlanningOwnerAccess &access, GCArgs &&) noexcept : UnboundFunction(access) {}
    std::string name() const override { return "same_name"; }
    std::string description() const override { return "metadata"; }
    c::PlanningBorrow<const c::BoundFunction> bind(const c::PlanSchema &) const override { throw std::logic_error("no binding in LP description"); }
};

class DescriptionSourceRelation final : public lemo::sql::sources::BaseRelation {
    struct GCArgs {};
    friend struct c::NodeFactory<DescriptionSourceRelation>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {}; }
public:
    DescriptionSourceRelation(c::PlanningOwnerAccess &access, GCArgs &&) noexcept : BaseRelation(access) {}
    lemo::execution::QueryExecutionSession::Ptr spark_session() const override { throw std::logic_error("LP fixture must not access session"); }
    c::PlanSchema schema() const override { throw std::logic_error("LP fixture must not access schema"); }
};

class DescriptionAggregateHint final : public c::AggregateHint {
    struct GCArgs {};
    friend struct c::NodeFactory<DescriptionAggregateHint>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {}; }
public:
    DescriptionAggregateHint(c::PlanningOwnerAccess &access, GCArgs &&) noexcept : AggregateHint(access) {}
};
void refuse_descriptions_without_consumers(d::Connection &connection) {
    auto access = execution::CurrentAccess::get();
    const auto input = c::NodeFactory<c::OneRowRelation>::make(access);
    const auto stage_physical = c::NodeFactory<execution::LocalTableScanExec>::make(access, execution::SparkPlan::Attributes{});
    const auto stage_logical = c::NodeFactory<execution::adaptive::LogicalQueryStage>::make(access, input, stage_physical);
    for (const auto &wrapped : c::LogicalPlan::Children{stage_logical, stage_logical->clone()}) {
        rejects([&] { validate_native_analyzer_read_plan(connection, wrapped); }, "LogicalQueryStage requires its qualified AQE replanning and physical-plan lifecycle scope");
        rejects([&] { validate_native_optimizer_read_plan(connection, wrapped, c::OptimizerReadPhase::Before); }, "LogicalQueryStage requires its qualified AQE replanning and physical-plan lifecycle scope");
        rejects([&] { validate_native_optimizer_read_plan(connection, wrapped, c::OptimizerReadPhase::After); }, "LogicalQueryStage requires its qualified AQE replanning and physical-plan lifecycle scope");
    }

    const auto write_table = c::NodeFactory<c::UnresolvedRelation>::make(access, std::vector<std::string>{"write_target"});
    const auto write_command = c::AppendData::by_position(write_table, input);
    rejects([&] { validate_native_analyzer_read_plan(connection, write_command); }, "V2WriteCommand requires a qualified write physical consumer");
    rejects([&] { validate_native_optimizer_read_plan(connection, write_command, c::OptimizerReadPhase::Before); }, "V2WriteCommand requires a qualified write physical consumer");
    rejects([&] { validate_native_optimizer_read_plan(connection, write_command, c::OptimizerReadPhase::After); }, "V2WriteCommand requires a qualified write physical consumer");

    const auto saved_append = c::AppendData::by_name(write_table, input, {{"mode", "append"}})->store_analyzed_query();
    rejects([&] { validate_native_analyzer_read_plan(connection, saved_append); }, "V2WriteCommand requires a qualified write physical consumer");
    rejects([&] { validate_native_optimizer_read_plan(connection, saved_append, c::OptimizerReadPhase::Before); }, "V2WriteCommand requires a qualified write physical consumer");
    rejects([&] { validate_native_optimizer_read_plan(connection, saved_append, c::OptimizerReadPhase::After); }, "V2WriteCommand requires a qualified write physical consumer");

    const auto overwrite = c::OverwriteByExpression::by_position(write_table, input,
        c::NodeFactory<c::Literal>::make(access, duckdb::Value::BOOLEAN(true)))->store_analyzed_query();
    rejects([&] { validate_native_analyzer_read_plan(connection, overwrite); }, "V2WriteCommand requires a qualified write physical consumer");
    rejects([&] { validate_native_optimizer_read_plan(connection, overwrite, c::OptimizerReadPhase::Before); }, "V2WriteCommand requires a qualified write physical consumer");
    rejects([&] { validate_native_optimizer_read_plan(connection, overwrite, c::OptimizerReadPhase::After); }, "V2WriteCommand requires a qualified write physical consumer");

    const auto dynamic_overwrite = c::OverwritePartitionsDynamic::by_name(write_table, input, {{"mode", "dynamic"}})->store_analyzed_query();
    rejects([&] { validate_native_analyzer_read_plan(connection, dynamic_overwrite); }, "V2WriteCommand requires a qualified write physical consumer");
    rejects([&] { validate_native_optimizer_read_plan(connection, dynamic_overwrite, c::OptimizerReadPhase::Before); }, "V2WriteCommand requires a qualified write physical consumer");
    rejects([&] { validate_native_optimizer_read_plan(connection, dynamic_overwrite, c::OptimizerReadPhase::After); }, "V2WriteCommand requires a qualified write physical consumer");

    const auto row_write = c::NodeFactory<c::ReplaceData>::make(access, write_table,
        c::NodeFactory<c::Literal>::make(access, duckdb::Value::BOOLEAN(true)), input, write_table,
        c::ReplaceDataProjections{c::ProjectingInternalRow(c::PlanSchema{}, {}), {}});
    rejects([&] { validate_native_analyzer_read_plan(connection, row_write); }, "V2WriteCommand requires a qualified write physical consumer");
    rejects([&] { validate_native_optimizer_read_plan(connection, row_write, c::OptimizerReadPhase::Before); }, "V2WriteCommand requires a qualified write physical consumer");
    rejects([&] { validate_native_optimizer_read_plan(connection, row_write, c::OptimizerReadPhase::After); }, "V2WriteCommand requires a qualified write physical consumer");

    const auto cloned_row_write = row_write->clone();
    rejects([&] { validate_native_analyzer_read_plan(connection, cloned_row_write); }, "V2WriteCommand requires a qualified write physical consumer");
    rejects([&] { validate_native_optimizer_read_plan(connection, cloned_row_write, c::OptimizerReadPhase::Before); }, "V2WriteCommand requires a qualified write physical consumer");
    rejects([&] { validate_native_optimizer_read_plan(connection, cloned_row_write, c::OptimizerReadPhase::After); }, "V2WriteCommand requires a qualified write physical consumer");

    const auto delta_write = c::NodeFactory<c::WriteDelta>::make(access, write_table,
        c::NodeFactory<c::Literal>::make(access, duckdb::Value::BOOLEAN(true)), input, write_table,
        c::WriteDeltaProjections{{}, c::ProjectingInternalRow(c::PlanSchema{}, {}), {}});
    for (const auto &delta : c::LogicalPlan::Children{delta_write, delta_write->clone()}) {
        rejects([&] { validate_native_analyzer_read_plan(connection, delta); }, "V2WriteCommand requires a qualified write physical consumer");
        rejects([&] { validate_native_optimizer_read_plan(connection, delta, c::OptimizerReadPhase::Before); }, "V2WriteCommand requires a qualified write physical consumer");
        rejects([&] { validate_native_optimizer_read_plan(connection, delta, c::OptimizerReadPhase::After); }, "V2WriteCommand requires a qualified write physical consumer");
    }

    const auto delete_command = c::NodeFactory<c::DeleteFromTable>::make(access, input,
        c::NodeFactory<c::Literal>::make(access, duckdb::Value::BOOLEAN(true)));
    for (const auto &deletion : c::LogicalPlan::Children{delete_command, delete_command->clone()}) {
        rejects([&] { validate_native_analyzer_read_plan(connection, deletion); }, "DeleteFromTable requires qualified delete-command lowering and a physical consumer");
        rejects([&] { validate_native_optimizer_read_plan(connection, deletion, c::OptimizerReadPhase::Before); }, "DeleteFromTable requires qualified delete-command lowering and a physical consumer");
        rejects([&] { validate_native_optimizer_read_plan(connection, deletion, c::OptimizerReadPhase::After); }, "DeleteFromTable requires qualified delete-command lowering and a physical consumer");
    }

    const auto filtered_delete = c::NodeFactory<c::DeleteFromTableWithFilters>::make(access, write_table,
        c::DeleteFromTableWithFilters::Predicates{});
    const auto filter_ref = c::NodeFactory<c::connector::FieldReference>::make(access, std::vector<std::string>{"key"});
    const auto filter_value = c::NodeFactory<c::connector::filter::PredicateValue>::make(access, "IS_NULL", c::connector::Expression::Children{filter_ref});
    const auto filtered_nonempty = c::NodeFactory<c::DeleteFromTableWithFilters>::make(access, write_table,
        c::DeleteFromTableWithFilters::Predicates{filter_value});
    for (const auto &deletion : c::LogicalPlan::Children{filtered_delete, filtered_delete->clone(), filtered_nonempty, filtered_nonempty->clone()}) {
        rejects([&] { validate_native_analyzer_read_plan(connection, deletion); }, "DeleteFromTableWithFilters requires a qualified metadata-delete physical consumer");
        rejects([&] { validate_native_optimizer_read_plan(connection, deletion, c::OptimizerReadPhase::Before); }, "DeleteFromTableWithFilters requires a qualified metadata-delete physical consumer");
        rejects([&] { validate_native_optimizer_read_plan(connection, deletion, c::OptimizerReadPhase::After); }, "DeleteFromTableWithFilters requires a qualified metadata-delete physical consumer");
    }

    const auto update_command = c::NodeFactory<c::UpdateTable>::make(access, input, c::MergeAction::Assignments{}, std::optional<c::Expression::Ptr>{});
    for (const auto &update : c::LogicalPlan::Children{update_command, update_command->clone()}) {
        rejects([&] { validate_native_analyzer_read_plan(connection, update); }, "UpdateTable requires qualified assignment resolution, row-level rewrite and a physical consumer");
        rejects([&] { validate_native_optimizer_read_plan(connection, update, c::OptimizerReadPhase::Before); }, "UpdateTable requires qualified assignment resolution, row-level rewrite and a physical consumer");
        rejects([&] { validate_native_optimizer_read_plan(connection, update, c::OptimizerReadPhase::After); }, "UpdateTable requires qualified assignment resolution, row-level rewrite and a physical consumer");
    }

    const auto merge_command = c::NodeFactory<c::MergeIntoTable>::make(access, input, input,
        c::NodeFactory<c::Literal>::make(access, duckdb::Value::BOOLEAN(true)), c::MergeIntoTable::Actions{}, c::MergeIntoTable::Actions{}, c::MergeIntoTable::Actions{}, false);
    for (const auto &merge : c::LogicalPlan::Children{merge_command, merge_command->clone()}) {
        rejects([&] { validate_native_analyzer_read_plan(connection, merge); }, "MergeIntoTable requires qualified action resolution, row-level rewrite and a physical consumer");
        rejects([&] { validate_native_optimizer_read_plan(connection, merge, c::OptimizerReadPhase::Before); }, "MergeIntoTable requires qualified action resolution, row-level rewrite and a physical consumer");
        rejects([&] { validate_native_optimizer_read_plan(connection, merge, c::OptimizerReadPhase::After); }, "MergeIntoTable requires qualified action resolution, row-level rewrite and a physical consumer");
    }

    const c::CatalogTable hive_table(c::TableIdentifier("hive", "db"), c::CatalogTableType::EXTERNAL,
        c::CatalogStorageFormat{}, c::PlanSchema{}, {}, {}, {}, "owner", 0, -1, "4.0.1", {}, {}, {}, {}, {}, {}, false, true, {}, {});
    const auto hive = c::NodeFactory<c::HiveTableRelation>::make(access, hive_table, c::LogicalPlan::Attributes{}, c::LogicalPlan::Attributes{});
    rejects([&] { validate_native_analyzer_read_plan(connection, hive); }, "Hive scan physical consumer");
    rejects([&] { validate_native_optimizer_read_plan(connection, hive, c::OptimizerReadPhase::Before); }, "Hive scan physical consumer");
    rejects([&] { validate_native_optimizer_read_plan(connection, hive, c::OptimizerReadPhase::After); }, "Hive scan physical consumer");
    auto admitted_view_metadata = hive_table;
    admitted_view_metadata.identifier = c::TableIdentifier("view", "db");
    admitted_view_metadata.table_type = c::CatalogTableType::VIEW;
    const auto admitted_view = c::NodeFactory<c::View>::make(access, admitted_view_metadata, false, input);
    validate_native_analyzer_read_plan(connection, admitted_view);
    validate_native_optimizer_read_plan(connection, admitted_view, c::OptimizerReadPhase::Before);
    rejects([&] { validate_native_optimizer_read_plan(connection, admitted_view, c::OptimizerReadPhase::After); }, "EliminateView lowering");
    const auto temp_view = c::NodeFactory<c::View>::make(access, admitted_view_metadata, true, input);
    rejects([&] { validate_native_analyzer_read_plan(connection, temp_view); }, "resolved persistent View");
    rejects([&] { validate_native_optimizer_read_plan(connection, temp_view, c::OptimizerReadPhase::Before); }, "resolved persistent View");
    const auto aggregate_hint = c::NodeFactory<DescriptionAggregateHint>::make(access);
    const auto hinted_aggregate = c::NodeFactory<c::Aggregate>::make(access, c::LogicalPlan::Expressions{}, c::Aggregate::AggregateList{}, input, aggregate_hint);
    rejects([&] { validate_native_analyzer_read_plan(connection, hinted_aggregate); }, "AggregateHint requires a qualified physical consumer");
    rejects([&] { validate_native_optimizer_read_plan(connection, hinted_aggregate, c::OptimizerReadPhase::Before); }, "AggregateHint requires a qualified physical consumer");
    rejects([&] { validate_native_optimizer_read_plan(connection, hinted_aggregate, c::OptimizerReadPhase::After); }, "AggregateHint requires a qualified physical consumer");
    const auto scalar_alias = c::NodeFactory<c::Alias>::make(access,
        c::NodeFactory<c::Literal>::make(access, d::Value::INTEGER(1)), "schema_value");
    const auto projected = c::NodeFactory<c::Project>::make(access, c::Project::ProjectList{scalar_alias}, input);
    const auto conf = lemo::sql::internal::SQLConf::get();
    const auto flat_schema = c::Project::match_schema(access, projected,
        c::PlanSchema{{{"schema_value", d::LogicalType::INTEGER, true, {}}}}, conf);
    validate_native_analyzer_read_plan(connection, flat_schema);
    validate_native_optimizer_read_plan(connection, flat_schema, c::OptimizerReadPhase::Before);
    validate_native_optimizer_read_plan(connection, flat_schema, c::OptimizerReadPhase::After);
    class SchemaMatchConf final : public lemo::sql::internal::SQLConf {
    public:
        std::string session_local_time_zone() const override { return "UTC"; }
    };
    const auto schema_ast = c::NodeFactory<lemo::test::ProjectSchemaDescription>::make(access);
    // This fixture constructs an unbound AST. Supply its zone explicitly so
    // admission tests the cast boundary independently of the default-zone host.
    class SchemaDescriptionConf final : public lemo::sql::internal::SQLConf {
    public:
        std::string session_local_time_zone() const override { return "UTC"; }
    };
    const auto unbound_schema_cast = c::Project::match_schema(access, projected,
        c::PlanSchema{{{"schema_value", d::LogicalType::BIGINT, true, {}}}},
        std::make_shared<SchemaDescriptionConf>(), schema_ast);
    rejects([&] { validate_native_analyzer_read_plan(connection, unbound_schema_cast); }, "Cast requires its analyzed native binding");
    rejects([&] { validate_native_optimizer_read_plan(connection, unbound_schema_cast, c::OptimizerReadPhase::Before); }, "Cast requires its analyzed native binding");
    rejects([&] { validate_native_optimizer_read_plan(connection, unbound_schema_cast, c::OptimizerReadPhase::After); }, "Cast requires its analyzed native binding");
    const auto routine = std::make_shared<const c::SQLFunction>(c::FunctionIdentifier("routine"), std::nullopt,
        c::AnnotatedType(d::LogicalType::INTEGER), std::string("1"), std::nullopt, std::nullopt, std::nullopt, std::nullopt,
        false, std::map<std::string, std::string>{}, std::nullopt, 0);
    const auto routine_node = c::NodeFactory<c::SQLFunctionNode>::make(access, routine, input);
    const auto table_routine = std::make_shared<const c::SQLFunction>(c::FunctionIdentifier("rows"), std::nullopt,
        c::PlanSchema{}, std::nullopt, std::string("select 1"), std::nullopt, std::nullopt, std::nullopt,
        true, std::map<std::string, std::string>{}, std::nullopt, 0);
    const auto table_routine_node = c::NodeFactory<c::SQLTableFunction>::make(access, "rows", table_routine, c::LogicalPlan::Expressions{}, c::LogicalPlan::Attributes{});
    for (const auto &node : {c::LogicalPlan::Ptr(routine_node), c::LogicalPlan::Ptr(table_routine_node)}) {
        rejects([&] { validate_native_analyzer_read_plan(connection, node); }, "logical node family");
        rejects([&] { validate_native_optimizer_read_plan(connection, node, c::OptimizerReadPhase::Before); }, "logical node family");
        rejects([&] { validate_native_optimizer_read_plan(connection, node, c::OptimizerReadPhase::After); }, "logical node family");
    }
    const auto parsed_insert = c::NodeFactory<c::InsertIntoStatement>::make(access, input, c::InsertIntoStatement::PartitionSpec{}, std::vector<std::string>{}, input, true, false);
    rejects([&] { validate_native_analyzer_read_plan(connection, parsed_insert); }, "logical node family");
    rejects([&] { validate_native_optimizer_read_plan(connection, parsed_insert, c::OptimizerReadPhase::Before); }, "logical node family");
    rejects([&] { validate_native_optimizer_read_plan(connection, parsed_insert, c::OptimizerReadPhase::After); }, "logical node family");
    const auto binding = c::NodeFactory<lemo::execution::command::AlterViewSchemaBindingCommand>::make(access, c::TableIdentifier("view"), c::ViewSchemaMode::Binding);
    rejects([&] { validate_native_analyzer_read_plan(connection, binding); }, "logical node family");
    rejects([&] { validate_native_optimizer_read_plan(connection, binding, c::OptimizerReadPhase::Before); }, "logical node family");
    rejects([&] { validate_native_optimizer_read_plan(connection, binding, c::OptimizerReadPhase::After); }, "logical node family");
    const auto create_temp = c::NodeFactory<lemo::execution::datasources::CreateTempViewUsing>::make(access, c::TableIdentifier("temp"), std::optional<c::PlanSchema>{}, false, false, "parquet", std::map<std::string, std::string>{});
    const auto legacy_create_view_description = c::NodeFactory<lemo::execution::command::CreateViewCommand>::make(access, c::TableIdentifier("view"), lemo::execution::command::CreateViewCommand::UserColumns{}, std::optional<std::string>{}, std::optional<std::string>{}, std::map<std::string, std::string>{}, std::optional<std::string>{}, input, false, false, c::ViewType::LocalTempView);
    const auto alter_view_as = c::NodeFactory<lemo::execution::command::AlterViewAsCommand>::make(access, c::TableIdentifier("view"), "sql", input);
    for (const auto &node : {c::LogicalPlan::Ptr(create_temp), c::LogicalPlan::Ptr(legacy_create_view_description), c::LogicalPlan::Ptr(alter_view_as)}) {
        rejects([&] { validate_native_analyzer_read_plan(connection, node); }, "logical node family");
        rejects([&] { validate_native_optimizer_read_plan(connection, node, c::OptimizerReadPhase::Before); }, "logical node family");
        rejects([&] { validate_native_optimizer_read_plan(connection, node, c::OptimizerReadPhase::After); }, "logical node family");
    }
    const auto analyzed_create_view = c::NodeFactory<lemo::execution::command::CreateViewCommand>::make(access, c::TableIdentifier("view"), lemo::execution::command::CreateViewCommand::UserColumns{}, std::optional<std::string>{}, std::optional<std::string>{}, std::map<std::string, std::string>{}, std::optional<std::string>{}, input, false, false, c::ViewType::PersistedView, c::ViewSchemaMode::Unsupported, true);
    const auto analyzed_alter_view = c::NodeFactory<lemo::execution::command::AlterViewAsCommand>::make(access, c::TableIdentifier("view"), "sql", input, true);
    for (const auto &node : {c::LogicalPlan::Ptr(analyzed_create_view), c::LogicalPlan::Ptr(analyzed_alter_view)}) {
        rejects([&] { validate_native_analyzer_read_plan(connection, node); }, "logical node family");
        rejects([&] { validate_native_optimizer_read_plan(connection, node, c::OptimizerReadPhase::Before); }, "logical node family");
        rejects([&] { validate_native_optimizer_read_plan(connection, node, c::OptimizerReadPhase::After); }, "logical node family");
    }
    const auto script_condition = c::NodeFactory<c::SingleStatement>::make(access, input);
    const auto script_empty_body = c::NodeFactory<c::CompoundBody>::make(access, c::LogicalPlan::Children{}, std::optional<std::string>{}, false);
    const auto script_triggers = c::NodeFactory<c::ExceptionHandlerTriggers>::make(access);
    const auto script_handler = c::NodeFactory<c::ExceptionHandler>::make(access, script_triggers, script_empty_body, c::ExceptionHandlerType::EXIT);
    const auto script_body = c::NodeFactory<c::CompoundBody>::make(access, c::LogicalPlan::Children{script_condition}, std::optional<std::string>{}, false, c::CompoundBody::HandlerRefs{script_handler});
    const auto script_if = c::NodeFactory<c::IfElseStatement>::make(access, c::IfElseStatement::Conditions{script_condition}, c::IfElseStatement::Bodies{script_body}, script_empty_body);
    const auto script_while = c::NodeFactory<c::WhileStatement>::make(access, script_condition, script_body, std::optional<std::string>{});
    const auto script_repeat = c::NodeFactory<c::RepeatStatement>::make(access, script_condition, script_body, std::optional<std::string>{});
    const auto script_searched = c::NodeFactory<c::SearchedCaseStatement>::make(access, c::SearchedCaseStatement::Conditions{script_condition}, c::SearchedCaseStatement::Bodies{script_body}, script_empty_body);
    const auto script_literal = c::NodeFactory<c::Literal>::make(access, d::Value::INTEGER(1));
    const auto script_simple = c::NodeFactory<c::SimpleCaseStatement>::make(access, script_literal, c::LogicalPlan::Expressions{script_literal}, c::SimpleCaseStatement::Bodies{script_body}, script_empty_body);
    const auto script_loop = c::NodeFactory<c::LoopStatement>::make(access, script_body, std::optional<std::string>{});
    const auto script_for = c::NodeFactory<c::ForStatement>::make(access, script_condition, std::optional<std::string>{}, script_body, std::optional<std::string>{});
    for (const auto &node : {c::LogicalPlan::Ptr(script_body), c::LogicalPlan::Ptr(script_handler), c::LogicalPlan::Ptr(script_if), c::LogicalPlan::Ptr(script_while), c::LogicalPlan::Ptr(script_repeat),
            c::LogicalPlan::Ptr(script_searched), c::LogicalPlan::Ptr(script_simple), c::LogicalPlan::Ptr(script_loop), c::LogicalPlan::Ptr(script_for)}) {
        rejects([&] { validate_native_analyzer_read_plan(connection, node); }, "logical node family");
        rejects([&] { validate_native_optimizer_read_plan(connection, node, c::OptimizerReadPhase::Before); }, "logical node family");
        rejects([&] { validate_native_optimizer_read_plan(connection, node, c::OptimizerReadPhase::After); }, "logical node family");
    }
    const auto drop = c::NodeFactory<c::DataFrameDropColumns>::make(access, c::LogicalPlan::Expressions{}, input);
    const auto insert = c::NodeFactory<c::InsertIntoDir>::make(access, false, c::CatalogStorageFormat{},
        std::optional<std::string>{}, input);
    const auto transpose = c::NodeFactory<c::UnresolvedTranspose>::make(access, c::LogicalPlan::Expressions{}, input);
    const auto multiple = c::NodeFactory<c::MultiResult>::make(access, c::LogicalPlan::Children{input});
    const auto comment = c::NodeFactory<c::CommentOnTable>::make(access, input, "comment");
    const auto collation = c::NodeFactory<c::AlterTableCollation>::make(access, input, "UTF8_BINARY");
    const auto location = c::NodeFactory<c::SetTableLocation>::make(access, input,
        std::optional<c::SetTableLocation::PartitionSpec>{}, "/metadata/path");
    const auto set = c::NodeFactory<c::SetTableProperties>::make(access, input, c::SetTableProperties::Properties{});
    const auto unset = c::NodeFactory<c::UnsetTableProperties>::make(access, input, std::vector<std::string>{}, false);
    const std::vector<std::string> names{"namespace", "object"};
    const auto table = c::NodeFactory<c::UnresolvedTable>::make(access, names, "ALTER TABLE");
    const auto unresolved_view = c::NodeFactory<c::UnresolvedView>::make(access, names, "ALTER VIEW", false);
    const auto either = c::NodeFactory<c::UnresolvedTableOrView>::make(access, names, "DESCRIBE", true);
    const auto procedure = c::NodeFactory<c::UnresolvedProcedure>::make(access, names);
    const std::map<std::string, std::string> properties;
    const auto create_namespace = c::NodeFactory<c::CreateNamespace>::make(access, input, false, properties);
    const auto drop_namespace = c::NodeFactory<c::DropNamespace>::make(access, input, false, false);
    const auto namespace_properties = c::NodeFactory<c::SetNamespaceProperties>::make(access, input, properties);
    const auto namespace_location = c::NodeFactory<c::SetNamespaceLocation>::make(access, input, "/metadata/path");
    const auto namespace_comment = c::NodeFactory<c::CommentOnNamespace>::make(access, input, "comment");
    const auto use = c::NodeFactory<c::SetCatalogAndNamespace>::make(access, input);
    const auto refresh_table = c::NodeFactory<c::RefreshTable>::make(access, input);
    const auto refresh_function = c::NodeFactory<c::RefreshFunction>::make(access, input);
    const auto drop_table = c::NodeFactory<c::DropTable>::make(access, input, false, false);
    const auto rename = c::NodeFactory<c::RenameTable>::make(access, input, names, false);
    using Properties = std::map<std::string, std::string>;
    const auto recover = c::NodeFactory<c::RecoverPartitions>::make(access, input);
    const auto load = c::NodeFactory<c::LoadData>::make(access, input, "/declared/path", true, false, std::optional<Properties>{});
    const auto truncate = c::NodeFactory<c::TruncateTable>::make(access, input);
    const auto drop_view = c::NodeFactory<c::DropView>::make(access, input, false);
    const auto repair = c::NodeFactory<c::RepairTable>::make(access, input, true, false);
    const auto set_view = c::NodeFactory<c::SetViewProperties>::make(access, input, properties);
    const auto unset_view = c::NodeFactory<c::UnsetViewProperties>::make(access, input, names, false);
    const auto serde = c::NodeFactory<c::SetTableSerDeProperties>::make(access, input,
        std::optional<std::string>{}, std::optional<Properties>{}, std::optional<Properties>{});
    const auto drop_index = c::NodeFactory<c::DropIndex>::make(access, input, "index", false);
    const auto analyze = c::NodeFactory<c::AnalyzeTable>::make(access, input,
        std::map<std::string, std::optional<std::string>>{}, false);
    const auto analyze_all = c::NodeFactory<c::AnalyzeTables>::make(access, input, false);
    const auto analyze_columns = c::NodeFactory<c::AnalyzeColumn>::make(access, input,
        std::optional<std::vector<std::string>>{}, true);
    const auto show_extended = c::NodeFactory<c::ShowTablesExtended>::make(access, input, "*");
    const auto show_views = c::NodeFactory<c::ShowViews>::make(access, input, std::optional<std::string>{});
    const auto show_functions = c::NodeFactory<c::ShowFunctions>::make(access, input, true, true, std::optional<std::string>{});
    const auto show_create = c::NodeFactory<c::ShowCreateTable>::make(access, input);
    const auto show_columns = c::NodeFactory<c::ShowColumns>::make(access, input, std::optional<std::vector<std::string>>{});
    const auto time_travel = c::NodeFactory<c::RelationTimeTravel>::make(access, input,
        std::optional<c::Expression::Ptr>{}, std::optional<std::string>{"1"});
    using IdentifierNode = c::PlanWithUnresolvedIdentifier;
    const auto identifier_builder = IdentifierNode::IdentifierBuilder::make(access, std::tuple<>{},
        [](c::PlanningOwnerAccess &owner, const std::tuple<> &, const std::vector<std::string> &) -> c::LogicalPlan::Ptr {
            return c::NodeFactory<c::OneRowRelation>::make(owner);
        });
    const auto unresolved_identifier = c::NodeFactory<IdentifierNode>::make(access,
        c::NodeFactory<c::Literal>::make(access, d::Value("table")), identifier_builder);
    validate_native_analyzer_read_plan(connection, unresolved_identifier);
    rejects([&] { validate_native_optimizer_read_plan(connection, unresolved_identifier, c::OptimizerReadPhase::Before); },
        "logical node family");
    rejects([&] { validate_native_optimizer_read_plan(connection, unresolved_identifier, c::OptimizerReadPhase::After); },
        "logical node family");
    const auto non_string_identifier = c::NodeFactory<IdentifierNode>::make(access,
        c::NodeFactory<c::Literal>::make(access, d::Value::INTEGER(1)), identifier_builder);
    rejects([&] { validate_native_analyzer_read_plan(connection, non_string_identifier); },
        "native IDENTIFIER requires resolved children and a constant string");
    const auto describe_function = c::NodeFactory<c::DescribeFunction>::make(access, input, false);
    const auto create_function = c::NodeFactory<c::CreateFunction>::make(access, input, "not.loaded",
        std::vector<c::FunctionResource>{}, false, false);
    const auto create_udf = c::NodeFactory<c::CreateUserDefinedFunction>::make(access, input,
        std::optional<std::string>{}, "INT", std::optional<std::string>{"1"}, std::optional<std::string>{},
        std::optional<std::string>{}, std::optional<bool>{}, std::optional<bool>{}, c::RoutineLanguage::SQL,
        false, false, false);
    const auto set_variable = c::NodeFactory<c::SetVariable>::make(access, c::LogicalPlan::Expressions{}, input);
    const c::CatalogTable catalog_view_metadata(c::TableIdentifier("view", "db"), c::CatalogTableType::VIEW,
        c::CatalogStorageFormat{}, c::PlanSchema{}, {}, {}, {}, "owner", 123, 456, "4.0.1", {}, {}, {}, {}, {}, {}, false, true, {}, {});
    const auto catalog_relation = c::NodeFactory<c::UnresolvedCatalogRelation>::make(access, catalog_view_metadata);
    const auto temporary_relation = c::NodeFactory<c::TemporaryViewRelation>::make(access, catalog_view_metadata);
    const auto view_identifier = c::Identifier::of({"db"}, "view");
    const auto persistent_view = c::NodeFactory<c::ResolvedPersistentView>::make(access,
        c::FakeSystemCatalog::instance(), view_identifier, catalog_view_metadata);
    const auto temporary_view = c::NodeFactory<c::ResolvedTempView>::make(access, view_identifier, catalog_view_metadata);
    const auto create_view = c::NodeFactory<c::CreateView>::make(access, input, c::CreateView::UserSpecifiedColumns{},
        std::optional<std::string>{}, std::optional<std::string>{}, c::CreateView::Properties{},
        std::optional<std::string>{}, input, false, false, c::ViewSchemaMode::Compensation);
    const auto alter_view = c::NodeFactory<c::AlterViewAs>::make(access, input, "SELECT 1", input);
    const auto alter_schema = c::NodeFactory<c::AlterViewSchemaBinding>::make(access, input, c::ViewSchemaMode::Binding);
    const auto describe_relation = c::NodeFactory<c::DescribeRelation>::make(access, input, c::DescribeRelation::PartitionSpec{}, false);
    const auto describe_column = c::NodeFactory<c::DescribeColumn>::make(access, input,
        c::NodeFactory<c::Literal>::make(access, d::Value("column")), false);
    // The unresolved descriptions and the resolved MultiResult cannot escape
    // the LP admission gate without their actual analysis/physical consumers.
    const auto immediate = c::NodeFactory<c::ExecuteImmediateQuery>::make(access, c::LogicalPlan::Expressions{},
        c::ExecuteImmediateQuery::Query{std::string{"SELECT 1"}}, c::ExecuteImmediateQuery::Targets{});
    const auto holder = c::NodeFactory<c::DummyExpressionHolder>::make(access, c::LogicalPlan::Expressions{});
    const auto argument = c::NodeFactory<c::Literal>::make(access, d::Value(1));
    const auto named = c::NodeFactory<c::NameParameterizedQuery>::make(access, input, std::vector<std::string>{"x"}, c::LogicalPlan::Expressions{argument});
    const auto positional = c::NodeFactory<c::PosParameterizedQuery>::make(access, input, c::LogicalPlan::Expressions{argument});
    const auto having = c::NodeFactory<c::UnresolvedHaving>::make(access, argument, input);
    const auto aliases = c::NodeFactory<c::UnresolvedSubqueryColumnAliases>::make(access, std::vector<std::string>{"x"}, input);
    const auto unresolved_inline = c::NodeFactory<c::UnresolvedInlineTable>::make(access, std::vector<std::string>{"x"}, c::UnresolvedInlineTable::Rows{{argument}});
    const auto resolved_inline = c::NodeFactory<c::ResolvedInlineTable>::make(access, c::ResolvedInlineTable::Rows{{argument}}, c::LogicalPlan::Attributes{});
    const auto tvf = c::NodeFactory<c::UnresolvedTableValuedFunction>::make(access, std::vector<std::string>{"f"}, c::LogicalPlan::Expressions{});
    const auto tvf_aliases = c::NodeFactory<c::UnresolvedTVFAliases>::make(access, std::string{"f"}, input, std::vector<std::string>{});
    const auto window_definitions = c::NodeFactory<c::WithWindowDefinition>::make(access, c::WithWindowDefinition::Definitions{}, input, false);
    const auto catalog = c::FakeSystemCatalog::instance();
    const auto unresolved_namespace = c::NodeFactory<c::UnresolvedNamespace>::make(access, std::vector<std::string>{});
    const auto current_namespace = c::CurrentNamespace::instance();
    const auto function_name = c::NodeFactory<c::UnresolvedFunctionName>::make(access, names, "DESCRIBE FUNCTION", false, std::optional<std::string>{});
    const auto identifier_name = c::NodeFactory<c::UnresolvedIdentifier>::make(access, names);
    const auto resolved_namespace = c::NodeFactory<c::ResolvedNamespace>::make(access, catalog, names);
    const auto resolved_identifier = c::NodeFactory<c::ResolvedIdentifier>::make(access, catalog, view_identifier);
    const auto describe_namespace = c::NodeFactory<c::DescribeNamespace>::make(access, input, true);
    const auto show_namespaces = c::NodeFactory<c::ShowNamespaces>::make(access, input, std::optional<std::string>{});
    const auto show_tables = c::NodeFactory<c::ShowTables>::make(access, input, std::optional<std::string>{});
    const auto show_properties = c::NodeFactory<c::ShowTableProperties>::make(access, input, std::optional<std::string>{});
    const auto drop_function = c::NodeFactory<c::DropFunction>::make(access, input, true);
    const auto drop_variable = c::NodeFactory<c::DropVariable>::make(access, input, true);
    const auto noop = c::NodeFactory<c::NoopCommand>::make(access, "DROP TABLE", names);
    const auto cache_table = c::NodeFactory<c::CacheTable>::make(access, input, names, true, std::map<std::string, std::string>{});
    const auto cache_select = c::NodeFactory<c::CacheTableAsSelect>::make(access, "view", input, "SELECT 1", true, std::map<std::string, std::string>{});
    const auto uncache_table = c::NodeFactory<c::UncacheTable>::make(access, input, false);
    const auto default_value = c::NodeFactory<c::DefaultValueExpression>::make(access, argument, "1");
    const auto create_variable = c::NodeFactory<c::CreateVariable>::make(access, input, default_value, false);
    const auto group_pandas = c::NodeFactory<c::FlatMapGroupsInPandas>::make(access, c::LogicalPlan::Attributes{}, argument, c::LogicalPlan::Attributes{}, input);
    const auto group_arrow = c::NodeFactory<c::FlatMapGroupsInArrow>::make(access, c::LogicalPlan::Attributes{}, argument, c::LogicalPlan::Attributes{}, input);
    const auto cogroup_pandas = c::NodeFactory<c::FlatMapCoGroupsInPandas>::make(access, 0, 0, argument, c::LogicalPlan::Attributes{}, input, input);
    const auto cogroup_arrow = c::NodeFactory<c::FlatMapCoGroupsInArrow>::make(access, 0, 0, argument, c::LogicalPlan::Attributes{}, input, input);
    const auto python_udf = c::NodeFactory<c::PythonUDF>::make(access, "metadata_only", c::PlanningBorrow<const c::NativeScalarFunction>{},
        c::AnnotatedType(d::LogicalType::INTEGER), c::LogicalPlan::Expressions{}, 100, true);
    const auto batch_python = c::NodeFactory<c::BatchEvalPython>::make(access, c::BaseEvalPython::UDFs{python_udf}, c::LogicalPlan::Attributes{}, input);
    const auto arrow_python = c::NodeFactory<c::ArrowEvalPython>::make(access, c::BaseEvalPython::UDFs{python_udf}, c::LogicalPlan::Attributes{}, input, 200);
    const auto python_schema = d::LogicalType::STRUCT({{"value", d::LogicalType::INTEGER}});
    const auto python_udtf = c::NodeFactory<c::PythonUDTF>::make(access, "metadata_udtf", c::PlanningBorrow<const c::NativeTableFunction>{},
        c::AnnotatedType(python_schema, c::TypeAnnotations::native_empty(python_schema)), c::PythonUDTF::AnalyzeResult{}, c::LogicalPlan::Expressions{}, 300, true);
    const auto batch_python_udtf = c::NodeFactory<c::BatchEvalPythonUDTF>::make(access, python_udtf, c::LogicalPlan::Attributes{}, c::LogicalPlan::Attributes{}, input);
    const auto arrow_python_udtf = c::NodeFactory<c::ArrowEvalPythonUDTF>::make(access, python_udtf, c::LogicalPlan::Attributes{}, c::LogicalPlan::Attributes{}, input, 301);
    const auto sequence = c::NodeFactory<c::AttachDistributedSequence>::make(access,
        c::NodeFactory<c::AttributeReference>::make(access, "sequence", d::LogicalType::BIGINT, false), input);
    const auto single_statement = c::NodeFactory<c::SingleStatement>::make(access, input);
    const auto leave_statement = c::NodeFactory<c::LeaveStatement>::make(access, "loop");
    const auto iterate_statement = c::NodeFactory<c::IterateStatement>::make(access, "loop");
    const auto error_condition = c::NodeFactory<c::ErrorCondition>::make(access, "condition", "12345");
    const auto object_attribute = c::NodeFactory<c::AttributeReference>::make(access, "object", d::LogicalType::INTEGER, false);
    const auto deserialize = c::NodeFactory<c::DeserializeToObject>::make(access, argument, object_attribute, input);
    rejects([&] { validate_native_analyzer_read_plan(connection, deserialize); }, "DeserializeToObject requires a qualified native expression/RDD physical consumer");
    rejects([&] { validate_native_optimizer_read_plan(connection, deserialize, c::OptimizerReadPhase::Before); }, "DeserializeToObject requires a qualified native expression/RDD physical consumer");
    rejects([&] { validate_native_optimizer_read_plan(connection, deserialize, c::OptimizerReadPhase::After); }, "DeserializeToObject requires a qualified native expression/RDD physical consumer");
    const auto object_input = c::NodeFactory<c::Range>::make(access, 0, 1, 1, std::optional<int32_t>{1});
    const auto serialize = c::NodeFactory<c::SerializeFromObject>::make(access, c::SerializeFromObject::Serializer{}, object_input);
    rejects([&] { validate_native_analyzer_read_plan(connection, serialize); }, "SerializeFromObject requires a qualified native object serializer physical consumer");
    rejects([&] { validate_native_optimizer_read_plan(connection, serialize, c::OptimizerReadPhase::Before); }, "SerializeFromObject requires a qualified native object serializer physical consumer");
    rejects([&] { validate_native_optimizer_read_plan(connection, serialize, c::OptimizerReadPhase::After); }, "SerializeFromObject requires a qualified native object serializer physical consumer");
    const auto unresolved_hint = c::NodeFactory<c::UnresolvedHint>::make(access, "hint", c::LogicalPlan::Expressions{}, input);
    const auto resolved_hint = c::NodeFactory<c::ResolvedHint>::make(access, input);
    namespace command = lemo::execution::command;
    const auto add_jars = c::NodeFactory<command::AddJarsCommand>::make(access, std::vector<std::string>{"not-loaded.jar"});
    const auto add_files = c::NodeFactory<command::AddFilesCommand>::make(access, std::vector<std::string>{"not-read"});
    const auto add_archives = c::NodeFactory<command::AddArchivesCommand>::make(access, std::vector<std::string>{"not-read.zip"});
    const auto list_files = c::NodeFactory<command::ListFilesCommand>::make(access);
    const auto list_jars = c::NodeFactory<command::ListJarsCommand>::make(access);
    const auto list_archives = c::NodeFactory<command::ListArchivesCommand>::make(access);
    const auto set_catalog = c::NodeFactory<command::SetCatalogCommand>::make(access, "catalog");
    const auto set_namespace = c::NodeFactory<command::SetNamespaceCommand>::make(access, std::vector<std::string>{"namespace"});
    const auto show_catalogs = c::NodeFactory<command::ShowCatalogsCommand>::make(access, std::optional<std::string>{});
    const auto show_current_namespace = c::NodeFactory<command::ShowCurrentNamespaceCommand>::make(access);
    const auto unset_namespace_properties = c::NodeFactory<command::UnsetNamespacePropertiesCommand>::make(access, input, std::vector<std::string>{});
    const auto clear_cache = command::ClearCacheCommand::instance();
    const auto legacy_create_function = c::NodeFactory<command::CreateFunctionCommand>::make(access, c::FunctionIdentifier("f"), "not.loaded", std::vector<c::FunctionResource>{}, false, false, false);
    const auto legacy_drop_function = c::NodeFactory<command::DropFunctionCommand>::make(access, c::FunctionIdentifier("f"), true, false);
    const auto legacy_refresh_function = c::NodeFactory<command::RefreshFunctionCommand>::make(access, std::optional<std::string>{}, "f");
    const auto function_info = c::NodeFactory<c::ExpressionInfo>::make(access, std::optional<std::string>{"not.loaded"}, std::string{"f"});
    const auto legacy_describe_function = c::NodeFactory<command::DescribeFunctionCommand>::make(access, function_info, true);
    const auto legacy_show_functions = c::NodeFactory<command::ShowFunctionsCommand>::make(access, "db", std::optional<std::string>{}, true, true, c::LogicalPlan::Attributes{});
    const auto create_database = c::NodeFactory<command::CreateDatabaseCommand>::make(access, "db", false, std::optional<std::string>{}, std::optional<std::string>{}, properties);
    const auto drop_database = c::NodeFactory<command::DropDatabaseCommand>::make(access, "db", true, false);
    const auto database_properties = c::NodeFactory<command::AlterDatabasePropertiesCommand>::make(access, "db", properties);
    const auto database_location = c::NodeFactory<command::AlterDatabaseSetLocationCommand>::make(access, "db", "relative");
    const auto describe_database = c::NodeFactory<command::DescribeDatabaseCommand>::make(access, "db", true, c::LogicalPlan::Attributes{});
    const auto analyze_database = c::NodeFactory<command::AnalyzeTablesCommand>::make(access, std::optional<std::string>{}, true);
    const auto refresh_resource = c::NodeFactory<execution::datasources::RefreshResource>::make(access, "/not-read");
    const c::TableIdentifier legacy_table_id("table");
    const auto legacy_analyze_table = c::NodeFactory<command::AnalyzeTableCommand>::make(access, legacy_table_id);
    const auto legacy_analyze_columns = c::NodeFactory<command::AnalyzeColumnCommand>::make(access, legacy_table_id, std::optional<std::vector<std::string>>{}, true);
    const auto legacy_analyze_partitions = c::NodeFactory<command::AnalyzePartitionCommand>::make(access, legacy_table_id, std::map<std::string, std::optional<std::string>>{});
    const auto legacy_drop_table = c::NodeFactory<command::DropTableCommand>::make(access, legacy_table_id, true, false, false);
    const auto legacy_set_properties = c::NodeFactory<command::AlterTableSetPropertiesCommand>::make(access, legacy_table_id, properties, false);
    const auto legacy_unset_properties = c::NodeFactory<command::AlterTableUnsetPropertiesCommand>::make(access, legacy_table_id, std::vector<std::string>{}, true, false);
    const auto legacy_rename_table = c::NodeFactory<command::AlterTableRenameCommand>::make(access, legacy_table_id, c::TableIdentifier("new"), false);
    const auto legacy_truncate_table = c::NodeFactory<command::TruncateTableCommand>::make(access, legacy_table_id, std::optional<std::map<std::string, std::string>>{});
    const auto legacy_refresh_table = c::NodeFactory<command::RefreshTableCommand>::make(access, legacy_table_id);
    const auto description_functions = c::NodeFactory<DescriptionFunctionCatalog>::make(access);
    const auto description_unbound = c::NodeFactory<DescriptionUnboundFunction>::make(access);
    const auto persistent_function = c::NodeFactory<c::ResolvedPersistentFunc>::make(access, description_functions, view_identifier, description_unbound);
    const auto nonpersistent_function = c::NodeFactory<c::ResolvedNonPersistentFunc>::make(access, "f", description_unbound);
    const auto empty_relation = c::NodeFactory<c::EmptyRelation>::make(access, input);
    const auto pipe_boundary = c::NodeFactory<c::PipeOperator>::make(access, input);
    const auto ordered_join = c::NodeFactory<c::OrderedJoin>::make(access, input, input, c::NodeFactory<c::Inner>::make(access), std::optional<c::Expression::Ptr>{});
    const auto script_transform = c::NodeFactory<c::ScriptTransformation>::make(access, "not executed", c::LogicalPlan::Attributes{}, input, c::ScriptInputOutputSchema{});
    const auto legacy_describe_column = c::NodeFactory<command::DescribeColumnCommand>::make(access, legacy_table_id, std::vector<std::string>{"col"}, false, c::LogicalPlan::Attributes{});
    const auto legacy_show_tables = c::NodeFactory<command::ShowTablesCommand>::make(access, std::optional<std::string>{}, std::optional<std::string>{}, c::LogicalPlan::Attributes{});
    const auto legacy_show_properties = c::NodeFactory<command::ShowTablePropertiesCommand>::make(access, legacy_table_id, std::optional<std::string>{}, c::LogicalPlan::Attributes{});
    const auto legacy_show_columns = c::NodeFactory<command::ShowColumnsCommand>::make(access, std::optional<std::string>{}, legacy_table_id, c::LogicalPlan::Attributes{});
    const auto legacy_show_partitions = c::NodeFactory<command::ShowPartitionsCommand>::make(access, legacy_table_id, c::LogicalPlan::Attributes{}, std::optional<std::map<std::string, std::string>>{});
    const auto legacy_show_views = c::NodeFactory<command::ShowViewsCommand>::make(access, "db", std::optional<std::string>{}, c::LogicalPlan::Attributes{});
    using LegacySpec = std::map<std::string, std::string>;
    const auto legacy_serde = c::NodeFactory<command::AlterTableSerDePropertiesCommand>::make(access, legacy_table_id, std::optional<std::string>{"not.loaded"}, std::optional<LegacySpec>{}, std::optional<LegacySpec>{});
    const auto legacy_add_partition = c::NodeFactory<command::AlterTableAddPartitionCommand>::make(access, legacy_table_id, std::vector<std::pair<LegacySpec, std::optional<std::string>>>{}, true);
    const auto legacy_rename_partition = c::NodeFactory<command::AlterTableRenamePartitionCommand>::make(access, legacy_table_id, properties, properties);
    const auto legacy_drop_partition = c::NodeFactory<command::AlterTableDropPartitionCommand>::make(access, legacy_table_id, std::vector<LegacySpec>{}, true, false, true);
    const auto legacy_repair = c::NodeFactory<command::RepairTableCommand>::make(access, legacy_table_id, true, false);
    const auto legacy_location = c::NodeFactory<command::AlterTableSetLocationCommand>::make(access, legacy_table_id, std::optional<LegacySpec>{}, "not/read");
    const auto legacy_load_data = c::NodeFactory<command::LoadDataCommand>::make(access, legacy_table_id, "not/read", true, false, std::optional<LegacySpec>{});
    const auto set_configuration = c::NodeFactory<command::SetCommand>::make(access, command::SetCommand::KeyValue{});
    const auto reset_configuration = c::NodeFactory<command::ResetCommand>::make(access, std::optional<std::string>{});
    const auto describe_metadata_json = c::NodeFactory<command::DescribeRelationJsonCommand>::make(access, input, command::DescribeRelationJsonCommand::PartitionSpec{}, true);
    const auto loop_reference = c::NodeFactory<c::UnionLoopRef>::make(access, 7, c::LogicalPlan::Attributes{}, false);
    const auto cte_reference = c::NodeFactory<c::CTERelationRef>::make(access, 7, true, c::LogicalPlan::Attributes{}, false);
    const auto cte_definition = c::NodeFactory<c::CTERelationDef>::make(access, input, 7);
    const auto with_cte = c::NodeFactory<c::WithCTE>::make(access, input, c::WithCTE::Definitions{cte_definition});
    rejects([&] { validate_native_analyzer_read_plan(connection, cte_reference); }, "no visible nonrecursive definition");
    rejects([&] { validate_native_optimizer_read_plan(connection, cte_reference, c::OptimizerReadPhase::Before); }, "no visible nonrecursive definition");
    rejects([&] { validate_native_optimizer_read_plan(connection, cte_reference, c::OptimizerReadPhase::After); }, "unlowered CTERelationRef");
    rejects([&] { validate_native_analyzer_read_plan(connection, cte_definition); }, "no lexical WithCTE owner");
    rejects([&] { validate_native_optimizer_read_plan(connection, cte_definition, c::OptimizerReadPhase::Before); }, "no lexical WithCTE owner");
    rejects([&] { validate_native_optimizer_read_plan(connection, cte_definition, c::OptimizerReadPhase::After); }, "no lexical WithCTE owner");
    validate_native_analyzer_read_plan(connection, with_cte);
    validate_native_optimizer_read_plan(connection, with_cte, c::OptimizerReadPhase::Before);
    rejects([&] { validate_native_optimizer_read_plan(connection, with_cte, c::OptimizerReadPhase::After); }, "unlowered WithCTE");
    const auto unresolved_with = c::NodeFactory<c::UnresolvedWith>::make(access, input, c::UnresolvedWith::Relations{});
    const auto drop_temp_view = c::NodeFactory<command::DropTempViewCommand>::make(access, view_identifier);
    const auto create_table_like = c::NodeFactory<command::CreateTableLikeCommand>::make(access, c::TableIdentifier("target"),
        c::TableIdentifier("source"), c::CatalogStorageFormat{}, std::optional<std::string>{}, false);
    const auto insertable_relation_definition = c::NodeFactory<DescriptionSourceRelation>::make(access);
    const auto insertable_relation = c::NodeFactory<execution::datasources::LogicalRelation>::make(access, insertable_relation_definition, c::LogicalPlan::Attributes{});
    for (const auto &relation : c::LogicalPlan::Children{insertable_relation, insertable_relation->clone()}) {
        rejects([&] { validate_native_analyzer_read_plan(connection, relation); }, "logical node family");
        rejects([&] { validate_native_optimizer_read_plan(connection, relation, c::OptimizerReadPhase::Before); }, "logical node family");
        rejects([&] { validate_native_optimizer_read_plan(connection, relation, c::OptimizerReadPhase::After); }, "logical node family");
    }
    const auto insertable_command = c::NodeFactory<execution::datasources::InsertIntoDataSourceCommand>::make(access, insertable_relation, input, true);
    const auto datasource_ctas = c::NodeFactory<command::CreateDataSourceTableAsSelectCommand>::make(access, catalog_view_metadata, lemo::sql::SaveMode::Ignore, input, std::vector<std::string>{});

    auto raw_table = catalog_view_metadata;
    raw_table.identifier = c::TableIdentifier("raw");
    raw_table.provider = "parquet";
    const auto raw_create = c::NodeFactory<lemo::execution::datasources::CreateTable>::make(access, raw_table, lemo::sql::SaveMode::Ignore, std::optional<c::LogicalPlan::Ptr>{});
    const auto raw_ctas = c::NodeFactory<lemo::execution::datasources::CreateTable>::make(access, raw_table, lemo::sql::SaveMode::Overwrite, std::optional<c::LogicalPlan::Ptr>{input});
    for (const auto &node : {raw_create, raw_ctas}) {
        rejects([&] { validate_native_analyzer_read_plan(connection, node); }, "logical node family");
        rejects([&] { validate_native_optimizer_read_plan(connection, node, c::OptimizerReadPhase::Before); }, "logical node family");
        rejects([&] { validate_native_optimizer_read_plan(connection, node, c::OptimizerReadPhase::After); }, "logical node family");
    }
    const auto legacy_create_table = c::NodeFactory<command::CreateTableCommand>::make(access, catalog_view_metadata, true);
    const auto datasource_create_table = c::NodeFactory<command::CreateDataSourceTableCommand>::make(access, catalog_view_metadata, false);
    const auto legacy_add_columns = c::NodeFactory<command::AlterTableAddColumnsCommand>::make(access, legacy_table_id, std::vector<c::StructField>{});
    const auto legacy_change_column = c::NodeFactory<command::AlterTableChangeColumnCommand>::make(access, legacy_table_id, "old", c::StructField{"new", d::LogicalType::INTEGER, false, {}, {}});
    const auto resolved_column_name = c::NodeFactory<c::ResolvedFieldName>::make(access, std::vector<std::string>{}, c::StructField{"column", d::LogicalType::INTEGER, false, {}, {}});
    const auto declared_column = c::NodeFactory<c::ColumnDefinition>::make(access, "column", c::AnnotatedType(d::LogicalType::INTEGER));
    const auto declared_table_spec = c::NodeFactory<c::TableSpec>::make(access, c::TableSpecBase::Properties{}, std::optional<std::string>{"native"}, c::TableSpecBase::Properties{},
        std::optional<std::string>{}, std::optional<std::string>{}, std::optional<std::string>{}, c::SerdeInfo::Ptr{}, false);
    const auto v2_create_table = c::NodeFactory<c::CreateTable>::make(access, resolved_identifier, c::V2CreateTablePlan::Columns{declared_column}, c::V2CreateTablePlan::Transforms{}, c::TableSpecification{declared_table_spec}, false);
    const auto v2_replace_table = c::NodeFactory<c::ReplaceTable>::make(access, resolved_identifier, c::V2CreateTablePlan::Columns{declared_column}, c::V2CreateTablePlan::Transforms{}, c::TableSpecification{declared_table_spec}, true);
    for (const bool analyzed : {false, true}) {
        const auto create = c::NodeFactory<c::CreateTableAsSelect>::make(access, resolved_identifier, c::V2CreateTablePlan::Transforms{}, input, c::TableSpecification{declared_table_spec}, c::TableSpecBase::Properties{}, true, analyzed);
        const auto replace = c::NodeFactory<c::ReplaceTableAsSelect>::make(access, resolved_identifier, c::V2CreateTablePlan::Transforms{}, input, c::TableSpecification{declared_table_spec}, c::TableSpecBase::Properties{}, true, analyzed);
        for (const auto &node : {c::LogicalPlan::Ptr(create), c::LogicalPlan::Ptr(replace)}) {
            rejects([&] { validate_native_analyzer_read_plan(connection, node); }, "logical node family");
            rejects([&] { validate_native_optimizer_read_plan(connection, node, c::OptimizerReadPhase::Before); }, "logical node family");
            rejects([&] { validate_native_optimizer_read_plan(connection, node, c::OptimizerReadPhase::After); }, "logical node family");
        }
    }
    const auto create_index = c::NodeFactory<c::CreateIndex>::make(access, input, "i", "", true, c::CreateIndex::Columns{{resolved_column_name, {{"key", "value"}}}}, c::CreateIndex::Properties{});
    const auto drop_columns = c::NodeFactory<c::DropColumns>::make(access, input, std::vector<c::PlanningBorrow<const c::FieldName>>{resolved_column_name}, true);
    const auto rename_column = c::NodeFactory<c::RenameColumn>::make(access, input, resolved_column_name, "new");
    const auto create_sql_function = c::NodeFactory<command::CreateSQLFunctionCommand>::make(access, c::FunctionIdentifier("f"), std::optional<std::string>{}, "", std::optional<std::string>{}, std::optional<std::string>{}, std::optional<std::string>{}, std::optional<bool>{}, std::optional<bool>{}, false, false, false, false);
    const auto directory_write = c::NodeFactory<command::InsertIntoDataSourceDirCommand>::make(access, c::CatalogStorageFormat{}, "", input, false);
    const auto legacy_describe_table = c::NodeFactory<command::DescribeTableCommand>::make(access, legacy_table_id, properties, true, c::LogicalPlan::Attributes{});
    const auto legacy_describe_query = c::NodeFactory<command::DescribeQueryCommand>::make(access, "SELECT 1", input);
    const auto legacy_show_create = c::NodeFactory<command::ShowCreateTableCommand>::make(access, legacy_table_id, c::LogicalPlan::Attributes{});
    const auto legacy_show_create_serde = c::NodeFactory<command::ShowCreateTableAsSerdeCommand>::make(access, legacy_table_id, c::LogicalPlan::Attributes{});
    for (const c::LogicalPlan::Ptr &plan : {c::LogicalPlan::Ptr(drop), c::LogicalPlan::Ptr(insert),
            c::LogicalPlan::Ptr(transpose), c::LogicalPlan::Ptr(multiple), c::LogicalPlan::Ptr(comment),
            c::LogicalPlan::Ptr(collation), c::LogicalPlan::Ptr(location), c::LogicalPlan::Ptr(set), c::LogicalPlan::Ptr(unset),
            c::LogicalPlan::Ptr(table), c::LogicalPlan::Ptr(unresolved_view), c::LogicalPlan::Ptr(either), c::LogicalPlan::Ptr(procedure),
            c::LogicalPlan::Ptr(create_namespace), c::LogicalPlan::Ptr(drop_namespace), c::LogicalPlan::Ptr(namespace_properties),
            c::LogicalPlan::Ptr(namespace_location), c::LogicalPlan::Ptr(namespace_comment), c::LogicalPlan::Ptr(use),
            c::LogicalPlan::Ptr(refresh_table), c::LogicalPlan::Ptr(refresh_function), c::LogicalPlan::Ptr(drop_table), c::LogicalPlan::Ptr(rename), c::LogicalPlan::Ptr(recover), c::LogicalPlan::Ptr(load),
            c::LogicalPlan::Ptr(truncate), c::LogicalPlan::Ptr(drop_view), c::LogicalPlan::Ptr(repair),
            c::LogicalPlan::Ptr(set_view), c::LogicalPlan::Ptr(unset_view), c::LogicalPlan::Ptr(serde),
            c::LogicalPlan::Ptr(drop_index), c::LogicalPlan::Ptr(analyze), c::LogicalPlan::Ptr(analyze_all),
            c::LogicalPlan::Ptr(analyze_columns), c::LogicalPlan::Ptr(show_extended), c::LogicalPlan::Ptr(show_views),
            c::LogicalPlan::Ptr(show_functions), c::LogicalPlan::Ptr(show_create), c::LogicalPlan::Ptr(show_columns), c::LogicalPlan::Ptr(time_travel), c::LogicalPlan::Ptr(describe_function), c::LogicalPlan::Ptr(create_function),
            c::LogicalPlan::Ptr(create_udf), c::LogicalPlan::Ptr(set_variable), c::LogicalPlan::Ptr(catalog_relation),
            c::LogicalPlan::Ptr(temporary_relation), c::LogicalPlan::Ptr(persistent_view), c::LogicalPlan::Ptr(temporary_view), c::LogicalPlan::Ptr(create_view), c::LogicalPlan::Ptr(alter_view),
            c::LogicalPlan::Ptr(alter_schema), c::LogicalPlan::Ptr(describe_relation), c::LogicalPlan::Ptr(describe_column), c::LogicalPlan::Ptr(immediate), c::LogicalPlan::Ptr(holder), c::LogicalPlan::Ptr(named), c::LogicalPlan::Ptr(positional), c::LogicalPlan::Ptr(having), c::LogicalPlan::Ptr(aliases), c::LogicalPlan::Ptr(unresolved_inline), c::LogicalPlan::Ptr(resolved_inline), c::LogicalPlan::Ptr(tvf), c::LogicalPlan::Ptr(tvf_aliases), c::LogicalPlan::Ptr(window_definitions), c::LogicalPlan::Ptr(unresolved_namespace), c::LogicalPlan::Ptr(current_namespace), c::LogicalPlan::Ptr(function_name), c::LogicalPlan::Ptr(identifier_name), c::LogicalPlan::Ptr(resolved_namespace), c::LogicalPlan::Ptr(resolved_identifier), c::LogicalPlan::Ptr(describe_namespace), c::LogicalPlan::Ptr(show_namespaces), c::LogicalPlan::Ptr(show_tables), c::LogicalPlan::Ptr(show_properties), c::LogicalPlan::Ptr(drop_function), c::LogicalPlan::Ptr(drop_variable), c::LogicalPlan::Ptr(noop), c::LogicalPlan::Ptr(cache_table), c::LogicalPlan::Ptr(cache_select), c::LogicalPlan::Ptr(uncache_table), c::LogicalPlan::Ptr(create_variable), c::LogicalPlan::Ptr(group_pandas), c::LogicalPlan::Ptr(group_arrow), c::LogicalPlan::Ptr(cogroup_pandas), c::LogicalPlan::Ptr(cogroup_arrow), c::LogicalPlan::Ptr(batch_python), c::LogicalPlan::Ptr(arrow_python), c::LogicalPlan::Ptr(batch_python_udtf), c::LogicalPlan::Ptr(arrow_python_udtf), c::LogicalPlan::Ptr(sequence), c::LogicalPlan::Ptr(single_statement), c::LogicalPlan::Ptr(leave_statement), c::LogicalPlan::Ptr(iterate_statement), c::LogicalPlan::Ptr(error_condition), c::LogicalPlan::Ptr(unresolved_hint), c::LogicalPlan::Ptr(resolved_hint), c::LogicalPlan::Ptr(add_jars), c::LogicalPlan::Ptr(add_files), c::LogicalPlan::Ptr(add_archives), c::LogicalPlan::Ptr(list_files), c::LogicalPlan::Ptr(list_jars), c::LogicalPlan::Ptr(list_archives), c::LogicalPlan::Ptr(set_catalog), c::LogicalPlan::Ptr(set_namespace), c::LogicalPlan::Ptr(show_catalogs), c::LogicalPlan::Ptr(show_current_namespace), c::LogicalPlan::Ptr(unset_namespace_properties), c::LogicalPlan::Ptr(clear_cache), c::LogicalPlan::Ptr(legacy_create_function), c::LogicalPlan::Ptr(legacy_drop_function), c::LogicalPlan::Ptr(legacy_refresh_function), c::LogicalPlan::Ptr(legacy_describe_function), c::LogicalPlan::Ptr(legacy_show_functions), c::LogicalPlan::Ptr(create_database), c::LogicalPlan::Ptr(drop_database), c::LogicalPlan::Ptr(database_properties), c::LogicalPlan::Ptr(database_location), c::LogicalPlan::Ptr(describe_database), c::LogicalPlan::Ptr(analyze_database), c::LogicalPlan::Ptr(refresh_resource), c::LogicalPlan::Ptr(legacy_analyze_table), c::LogicalPlan::Ptr(legacy_analyze_columns), c::LogicalPlan::Ptr(legacy_analyze_partitions), c::LogicalPlan::Ptr(legacy_drop_table), c::LogicalPlan::Ptr(legacy_set_properties), c::LogicalPlan::Ptr(legacy_unset_properties), c::LogicalPlan::Ptr(legacy_rename_table), c::LogicalPlan::Ptr(legacy_truncate_table), c::LogicalPlan::Ptr(legacy_refresh_table), c::LogicalPlan::Ptr(persistent_function), c::LogicalPlan::Ptr(nonpersistent_function), c::LogicalPlan::Ptr(empty_relation), c::LogicalPlan::Ptr(pipe_boundary), c::LogicalPlan::Ptr(ordered_join), c::LogicalPlan::Ptr(script_transform), c::LogicalPlan::Ptr(legacy_describe_column), c::LogicalPlan::Ptr(legacy_show_tables), c::LogicalPlan::Ptr(legacy_show_properties), c::LogicalPlan::Ptr(legacy_show_columns), c::LogicalPlan::Ptr(legacy_show_partitions), c::LogicalPlan::Ptr(legacy_show_views), c::LogicalPlan::Ptr(legacy_serde), c::LogicalPlan::Ptr(legacy_add_partition), c::LogicalPlan::Ptr(legacy_rename_partition), c::LogicalPlan::Ptr(legacy_drop_partition), c::LogicalPlan::Ptr(legacy_repair), c::LogicalPlan::Ptr(legacy_location), c::LogicalPlan::Ptr(legacy_load_data), c::LogicalPlan::Ptr(set_configuration), c::LogicalPlan::Ptr(reset_configuration), c::LogicalPlan::Ptr(describe_metadata_json), c::LogicalPlan::Ptr(loop_reference), c::LogicalPlan::Ptr(unresolved_with), c::LogicalPlan::Ptr(drop_temp_view), c::LogicalPlan::Ptr(create_table_like), c::LogicalPlan::Ptr(legacy_describe_table), c::LogicalPlan::Ptr(legacy_describe_query), c::LogicalPlan::Ptr(legacy_show_create), c::LogicalPlan::Ptr(legacy_show_create_serde), c::LogicalPlan::Ptr(directory_write), c::LogicalPlan::Ptr(create_sql_function), c::LogicalPlan::Ptr(drop_columns), c::LogicalPlan::Ptr(rename_column), c::LogicalPlan::Ptr(legacy_add_columns), c::LogicalPlan::Ptr(legacy_change_column), c::LogicalPlan::Ptr(legacy_create_table), c::LogicalPlan::Ptr(datasource_create_table), c::LogicalPlan::Ptr(datasource_ctas), c::LogicalPlan::Ptr(insertable_command), c::LogicalPlan::Ptr(create_index), c::LogicalPlan::Ptr(v2_create_table), c::LogicalPlan::Ptr(v2_replace_table)}) {
        try {
            rejects([&] { validate_native_analyzer_read_plan(connection, plan); }, "logical node family");
            rejects([&] { validate_native_optimizer_read_plan(connection, plan, c::OptimizerReadPhase::Before); }, "logical node family");
            rejects([&] { validate_native_optimizer_read_plan(connection, plan, c::OptimizerReadPhase::After); }, "logical node family");
        } catch (const std::exception &error) {
            throw std::runtime_error(plan->node_name() + ": " + error.what());
        }
    }
}

void validate_supported_description_boundaries(d::Connection &connection) {
    auto access = execution::CurrentAccess::get();
    const auto unresolved_relation = c::NodeFactory<c::UnresolvedRelation>::make(access, c::TableIdentifier("target"));
    const auto explain = c::NodeFactory<execution::command::ExplainCommand>::make(access, unresolved_relation, execution::ExplainMode::Extended);
    const auto external_runner = c::NodeFactory<DescriptionExternalRunner>::make(access);
    const auto external_command = c::NodeFactory<execution::command::ExternalCommandExecutor>::make(access, external_runner, "opaque", std::map<std::string, std::string>{});
    rejects([&] { validate_native_analyzer_read_plan(connection, external_command); }, "logical node family");
    rejects([&] { validate_native_optimizer_read_plan(connection, external_command, c::OptimizerReadPhase::Before); }, "logical node family");
    rejects([&] { validate_native_optimizer_read_plan(connection, external_command, c::OptimizerReadPhase::After); }, "logical node family");
    if (external_runner->calls != 0) throw std::runtime_error("LP admission invoked external command plugin");
    rejects([&] { validate_native_analyzer_read_plan(connection, explain); }, "logical node family");
    rejects([&] { validate_native_optimizer_read_plan(connection, explain, c::OptimizerReadPhase::Before); }, "logical node family");
    rejects([&] { validate_native_optimizer_read_plan(connection, explain, c::OptimizerReadPhase::After); }, "logical node family");
    rejects([&] { validate_native_analyzer_read_plan(connection, unresolved_relation); }, "logical node family");
    rejects([&] { validate_native_optimizer_read_plan(connection, unresolved_relation, c::OptimizerReadPhase::Before); }, "logical node family");
    rejects([&] { validate_native_optimizer_read_plan(connection, unresolved_relation, c::OptimizerReadPhase::After); }, "logical node family");
    const auto unresolved_source = c::NodeFactory<c::UnresolvedDataSource>::make(access, "hive", std::optional<c::PlanSchema>{},
        c::CaseInsensitiveStringMap({{"PaTh", "opaque"}}), false, std::vector<std::string>{"opaque", ""});
    rejects([&] { validate_native_analyzer_read_plan(connection, unresolved_source); }, "logical node family");
    rejects([&] { validate_native_optimizer_read_plan(connection, unresolved_source, c::OptimizerReadPhase::Before); }, "logical node family");
    rejects([&] { validate_native_optimizer_read_plan(connection, unresolved_source, c::OptimizerReadPhase::After); }, "logical node family");
    const auto one = c::NodeFactory<c::OneRowRelation>::make(access);
    const auto resolved_table_catalog = c::NodeFactory<ResolvedDescriptionCatalog>::make(access);
    const auto resolved_table_provider = c::NodeFactory<ResolvedDescriptionTable>::make(access, std::vector<c::Column::Ptr>{});
    const auto resolved_table = c::NodeFactory<c::ResolvedTable>::make(access, resolved_table_catalog, c::Identifier::of({"ns"}, "t"),
        resolved_table_provider, c::LogicalPlan::Attributes{});
    rejects([&] { validate_native_analyzer_read_plan(connection, resolved_table); }, "logical node family");
    rejects([&] { validate_native_optimizer_read_plan(connection, resolved_table, c::OptimizerReadPhase::Before); }, "logical node family");
    rejects([&] { validate_native_optimizer_read_plan(connection, resolved_table, c::OptimizerReadPhase::After); }, "logical node family");
    if (resolved_table_provider->column_reads() != 0) throw std::runtime_error("LP refusal touched provider columns");

    const auto holder_relation = c::NodeFactory<c::DataSourceRelation>::make(access, resolved_table_provider, c::LogicalPlan::Attributes{});
    const auto holder_builder = c::NodeFactory<DescriptionScanBuilder>::make(access);
    const auto scan_holder = c::NodeFactory<execution::datasources::v2::ScanBuilderHolder>::make(access, c::LogicalPlan::Attributes{}, holder_relation, holder_builder);
    rejects([&] { validate_native_analyzer_read_plan(connection, scan_holder); }, "logical node family");
    rejects([&] { validate_native_optimizer_read_plan(connection, scan_holder, c::OptimizerReadPhase::Before); }, "logical node family");
    rejects([&] { validate_native_optimizer_read_plan(connection, scan_holder, c::OptimizerReadPhase::After); }, "logical node family");
    if (holder_builder->calls != 0 || resolved_table_provider->column_reads() != 0) throw std::runtime_error("holder admission must refuse before provider callbacks");

    d::DuckDB completed_database(nullptr);
    const auto completed_connection = lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(completed_database));
    const auto completed_data = lemo::catalyst_local_relation_data(std::make_shared<lemo::NativeLocalRelationData>(completed_connection,
        d::vector<d::LogicalType>{d::LogicalType::INTEGER}, std::vector<std::reference_wrapper<d::DataChunk>>{}));
    const auto completed_rows = c::NodeFactory<execution::CollectedPlanResult>::make(access, completed_data);
    const auto completed_output = c::LogicalPlan::Attributes{c::NodeFactory<c::AttributeReference>::make(access, "completed", d::LogicalType::INTEGER)};
    const auto completed_logical = c::NodeFactory<c::LocalRelation>::make(access, completed_output);
    validate_native_analyzer_read_plan(connection, completed_logical);
    validate_native_optimizer_read_plan(connection, completed_logical, c::OptimizerReadPhase::Before);
    validate_native_optimizer_read_plan(connection, completed_logical, c::OptimizerReadPhase::After);
    const auto completed_physical = c::NodeFactory<execution::EmptyRelationExec>::make(access, completed_logical);
    const auto command_result = c::NodeFactory<c::CommandResult>::make(access, completed_output, completed_logical, completed_physical, completed_rows);
    rejects([&] { validate_native_analyzer_read_plan(connection, command_result); }, "logical node family");
    rejects([&] { validate_native_optimizer_read_plan(connection, command_result, c::OptimizerReadPhase::Before); }, "logical node family");
    rejects([&] { validate_native_optimizer_read_plan(connection, command_result, c::OptimizerReadPhase::After); }, "logical node family");

    const auto batch_writer = c::NodeFactory<DescriptionBatchWrite>::make(access);
    const auto custom_metric = c::NodeFactory<DescriptionCustomMetric>::make(access);
    const auto write_v2 = c::NodeFactory<execution::datasources::v2::WriteToDataSourceV2>::make(access, holder_relation, batch_writer, one,
        std::vector<c::PlanningBorrow<const c::connector::CustomMetric>>{custom_metric, custom_metric});
    rejects([&] { validate_native_analyzer_read_plan(connection, write_v2); }, "logical node family");
    rejects([&] { validate_native_optimizer_read_plan(connection, write_v2, c::OptimizerReadPhase::Before); }, "logical node family");
    rejects([&] { validate_native_optimizer_read_plan(connection, write_v2, c::OptimizerReadPhase::After); }, "logical node family");
    if (batch_writer->calls != 0 || custom_metric->calls != 0 || resolved_table_provider->column_reads() != 0)
        throw std::runtime_error("write LP must refuse before writer/metrics/provider callbacks");

    const auto batch_profile = c::NodeFactory<DescriptionResourceProfile>::make(access, 9);
    const auto batch_function = c::NodeFactory<c::Literal>::make(access, d::Value::INTEGER(1));
    const auto pandas_batch = c::NodeFactory<c::MapInPandas>::make(access, batch_function, c::LogicalPlan::Attributes{}, one, true, batch_profile);
    const auto arrow_batch = c::NodeFactory<c::MapInArrow>::make(access, batch_function, c::LogicalPlan::Attributes{}, one, false, batch_profile);
    for (const c::LogicalPlan::Ptr &plan : {c::LogicalPlan::Ptr(pandas_batch), c::LogicalPlan::Ptr(arrow_batch)}) {
        rejects([&] { validate_native_analyzer_read_plan(connection, plan); }, "logical node family");
        rejects([&] { validate_native_optimizer_read_plan(connection, plan, c::OptimizerReadPhase::Before); }, "logical node family");
        rejects([&] { validate_native_optimizer_read_plan(connection, plan, c::OptimizerReadPhase::After); }, "logical node family");
    }
    if (batch_profile->metadata_calls != 0) throw std::runtime_error("batch map admission must refuse before profile metadata callbacks");

    const auto object_attribute = c::NodeFactory<c::AttributeReference>::make(access, "object", d::LogicalType::INTEGER);
    const auto object_child = c::NodeFactory<c::Project>::make(access, c::Project::ProjectList{object_attribute}, one);
    const auto iterator_function = c::NodeFactory<DescriptionMappingFunction<c::IteratorMappingFunctionDescription>>::make(access);
    const auto element_function = c::NodeFactory<DescriptionMappingFunction<c::ElementMappingFunctionDescription>>::make(access);
    const auto mapping_class = c::NodeFactory<DescriptionMappingClass>::make(access);
    const auto object_partitions = c::NodeFactory<c::MapPartitions>::make(access, iterator_function, object_attribute, object_child);
    const auto object_elements = c::NodeFactory<c::MapElements>::make(access, element_function, mapping_class, c::PlanSchema{}, object_attribute, object_child);
    for (const c::LogicalPlan::Ptr &plan : {c::LogicalPlan::Ptr(object_partitions), c::LogicalPlan::Ptr(object_elements)}) {
        rejects([&] { validate_native_analyzer_read_plan(connection, plan); }, "logical node family");
        rejects([&] { validate_native_optimizer_read_plan(connection, plan, c::OptimizerReadPhase::Before); }, "logical node family");
        rejects([&] { validate_native_optimizer_read_plan(connection, plan, c::OptimizerReadPhase::After); }, "logical node family");
    }
    const auto opaque_function = c::NodeFactory<AdmissionOpaqueObjectFunction>::make(access);
    const auto typed_object_filter = c::NodeFactory<c::TypedFilter>::make(access,opaque_function,mapping_class,c::PlanSchema{},object_attribute,object_child);
    rejects([&] { validate_native_analyzer_read_plan(connection, typed_object_filter); }, "TypedFilter requires qualified object-filter lowering and a physical consumer");
    rejects([&] { validate_native_optimizer_read_plan(connection, typed_object_filter, c::OptimizerReadPhase::Before); }, "TypedFilter requires qualified object-filter lowering and a physical consumer");
    rejects([&] { validate_native_optimizer_read_plan(connection, typed_object_filter, c::OptimizerReadPhase::After); }, "TypedFilter requires qualified object-filter lowering and a physical consumer");
    const auto appended_columns = c::NodeFactory<c::AppendColumns>::make(access,opaque_function,mapping_class,c::PlanSchema{},object_attribute,std::vector<c::NamedExpressionPtr>{object_attribute},object_child);
    rejects([&] { validate_native_analyzer_read_plan(connection, appended_columns); }, "AppendColumns requires a qualified object-append physical consumer");
    rejects([&] { validate_native_optimizer_read_plan(connection, appended_columns, c::OptimizerReadPhase::Before); }, "AppendColumns requires a qualified object-append physical consumer");
    rejects([&] { validate_native_optimizer_read_plan(connection, appended_columns, c::OptimizerReadPhase::After); }, "AppendColumns requires a qualified object-append physical consumer");
    const auto deserialized_object = c::NodeFactory<c::DeserializeToObject>::make(access,object_attribute,object_attribute,object_child);
    rejects([&] { validate_native_analyzer_read_plan(connection, deserialized_object); }, "DeserializeToObject requires a qualified native expression/RDD physical consumer");
    rejects([&] { validate_native_optimizer_read_plan(connection, deserialized_object, c::OptimizerReadPhase::Before); }, "DeserializeToObject requires a qualified native expression/RDD physical consumer");
    rejects([&] { validate_native_optimizer_read_plan(connection, deserialized_object, c::OptimizerReadPhase::After); }, "DeserializeToObject requires a qualified native expression/RDD physical consumer");
    const auto serialized_object = c::NodeFactory<c::SerializeFromObject>::make(access,std::vector<c::NamedExpressionPtr>{object_attribute},deserialized_object);
    rejects([&] { validate_native_analyzer_read_plan(connection, serialized_object); }, "SerializeFromObject requires a qualified native object serializer physical consumer");
    rejects([&] { validate_native_optimizer_read_plan(connection, serialized_object, c::OptimizerReadPhase::Before); }, "SerializeFromObject requires a qualified native object serializer physical consumer");
    rejects([&] { validate_native_optimizer_read_plan(connection, serialized_object, c::OptimizerReadPhase::After); }, "SerializeFromObject requires a qualified native object serializer physical consumer");
    const auto appended_object = c::NodeFactory<c::AppendColumnsWithObject>::make(access,opaque_function,std::vector<c::NamedExpressionPtr>{object_attribute},std::vector<c::NamedExpressionPtr>{object_attribute},deserialized_object);
    rejects([&] { validate_native_analyzer_read_plan(connection, appended_object); }, "AppendColumnsWithObject requires a qualified native object-append physical consumer");
    rejects([&] { validate_native_optimizer_read_plan(connection, appended_object, c::OptimizerReadPhase::Before); }, "AppendColumnsWithObject requires a qualified native object-append physical consumer");
    rejects([&] { validate_native_optimizer_read_plan(connection, appended_object, c::OptimizerReadPhase::After); }, "AppendColumnsWithObject requires a qualified native object-append physical consumer");
    const auto cache_relation = lemo::test::cache_description::make_relation(access,c::LogicalPlan::Attributes{object_attribute});
    for (const c::LogicalPlan::Ptr &plan : {c::LogicalPlan::Ptr(cache_relation), cache_relation->clone(), c::LogicalPlan::Ptr(cache_relation->with_output({}))}) {
        rejects([&] { validate_native_analyzer_read_plan(connection, plan); }, "logical node family");
        rejects([&] { validate_native_optimizer_read_plan(connection, plan, c::OptimizerReadPhase::Before); }, "logical node family");
        rejects([&] { validate_native_optimizer_read_plan(connection, plan, c::OptimizerReadPhase::After); }, "logical node family");
    }
    const auto group_function = c::NodeFactory<DescriptionMappingFunction<c::GroupMappingFunctionDescription>>::make(access);
    const auto cogroup_function = c::NodeFactory<DescriptionMappingFunction<c::CoGroupMappingFunctionDescription>>::make(access);
    const auto object_group = c::NodeFactory<c::MapGroups>::make(access, group_function, object_attribute, object_attribute,
        c::LogicalPlan::Attributes{object_attribute}, c::LogicalPlan::Attributes{object_attribute}, c::SortOrder::Ordering{}, object_attribute, object_child);
    const auto object_cogroup = c::NodeFactory<c::CoGroup>::make(access, cogroup_function, object_attribute, object_attribute, object_attribute,
        c::LogicalPlan::Attributes{object_attribute}, c::LogicalPlan::Attributes{object_attribute}, c::LogicalPlan::Attributes{object_attribute}, c::LogicalPlan::Attributes{object_attribute},
        c::SortOrder::Ordering{}, c::SortOrder::Ordering{}, object_attribute, object_child, object_child);
    for (const c::LogicalPlan::Ptr &plan : {c::LogicalPlan::Ptr(object_group), c::LogicalPlan::Ptr(object_cogroup)}) {
        rejects([&] { validate_native_analyzer_read_plan(connection, plan); }, "logical node family");
        rejects([&] { validate_native_optimizer_read_plan(connection, plan, c::OptimizerReadPhase::Before); }, "logical node family");
        rejects([&] { validate_native_optimizer_read_plan(connection, plan, c::OptimizerReadPhase::After); }, "logical node family");
    }
    const auto r_function = c::NodeFactory<c::RByteArrayDescription>::make(access, std::vector<int8_t>{1, 2});
    const auto r_packages = c::NodeFactory<c::RByteArrayDescription>::make(access, std::vector<int8_t>{});
    const auto r_broadcasts = c::NodeFactory<c::RBroadcastArrayDescription>::make(access, std::vector<c::PlanningBorrow<const c::RBroadcastDescription>>{});
    const auto r_map = c::NodeFactory<c::MapPartitionsInR>::make(access, r_function, r_packages, r_broadcasts, c::PlanSchema{}, c::PlanSchema{}, object_attribute, object_child);
    const auto r_arrow_map = c::NodeFactory<c::MapPartitionsInRWithArrow>::make(access, r_function, r_packages, r_broadcasts, c::PlanSchema{}, c::LogicalPlan::Attributes{object_attribute}, object_child);
    const auto r_group = c::NodeFactory<c::FlatMapGroupsInR>::make(access, r_function, r_packages, r_broadcasts, c::PlanSchema{}, c::PlanSchema{}, object_attribute, object_attribute,
        c::LogicalPlan::Attributes{object_attribute}, c::LogicalPlan::Attributes{object_attribute}, object_attribute, object_child);
    const auto r_arrow_group = c::NodeFactory<c::FlatMapGroupsInRWithArrow>::make(access, r_function, r_packages, r_broadcasts, c::PlanSchema{}, c::LogicalPlan::Attributes{object_attribute}, object_attribute,
        c::LogicalPlan::Attributes{object_attribute}, object_child);
    for (const c::LogicalPlan::Ptr &plan : {c::LogicalPlan::Ptr(r_map), c::LogicalPlan::Ptr(r_arrow_map), c::LogicalPlan::Ptr(r_group), c::LogicalPlan::Ptr(r_arrow_group)}) {
        rejects([&] { validate_native_analyzer_read_plan(connection, plan); }, "logical node family");
        rejects([&] { validate_native_optimizer_read_plan(connection, plan, c::OptimizerReadPhase::Before); }, "logical node family");
        rejects([&] { validate_native_optimizer_read_plan(connection, plan, c::OptimizerReadPhase::After); }, "logical node family");
    }
    const auto procedure_catalog = c::NodeFactory<AdmissionProcedureCatalog>::make(access);
    const auto procedure_provider = c::NodeFactory<AdmissionBoundProcedure>::make(access);
    const auto procedure_description = c::NodeFactory<c::ResolvedProcedure>::make(access, procedure_catalog, c::Identifier::of({"ns"}, "proc"), procedure_provider);
    const auto call_description = c::NodeFactory<c::Call>::make(access, procedure_description, c::LogicalPlan::Expressions{object_attribute});
    const auto rdd_session = c::NodeFactory<AdmissionRDDSession>::make(access);
    const auto object_rdd_source = c::NodeFactory<DescriptionMappingFunction<execution::ExternalObjectRDDDescription>>::make(access);
    const auto row_rdd_source = c::NodeFactory<DescriptionMappingFunction<execution::InternalRowRDDDescription>>::make(access);
    const auto external_rdd_description = c::NodeFactory<execution::ExternalRDD>::make(access, object_attribute, object_rdd_source, rdd_session);
    const auto logical_rdd_description = c::NodeFactory<execution::LogicalRDD>::make(access, c::LogicalPlan::Attributes{object_attribute}, row_rdd_source,
        c::NodeFactory<c::UnknownPartitioning>::make(access, 0), c::SortOrder::Ordering{}, false, c::PlanningBorrow<const c::SparkDataStream>{}, rdd_session);
    const auto creatable_provider = c::NodeFactory<DescriptionMappingFunction<execution::datasources::CreatableRelationProviderDescription>>::make(access);
    const auto save_description = c::NodeFactory<execution::datasources::SaveIntoDataSourceCommand>::make(access, object_child, creatable_provider,
        execution::datasources::SaveIntoDataSourceCommand::Options(execution::datasources::SaveIntoDataSourceCommand::Map{}), lemo::sql::SaveMode::Append);
    const auto hive_format = c::NodeFactory<AdmissionHiveFormat>::make(access);
    const auto write_files = c::NodeFactory<execution::datasources::WriteFiles>::make(access, object_child, hive_format,
        c::LogicalPlan::Attributes{}, std::nullopt, execution::datasources::WriteFilesOptions{}, execution::datasources::TablePartitionSpec{});
    for (const auto &files : c::LogicalPlan::Children{write_files, write_files->clone()}) {
        rejects([&] { validate_native_analyzer_read_plan(connection, files); }, "logical node family");
        rejects([&] { validate_native_optimizer_read_plan(connection, files, c::OptimizerReadPhase::Before); }, "logical node family");
        rejects([&] { validate_native_optimizer_read_plan(connection, files, c::OptimizerReadPhase::After); }, "logical node family");
    }
    if (hive_format->calls != 0) throw std::runtime_error("WriteFiles admission invoked a file-format provider");

    const auto hadoop_insert = c::NodeFactory<execution::datasources::InsertIntoHadoopFsRelationCommand>::make(access,
        "/not-opened", execution::datasources::TablePartitionSpec{}, false, c::LogicalPlan::Attributes{},
        std::nullopt, hive_format, execution::datasources::WriteOptions{}, object_child, lemo::sql::SaveMode::Overwrite,
        std::optional<c::CatalogTable>{}, execution::CacheFileIndex::Ptr{}, std::vector<std::string>{});
    for (const auto &node : c::LogicalPlan::Children{hadoop_insert, hadoop_insert->clone()}) {
        rejects([&] { validate_native_analyzer_read_plan(connection, node); }, "qualified command physical consumer");
        rejects([&] { validate_native_optimizer_read_plan(connection, node, c::OptimizerReadPhase::Before); }, "qualified command physical consumer");
        rejects([&] { validate_native_optimizer_read_plan(connection, node, c::OptimizerReadPhase::After); }, "qualified command physical consumer");
    }
    if (hive_format->calls != 0) throw std::runtime_error("Hadoop insert admission invoked a file-format provider");

    const auto hive_path = c::NodeFactory<DescriptionMappingFunction<execution::hive::HiveTempPathDescription>>::make(access);
    const c::CatalogTable hive_metadata(c::TableIdentifier("hive", "db"), c::CatalogTableType::MANAGED,
        c::CatalogStorageFormat{}, c::PlanSchema{}, {}, {}, {}, "owner", 123, 456, "4.0.1", {}, {}, {}, {}, {}, {}, false, true, {}, {});
    const auto hive_ctas_description = c::NodeFactory<execution::hive::CreateHiveTableAsSelectCommand>::make(access, hive_metadata, object_child, std::vector<std::string>{"object"}, lemo::sql::SaveMode::Append);
    const auto hive_directory_description = c::NodeFactory<execution::hive::InsertIntoHiveDirCommand>::make(access, false, hive_metadata.storage, object_child, true, std::vector<std::string>{"object"});
    const auto hive_insert_description = c::NodeFactory<execution::hive::InsertIntoHiveTable>::make(access, hive_metadata, execution::hive::InsertIntoHiveTable::PartitionMap{}, object_child, false, false,
        std::vector<std::string>{"object"}, c::LogicalPlan::Attributes{}, std::optional<c::BucketSpec>{}, execution::datasources::WriteOptions{}, hive_format, hive_path);
    for (const c::LogicalPlan::Ptr &plan : {c::LogicalPlan::Ptr(procedure_description), c::LogicalPlan::Ptr(call_description), c::LogicalPlan::Ptr(external_rdd_description), c::LogicalPlan::Ptr(logical_rdd_description),
            c::LogicalPlan::Ptr(save_description), c::LogicalPlan::Ptr(hive_ctas_description)}) {
        rejects([&] { validate_native_analyzer_read_plan(connection, plan); }, "logical node family");
        rejects([&] { validate_native_optimizer_read_plan(connection, plan, c::OptimizerReadPhase::Before); }, "logical node family");
        rejects([&] { validate_native_optimizer_read_plan(connection, plan, c::OptimizerReadPhase::After); }, "logical node family");
    }
    const auto v1_hive_role = access.cast<const execution::datasources::FileWriteCommand>(hive_insert_description);
    if (!v1_hive_role || v1_hive_role->file_format() != hive_format || !v1_hive_role->partition_columns().empty() ||
            !v1_hive_role->static_partitions().empty() || v1_hive_role->bucket_spec() || !v1_hive_role->options().empty() ||
            !v1_hive_role->required_ordering().empty())
        throw std::runtime_error("actual V1 role metadata differs before conservative command admission");
    for (const auto &plan : c::LogicalPlan::Children{hive_directory_description, hive_directory_description->clone(), hive_insert_description, hive_insert_description->clone()}) {
        rejects([&] { validate_native_analyzer_read_plan(connection, plan); }, "logical node family Command requires a qualified command physical consumer");
        rejects([&] { validate_native_optimizer_read_plan(connection, plan, c::OptimizerReadPhase::Before); }, "logical node family Command requires a qualified command physical consumer");
        rejects([&] { validate_native_optimizer_read_plan(connection, plan, c::OptimizerReadPhase::After); }, "logical node family Command requires a qualified command physical consumer");
    }
    if (hive_format->calls != 0) throw std::runtime_error("DataWritingCommand admission invoked a file-format provider");
    const auto set_left_attr = c::NodeFactory<c::AttributeReference>::make(access, "set_left", d::LogicalType::STRUCT({{"left_name", d::LogicalType::INTEGER}}));
    const auto set_right_attr = c::NodeFactory<c::AttributeReference>::make(access, "set_right", d::LogicalType::STRUCT({{"right_name", d::LogicalType::INTEGER}}));
    const auto set_left = c::NodeFactory<c::LocalRelation>::make(access, c::LogicalPlan::Attributes{set_left_attr});
    const auto set_right = c::NodeFactory<c::LocalRelation>::make(access, c::LogicalPlan::Attributes{set_right_attr});
    const auto structural_union = c::NodeFactory<c::Union>::make(access, c::LogicalPlan::Children{set_left, set_right});
    if (!structural_union->resolved()) throw std::runtime_error("source structural Union LP should resolve before independently qualified native admission");
    rejects([&] { validate_native_analyzer_read_plan(connection, structural_union); }, "aligned actual attribute types/annotations");
    rejects([&] { validate_native_optimizer_read_plan(connection, structural_union, c::OptimizerReadPhase::Before); }, "aligned actual attribute types/annotations");
    rejects([&] { validate_native_optimizer_read_plan(connection, structural_union, c::OptimizerReadPhase::After); }, "aligned actual attribute types/annotations");
    const auto set_input_left = c::NodeFactory<c::Range>::make(access, 0, 3);
    const auto set_input_right = c::NodeFactory<c::Range>::make(access, 4, 7);
    const auto set_intersect = c::NodeFactory<c::Intersect>::make(access, set_input_left, set_input_right, false);
    const auto set_except = c::NodeFactory<c::Except>::make(access, set_input_left, set_input_right, true);
    for (const c::LogicalPlan::Ptr &plan : {c::LogicalPlan::Ptr(set_intersect), c::LogicalPlan::Ptr(set_except)}) {
        validate_native_analyzer_read_plan(connection, plan);
        validate_native_optimizer_read_plan(connection, plan, c::OptimizerReadPhase::Before);
        rejects([&] { validate_native_optimizer_read_plan(connection, plan, c::OptimizerReadPhase::After); }, "must be lowered by the original Replace Operators batch");
    }
    const auto pivot_description = c::NodeFactory<c::Pivot>::make(access, std::optional<c::Pivot::NamedList>{}, object_attribute, c::LogicalPlan::Expressions{object_attribute}, c::LogicalPlan::Expressions{object_attribute}, object_child);
    const auto unpivot_description = c::NodeFactory<c::Unpivot>::make(access, std::optional<c::Unpivot::NamedList>(c::Unpivot::NamedList{}), std::optional<c::Unpivot::Values>(c::Unpivot::Values{{object_attribute}}), std::optional<c::Unpivot::Aliases>{}, "variable", std::vector<std::string>{"value"}, object_child);
    const auto transpose_description = c::NodeFactory<c::Transpose>::make(access, c::LogicalPlan::Attributes{object_attribute});
    const auto loop_description = c::NodeFactory<c::UnionLoop>::make(access, 123, object_child, object_child);
    for (const c::LogicalPlan::Ptr &plan : {c::LogicalPlan::Ptr(pivot_description), c::LogicalPlan::Ptr(unpivot_description), c::LogicalPlan::Ptr(transpose_description), c::LogicalPlan::Ptr(loop_description)}) {
        rejects([&] { validate_native_analyzer_read_plan(connection, plan); }, "logical node family");
        rejects([&] { validate_native_optimizer_read_plan(connection, plan, c::OptimizerReadPhase::Before); }, "logical node family");
        rejects([&] { validate_native_optimizer_read_plan(connection, plan, c::OptimizerReadPhase::After); }, "logical node family");
    }
    const auto column_description = c::NodeFactory<c::QualifiedColType>::make(access, c::PlanningBorrow<const c::FieldName>{}, "new_column", c::AnnotatedType(d::LogicalType::INTEGER), true,
        std::optional<std::string>{}, c::PlanningBorrow<const c::FieldPosition>{}, std::optional<std::string>{});
    const auto resolved_column_description = c::NodeFactory<c::ResolvedFieldName>::make(access, std::vector<std::string>{}, c::StructField{"object", d::LogicalType::INTEGER, true, {}});
    const auto alter_column_description = c::NodeFactory<c::AlterColumnSpec>::make(access, resolved_column_description, std::optional<c::AnnotatedType>{}, std::optional<bool>(false),
        std::optional<std::string>{}, c::PlanningBorrow<const c::FieldPosition>{}, std::optional<std::string>{});
    const auto add_columns_description = c::NodeFactory<c::AddColumns>::make(access, object_child, std::vector<c::PlanningBorrow<const c::QualifiedColType>>{column_description});
    const auto replace_columns_description = c::NodeFactory<c::ReplaceColumns>::make(access, object_child, std::vector<c::PlanningBorrow<const c::QualifiedColType>>{column_description});
    const auto alter_columns_description = c::NodeFactory<c::AlterColumns>::make(access, object_child, std::vector<c::PlanningBorrow<const c::AlterColumnSpec>>{alter_column_description});
    const auto cluster_columns_description = c::NodeFactory<c::AlterTableClusterBy>::make(access, object_child);
    for (const c::LogicalPlan::Ptr &plan : {c::LogicalPlan::Ptr(add_columns_description), c::LogicalPlan::Ptr(replace_columns_description), c::LogicalPlan::Ptr(alter_columns_description), c::LogicalPlan::Ptr(cluster_columns_description)}) {
        rejects([&] { validate_native_analyzer_read_plan(connection, plan); }, "logical node family");
        rejects([&] { validate_native_optimizer_read_plan(connection, plan, c::OptimizerReadPhase::Before); }, "logical node family");
        rejects([&] { validate_native_optimizer_read_plan(connection, plan, c::OptimizerReadPhase::After); }, "logical node family");
    }
    if (procedure_catalog->calls || procedure_provider->calls || rdd_session->calls || hive_format->calls) throw std::runtime_error("LP admission must refuse before procedure/RDD/Hive callbacks");
    const auto merge_presence = c::NodeFactory<c::Literal>::make(access, d::Value::BOOLEAN(true));
    const auto merge_rows = c::NodeFactory<c::MergeRows>::make(access, merge_presence, merge_presence,
        c::MergeRows::Instructions{}, c::MergeRows::Instructions{}, c::MergeRows::Instructions{}, false, c::LogicalPlan::Attributes{}, one);
    rejects([&] { validate_native_analyzer_read_plan(connection, merge_rows); }, "logical node family");
    rejects([&] { validate_native_optimizer_read_plan(connection, merge_rows, c::OptimizerReadPhase::Before); }, "logical node family");
    rejects([&] { validate_native_optimizer_read_plan(connection, merge_rows, c::OptimizerReadPhase::After); }, "logical node family");

    const auto v2_partition_spec = c::NodeFactory<c::UnresolvedPartitionSpec>::make(access, c::UnresolvedPartitionSpec::Spec{{"p", "raw"}});
    const std::vector<c::LogicalPlan::Ptr> v2_partition_nodes{
        c::NodeFactory<c::ShowTablePartition>::make(access, one, v2_partition_spec),
        c::NodeFactory<c::AddPartitions>::make(access, one, c::partition_command_detail::Parts{v2_partition_spec}, true),
        c::NodeFactory<c::DropPartitions>::make(access, one, c::partition_command_detail::Parts{v2_partition_spec}, false, true),
        c::NodeFactory<c::RenamePartitions>::make(access, one, v2_partition_spec, v2_partition_spec),
        c::NodeFactory<c::TruncatePartition>::make(access, one, v2_partition_spec),
        c::NodeFactory<c::ShowPartitions>::make(access, one, std::optional<c::PartitionSpec::Ref>{v2_partition_spec})};
    for (const auto &plan : v2_partition_nodes) {
        rejects([&] { validate_native_analyzer_read_plan(connection, plan); }, "logical node family");
        rejects([&] { validate_native_optimizer_read_plan(connection, plan, c::OptimizerReadPhase::Before); }, "logical node family");
        rejects([&] { validate_native_optimizer_read_plan(connection, plan, c::OptimizerReadPhase::After); }, "logical node family");
    }

    validate_native_analyzer_read_plan(connection, one);
    validate_native_optimizer_read_plan(connection, one, c::OptimizerReadPhase::Before);
    validate_native_optimizer_read_plan(connection, one, c::OptimizerReadPhase::After);
    const auto range = c::NodeFactory<c::Range>::make(access, 0, 3, 1, std::optional<int32_t>{1});
    const auto independent_right = c::NodeFactory<c::Range>::make(access, 5, 7, 1, std::optional<int32_t>{1});
    const auto ordinary_join = c::NodeFactory<c::Join>::make(access, range, independent_right, c::NodeFactory<c::Inner>::make(access));
    validate_native_analyzer_read_plan(connection, ordinary_join);
    validate_native_optimizer_read_plan(connection, ordinary_join, c::OptimizerReadPhase::Before);
    validate_native_optimizer_read_plan(connection, ordinary_join, c::OptimizerReadPhase::After);
    for (const auto &type : std::vector<c::JoinType::Ptr>{c::NodeFactory<c::NaturalJoin>::make(access, c::NodeFactory<c::Inner>::make(access)),
            c::NodeFactory<c::UsingJoin>::make(access, c::NodeFactory<c::Inner>::make(access), std::vector<std::string>{"id"})}) {
        const auto unresolved_join = c::NodeFactory<c::Join>::make(access, range, independent_right, type);
        rejects([&] { validate_native_analyzer_read_plan(connection, unresolved_join); }, "Natural/Using");
        rejects([&] { validate_native_optimizer_read_plan(connection, unresolved_join, c::OptimizerReadPhase::Before); }, "Natural/Using");
        rejects([&] { validate_native_optimizer_read_plan(connection, unresolved_join, c::OptimizerReadPhase::After); }, "Natural/Using");
    }
    const auto independent_lateral = c::NodeFactory<c::LateralSubquery>::make(access, independent_right);
    const auto lateral_join = c::NodeFactory<c::LateralJoin>::make(access, range, independent_lateral, c::NodeFactory<c::Inner>::make(access), std::optional<c::Expression::Ptr>{});
    validate_native_analyzer_read_plan(connection, lateral_join);
    validate_native_optimizer_read_plan(connection, lateral_join, c::OptimizerReadPhase::Before);
    rejects([&] { validate_native_optimizer_read_plan(connection, lateral_join, c::OptimizerReadPhase::After); }, "unlowered LateralJoin");
    const auto wrong_capture = c::NodeFactory<c::LateralSubquery>::make(access, independent_right, c::Expression::Children{range->output()[0]});
    const auto wrong_lateral = c::NodeFactory<c::LateralJoin>::make(access, range, wrong_capture, c::NodeFactory<c::Inner>::make(access), std::optional<c::Expression::Ptr>{});
    rejects([&] { validate_native_analyzer_read_plan(connection, wrong_lateral); }, "capture metadata differs");
    rejects([&] { validate_native_optimizer_read_plan(connection, wrong_lateral, c::OptimizerReadPhase::Before); }, "capture metadata differs");
    const auto asof = c::NodeFactory<c::AsOfJoin>::make(access, range, independent_right, merge_presence, std::optional<c::Expression::Ptr>{},
        c::NodeFactory<c::Inner>::make(access), c::NodeFactory<c::Literal>::make(access, d::Value::INTEGER(0)), std::optional<c::Expression::Ptr>{});
    rejects([&] { validate_native_analyzer_read_plan(connection, asof); }, "logical node family");
    rejects([&] { validate_native_optimizer_read_plan(connection, asof, c::OptimizerReadPhase::Before); }, "logical node family");
    rejects([&] { validate_native_optimizer_read_plan(connection, asof, c::OptimizerReadPhase::After); }, "logical node family");

    const auto key = range->output()[0];
    const auto generated_output = c::NodeFactory<c::AttributeReference>::make(access, "generated", d::LogicalType::BIGINT, false);
    const auto replicate = c::NodeFactory<c::ReplicateRows>::make(access, c::Expression::Children{key, key});
    const auto replication = c::NodeFactory<c::Generate>::make(access, replicate, std::vector<int32_t>{0}, false, std::optional<std::string>{}, c::LogicalPlan::Attributes{generated_output}, range);
    rejects([&] { validate_native_analyzer_read_plan(connection, replication); }, "logical node family");
    rejects([&] { validate_native_optimizer_read_plan(connection, replication, c::OptimizerReadPhase::Before); }, "only set ReplicateRows Generate");
    validate_native_optimizer_read_plan(connection, replication, c::OptimizerReadPhase::After);
    const auto collection = c::NodeFactory<c::Literal>::make(access, d::Value(d::LogicalType::LIST(d::LogicalType::INTEGER)));
    const auto explode = c::NodeFactory<c::Explode>::make(access, collection);
    const auto explode_output = c::NodeFactory<c::AttributeReference>::make(access, "exploded", d::LogicalType::INTEGER);
    const auto generic_generate = c::NodeFactory<c::Generate>::make(access, explode, std::vector<int32_t>{}, true, std::optional<std::string>{}, c::LogicalPlan::Attributes{explode_output}, range);
    if (!generic_generate->resolved()) throw std::runtime_error("generic generator must remain a legal LP description");
    validate_native_analyzer_read_plan(connection, generic_generate);
    const auto wrong_explode_output = c::NodeFactory<c::AttributeReference>::make(access, "exploded", d::LogicalType::BIGINT);
    const auto wrong_explode = c::NodeFactory<c::Generate>::make(access, explode, std::vector<int32_t>{}, true,
        std::optional<std::string>{}, c::LogicalPlan::Attributes{wrong_explode_output}, range);
    rejects([&] { validate_native_analyzer_read_plan(connection, wrong_explode); }, "Generate output differs from its actual schema");
    rejects([&] { validate_native_optimizer_read_plan(connection, generic_generate, c::OptimizerReadPhase::Before); }, "only set ReplicateRows Generate");
    rejects([&] { validate_native_optimizer_read_plan(connection, generic_generate, c::OptimizerReadPhase::After); }, "only set ReplicateRows Generate");
    const auto sort_order = c::NodeFactory<c::SortOrder>::make(access, key, c::SortDirection::ascending());
    lemo::CatalystExpressionCompiler compiler(connection, c::AttributeSeq(range->output()));
    const auto bound_order = compiler.bind_order(sort_order);
    const auto sorted = c::NodeFactory<c::Sort>::make(access, c::SortOrder::Ordering{bound_order}, true, range);
    const auto shuffled = c::NodeFactory<c::Repartition>::make(access, 1, true, range);
    const auto hash = c::NodeFactory<c::RepartitionByExpression>::make(access, c::LogicalPlan::Expressions{key}, range, std::optional<int32_t>{2});
    for (const c::LogicalPlan::Ptr &node : {c::LogicalPlan::Ptr(sorted), c::LogicalPlan::Ptr(shuffled), c::LogicalPlan::Ptr(hash)}) {
        validate_native_analyzer_read_plan(connection, node);
        validate_native_optimizer_read_plan(connection, node, c::OptimizerReadPhase::Before);
        validate_native_optimizer_read_plan(connection, node, c::OptimizerReadPhase::After);
    }
    const auto unbound_sort = c::NodeFactory<c::Sort>::make(access, c::SortOrder::Ordering{sort_order}, true, range);
    rejects([&] { validate_native_analyzer_read_plan(connection, unbound_sort); }, "ordering binding differs");
    rejects([&] { validate_native_optimizer_read_plan(connection, unbound_sort, c::OptimizerReadPhase::Before); }, "ordering binding differs");
    rejects([&] { validate_native_optimizer_read_plan(connection, unbound_sort, c::OptimizerReadPhase::After); }, "ordering binding differs");
    const auto sampled = c::NodeFactory<c::Sample>::make(access, 0.0, 0.5, false, 17, range);
    rejects([&] { validate_native_analyzer_read_plan(connection, sampled); }, "Sample currently requires fixed scan/PF input");
    rejects([&] { validate_native_optimizer_read_plan(connection, sampled, c::OptimizerReadPhase::Before); }, "Sample currently requires fixed scan/PF input");
    rejects([&] { validate_native_optimizer_read_plan(connection, sampled, c::OptimizerReadPhase::After); }, "Sample currently requires fixed scan/PF input");
    const auto rebalanced = c::NodeFactory<c::RebalancePartitions>::make(access, c::LogicalPlan::Expressions{key}, range,
        std::optional<int32_t>{3});
    validate_native_analyzer_read_plan(connection, rebalanced);
    validate_native_optimizer_read_plan(connection, rebalanced, c::OptimizerReadPhase::Before);
    validate_native_optimizer_read_plan(connection, rebalanced, c::OptimizerReadPhase::After);
    const auto invalid_rebalance = c::NodeFactory<c::RebalancePartitions>::make(access,
        c::LogicalPlan::Expressions{bound_order}, range);
    rejects([&] { validate_native_analyzer_read_plan(connection, invalid_rebalance); },
        "Rebalance requires resolved deterministic value keys");
    for (const auto phase : {c::OptimizerReadPhase::Before, c::OptimizerReadPhase::After}) {
        rejects([&] { validate_native_optimizer_read_plan(connection, invalid_rebalance, phase); },
            "Rebalance requires resolved deterministic value keys");
    }
    const auto deduplicated = c::NodeFactory<c::Deduplicate>::make(access, c::LogicalPlan::Attributes{key}, range);
    const auto metric = c::NodeFactory<c::Alias>::make(access, c::NodeFactory<c::Literal>::make(access, d::Value::INTEGER(1)), "count");
    const auto observed = c::NodeFactory<c::CollectMetrics>::make(access, "event", c::CollectMetrics::Metrics{metric}, range, 17);
    rejects([&] { validate_native_analyzer_read_plan(connection, deduplicated); }, "logical node family");
    validate_native_analyzer_read_plan(connection, observed);
    for (const auto phase : {c::OptimizerReadPhase::Before, c::OptimizerReadPhase::After}) {
        rejects([&] { validate_native_optimizer_read_plan(connection, deduplicated, phase); }, "logical node family");
        validate_native_optimizer_read_plan(connection, observed, phase);
    }
    const auto native_rank = lemo::bind_native_ranking_window(connection, c::NodeFactory<c::RowNumber>::make(access));
    const auto group_limit = c::NodeFactory<c::WindowGroupLimit>::make(access, c::LogicalPlan::Expressions{}, c::SortOrder::Ordering{bound_order}, native_rank, 2, range);
    const auto rank_frame = c::CurrentAccess::get().cast<const c::WindowFunction>(native_rank)->frame();
    const auto rank_spec = c::NodeFactory<c::WindowSpecDefinition>::make(access, c::Expression::Children{}, c::SortOrder::Ordering{bound_order}, rank_frame);
    const auto rank_expr = c::NodeFactory<c::WindowExpression>::make(access, native_rank, rank_spec);
    const auto rank_result = c::NodeFactory<c::Alias>::make(access, rank_expr, "ranking");
    const auto window = c::NodeFactory<c::Window>::make(access, c::Window::WindowExpressions{rank_result}, c::LogicalPlan::Expressions{}, c::SortOrder::Ordering{bound_order}, group_limit);
    const auto expanded_attribute = c::NodeFactory<c::AttributeReference>::make(access, "expanded", key->data_type(), key->nullable());
    const auto expanded = c::NodeFactory<c::Expand>::make(access, c::Expand::Projections{{key}}, c::LogicalPlan::Attributes{expanded_attribute}, range);
    for (const c::LogicalPlan::Ptr &node : {c::LogicalPlan::Ptr(group_limit), c::LogicalPlan::Ptr(window), c::LogicalPlan::Ptr(expanded)}) {
        validate_native_analyzer_read_plan(connection, node);
        validate_native_optimizer_read_plan(connection, node, c::OptimizerReadPhase::Before);
        validate_native_optimizer_read_plan(connection, node, c::OptimizerReadPhase::After);
    }
    const auto invalid_group_limit = c::NodeFactory<c::WindowGroupLimit>::make(access, c::LogicalPlan::Expressions{}, c::SortOrder::Ordering{bound_order},
        c::NodeFactory<c::Literal>::make(access, d::Value::INTEGER(1)), 2, range);
    rejects([&] { validate_native_analyzer_read_plan(connection, invalid_group_limit); }, "positive ordered bound ranking");
    rejects([&] { validate_native_optimizer_read_plan(connection, invalid_group_limit, c::OptimizerReadPhase::Before); }, "positive ordered bound ranking");
    rejects([&] { validate_native_optimizer_read_plan(connection, invalid_group_limit, c::OptimizerReadPhase::After); }, "positive ordered bound ranking");
    const auto filter = c::NodeFactory<c::Filter>::make(access, c::NodeFactory<c::Literal>::make(access, d::Value::BOOLEAN(true)), range);
    validate_native_analyzer_read_plan(connection, filter);
    validate_native_optimizer_read_plan(connection, filter, c::OptimizerReadPhase::Before);
    validate_native_optimizer_read_plan(connection, filter, c::OptimizerReadPhase::After);
    const auto invalid_filter = c::NodeFactory<c::Filter>::make(access, c::NodeFactory<c::Literal>::make(access, d::Value::INTEGER(1)), range);
    bool invalid_filter_rejected = false;
    try {
        validate_native_analyzer_read_plan(connection, invalid_filter);
    } catch (const c::AnalysisException &error) {
        if (error.condition != "DATATYPE_MISMATCH.FILTER_NOT_BOOLEAN" || error.sql_state != "42K09")
            throw;
        invalid_filter_rejected = true;
    }
    if (!invalid_filter_rejected) throw std::runtime_error("Analyzer accepted a non-Boolean Filter");
    rejects([&] { validate_native_optimizer_read_plan(connection, invalid_filter, c::OptimizerReadPhase::Before); }, "BOOLEAN condition");
    rejects([&] { validate_native_optimizer_read_plan(connection, invalid_filter, c::OptimizerReadPhase::After); }, "BOOLEAN condition");
    const auto alias = c::NodeFactory<c::SubqueryAlias>::make(access, "alias", range);
    validate_native_analyzer_read_plan(connection, alias);
    validate_native_optimizer_read_plan(connection, alias, c::OptimizerReadPhase::Before);
    rejects([&] { validate_native_optimizer_read_plan(connection, alias, c::OptimizerReadPhase::After); }, "SubqueryAlias after FinishAnalysis");
    const auto count = c::NodeFactory<c::Literal>::make(access, d::Value::INTEGER(1));
    const auto global = c::NodeFactory<c::GlobalLimit>::make(access, count, range);
    const auto local = c::NodeFactory<c::LocalLimit>::make(access, count, range);
    const auto offset = c::NodeFactory<c::Offset>::make(access, count, range);
    for (const c::LogicalPlan::Ptr &slice : {c::LogicalPlan::Ptr(global), c::LogicalPlan::Ptr(local), c::LogicalPlan::Ptr(offset)}) {
        validate_native_analyzer_read_plan(connection, slice);
        validate_native_optimizer_read_plan(connection, slice, c::OptimizerReadPhase::Before);
        validate_native_optimizer_read_plan(connection, slice, c::OptimizerReadPhase::After);
    }
    const auto tail = c::NodeFactory<c::Tail>::make(access, count, range);
    rejects([&] { validate_native_analyzer_read_plan(connection, tail); }, "logical node family");
    rejects([&] { validate_native_optimizer_read_plan(connection, tail, c::OptimizerReadPhase::Before); }, "logical node family");
    rejects([&] { validate_native_optimizer_read_plan(connection, tail, c::OptimizerReadPhase::After); }, "logical node family");
    const auto attr = c::NodeFactory<c::AttributeReference>::make(access, "domain", d::LogicalType::INTEGER, false);
    const auto domain = c::NodeFactory<c::DomainJoin>::make(access, c::LogicalPlan::Attributes{attr}, range);
    rejects([&] { validate_native_analyzer_read_plan(connection, domain); }, "logical node family");
    rejects([&] { validate_native_optimizer_read_plan(connection, domain, c::OptimizerReadPhase::Before); }, "recursive Subquery optimizer boundary");
    rejects([&] { validate_native_optimizer_read_plan(connection, domain, c::OptimizerReadPhase::After); }, "recursive Subquery optimizer boundary");
    const auto domain_boundary = c::NodeFactory<c::Subquery>::make(access, domain, false);
    validate_native_optimizer_read_plan(connection, domain_boundary, c::OptimizerReadPhase::Before);
    validate_native_optimizer_read_plan(connection, domain_boundary, c::OptimizerReadPhase::After);
    const auto distinct = c::NodeFactory<c::Distinct>::make(access, range);
    validate_native_analyzer_read_plan(connection, distinct);
    validate_native_optimizer_read_plan(connection, distinct, c::OptimizerReadPhase::Before);
    rejects([&] { validate_native_optimizer_read_plan(connection, distinct, c::OptimizerReadPhase::After); }, "DISTINCT must be lowered");
    const auto subquery = c::NodeFactory<c::Subquery>::make(access, range, false);
    rejects([&] { validate_native_analyzer_read_plan(connection, subquery); }, "logical node family");
    validate_native_optimizer_read_plan(connection, subquery, c::OptimizerReadPhase::Before);
    validate_native_optimizer_read_plan(connection, subquery, c::OptimizerReadPhase::After);
    const auto answer = c::NodeFactory<c::ReturnAnswer>::make(access, range);
    rejects([&] { validate_native_analyzer_read_plan(connection, answer); }, "logical node family");
    rejects([&] { validate_native_optimizer_read_plan(connection, answer, c::OptimizerReadPhase::Before); }, "logical node family");
    rejects([&] { validate_native_optimizer_read_plan(connection, answer, c::OptimizerReadPhase::After); }, "logical node family");
}

} // namespace

static int run_contract() {
    try {
        const auto conf = lemo::test::initialize_planner_conf();
        d::DuckDB database(nullptr);
        d::Connection connection(database);
        lemo::initialize_builtin_identities(connection);
        execution::PlanningHeapHost host;
        host.invoke([&](execution::PlanningOwnerAccess &) {
            try { refuse_descriptions_without_consumers(connection); }
            catch (const std::exception &error) {
                throw std::runtime_error(std::string("description rejection: ") + error.what());
            }
            try { validate_supported_description_boundaries(connection); }
            catch (const std::exception &error) {
                throw std::runtime_error(std::string("supported description boundary: ") + error.what());
            }
        });
        host.close();
        std::cout << "LP description admission passed\n";
        return 0;
    } catch (const std::exception &error) {
        ADD_FAILURE() << error.what() << '\n';
        return 1;
    }
    return 0;
}

TEST(CatalystLogicalDescriptions, LogicalDescriptorsAndOwnerLifetime) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
