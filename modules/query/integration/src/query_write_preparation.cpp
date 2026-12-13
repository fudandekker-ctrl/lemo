#include "lemo/cli/query_write_preparation.hpp"
#include "lemo/cli/query_preparation.hpp"
#include "lemo/cli/metadata_execution.hpp"
#include "lemo/catalog/catalog_client.hpp"
#include "lemo/catalog/metadata_client.hpp"
#include "lemo/common/environment.hpp"
#include "lemo/common/wire_namespace.hpp"
#include "lemo/plan/statement.hpp"
#include "lemo/query/query_error.hpp"
#include "lemo/query/write_execution.hpp"
#include "lemo/query/native_job.hpp"
#include "lemo/plan/statement.hpp"
#include "lemo/compilation/table_output.hpp"
#include "lemo/native_planning/runtime.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/table/internal.hpp"
#include "lemo/transaction/internal.hpp"
#include "lemo/storage/immutable_file.hpp"
#include "lemo/transport/client.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/connection.hpp>
#include <duckdb/main/relation.hpp>
#include <duckdb/planner/binder.hpp>
#include <transport.pb.h>
#include <algorithm>
#include <stdexcept>
#include <string_view>
#include <utility>

namespace lemo {
namespace {
void require(bool ok, const std::string &message) {
    if (!ok) throw std::invalid_argument(message);
}
void bind_empty_table_write_input(ExecutionPlan &plan, NativePlanningRuntime &runtime) {
    if (plan.stages.size() != 1 || plan.result_port != 0) return;
    auto &stage = plan.stages.front();
    if (stage.id != plan.result_stage || !stage.native_fragment || stage.tasks.size() != 1 ||
        !stage.exchanges.empty() || !stage.native_variants.empty()) return;
    auto &task = stage.tasks.front();
    const auto &fragment = *stage.native_fragment;
    if (!task.inputs.empty() || !task.input_ports.empty() || is_native_region(fragment) ||
        !fragment.sources.empty() || native_task_protocol(fragment) != 83) return;

    duckdb::Connection connection(runtime.database());
    auto original = restore_native_task_plan(connection, fragment);
    auto *root = original.root.get();
    using Operator = duckdb::LogicalOperatorType;
    while ((root->type == Operator::LOGICAL_PROJECTION || root->type == Operator::LOGICAL_FILTER) &&
           root->children.size() == 1)
        root = root->children.front().get();
    require(root->type == Operator::LOGICAL_EMPTY_RESULT && root->children.empty(),
        "source-free table write requires a proven empty result");

    // Bind an ordinary typed input whose Task has an explicit empty read.
    // The existing table writer still closes and seals a real zero-row Attempt.
    NativeTaskSource source{1, "__native_empty_table_write_input", fragment.output_schema};
    register_native_fragment_source(connection, native_source_definition(source));
    auto input = connection.TableFunction(native_source_function(source.port))->GetQueryNode();
    NativeLogicalPlan proxy;
    connection.context->RunFunctionInTransaction([&] {
        auto binder = duckdb::Binder::CreateBinder(*connection.context);
        auto bound = binder->Bind(*input);
        proxy.root = std::move(bound.plan);
        proxy.root->ResolveOperatorTypes();
        proxy.types = proxy.root->types;
        proxy.names = std::move(bound.names);
    });
    auto checked = finalize_native_task_fragment(serialize_native_fragment(connection, proxy),
        {source}, fragment.output_schema);
    stage.native_fragment = checked->fragment();
    stage.checked_computations = {std::move(checked)};
    PlanInput empty;
    empty.empty = true;
    task.inputs.push_back(std::move(empty));
    task.input_ports.push_back({source.port, {0}, PartitionReadKind::Source, 0});
}

void bind_table_write_output_impl(CompiledQuery &query, TableOutput output,
                                 NativePlanningRuntime *empty_write_runtime) {
    require(output.port == query.result_port,"table writer port differs from compiled result");
    if (query.native_job) {
        require(query.native_job->action == NativeJobCompilation::Action::Result &&
            execution_plan_matches_validation(query,query.native_job->definition),
            "table write requires its original validated native compilation");
        require(!query.result_action_factory && !query.preparation && !query.native_job->make_result_observer,
            "table write cannot replace an existing query-result action");
    }
    auto candidate = query;
    if (empty_write_runtime) bind_empty_table_write_input(candidate, *empty_write_runtime);
    plan_table_output(candidate,output.schema,output.count_matched_rows);
    auto stage = std::find_if(candidate.stages.begin(),candidate.stages.end(),
        [&](const auto &value) { return value.id == candidate.result_stage; });
    output.port = candidate.result_port;
    stage->table_output = std::move(output);
    PlanValidationReuse reuse;
    validate_plan_reusing(candidate,query.validation,candidate.validation,reuse);
    if (candidate.native_job) {
        auto job = std::make_shared<NativeJobCompilation>(*candidate.native_job);
        job->action = NativeJobCompilation::Action::TableWrite;
        job->definition = candidate.validation;
        candidate.native_job = std::move(job);
    }
    // Table execution has always used its static plan. Read-result AQE/action
    // owners cannot replace the writer's fixed output or publication contract.
    candidate.adaptive.reset();
    candidate.preparation = {};
    query = std::move(candidate);
}
} // namespace

void bind_table_write_output(CompiledQuery &query, TableOutput output) {
    bind_table_write_output_impl(query, std::move(output), nullptr);
}

QueryWritePreparer::QueryWritePreparer(ScopedQueryCompiler lower_with_scope,
    std::shared_ptr<NativePlanningRuntime> planning_runtime, Authorize authorize,
    std::set<std::string> internal_tables, std::map<std::string, std::string> catalog_tables,
    std::optional<Endpoint> catalog_endpoint, std::filesystem::path internal_warehouse,
    std::shared_ptr<InternalTransactionCleanup> transaction_cleanup, bool iceberg_metadata,
    std::filesystem::path metadata_writes, Target internal_target)
    : prepare_([lower_with_scope=std::move(lower_with_scope),
            planning_runtime=std::move(planning_runtime),authorize=std::move(authorize),
            internal_tables=std::move(internal_tables),catalog_tables=std::move(catalog_tables),
            catalog_endpoint=std::move(catalog_endpoint),internal_warehouse=std::move(internal_warehouse),
            transaction_cleanup=std::move(transaction_cleanup),iceberg_metadata,metadata_writes=std::move(metadata_writes),
            internal_target=std::move(internal_target)]
            (const StatementPlan &statement,uint32_t partitions,const std::string &principal,
             const std::string &operation,bool pg_receipt,const PlanningCheck &check_cancelled,PlanningJobExecutor &jobs) {
                check_cancelled();authorize(principal);lemo::validate_statement(statement);
                const auto &target=*statement.insert_target;
                if (!iceberg_metadata && (pg_receipt || statement.cow_delete || !statement.rewrite_files.empty()))
                    throw lemo::ClusterQueryError("0A000", "client write operation requires managed Iceberg");
                if(!iceberg_metadata && (!statement.overwrite_partitions.empty() || statement.overwrite_scope))
                    throw lemo::ClusterQueryError("0A000","partition overwrite requires a managed Iceberg table");
                if(!iceberg_metadata && !internal_tables.count(target.source_name))throw lemo::ClusterQueryError("0A000","INSERT target is not a registered internal table");
                if (iceberg_metadata) {
                    lemo::MetadataClient client(*catalog_endpoint);
                    if (pg_receipt) {
                        lemo::wire::WriteReceiptResponse receipt;
                        require(receipt.ParseFromString(client.lookup_write_receipt(operation)),
                            "invalid metadata write receipt response");
                        if (receipt.state() != "unknown")
                            throw lemo::ClusterQueryError("23505", "write operation already registered");
                    }
                    const auto table = internal_target(target.source_name);
                    const auto target_write = lemo::prepare_managed_iceberg_target(
                        client, table, statement, *planning_runtime, operation, pg_receipt, check_cancelled);
                    check_cancelled();
                    auto plan = lower_with_scope(statement.query, statement.rewrite_files.empty() ? partitions : 1,
                        principal, check_cancelled, target_write.delete_equality, statement.rewrite_files,false,&jobs,true);
                    const auto lifecycle=plan.lifecycle;
                    try {
                    TableOutput output{plan.result_port,target_write.schema};
                    output.count_matched_rows=statement.cow_update;
                    output.destination=target_write.location + "/data/" + operation;
                    const auto &partition_fields = target_write.partition_spec.fields;
                    if (!partition_fields.empty()) {
                        const auto &field = partition_fields.front();
                        output.partition_spec = IcebergWritePartitionSpec{
                            static_cast<uint32_t>(target_write.partition_spec.spec_id),
                            static_cast<uint32_t>(field.source_id), static_cast<uint32_t>(field.field_id),
                            field.name, field.transform};
                        for (size_t i = 1; i < partition_fields.size(); ++i) {
                            const auto &extra = partition_fields[i];
                            output.partition_spec->additional_fields.push_back({
                                static_cast<uint32_t>(extra.source_id), static_cast<uint32_t>(extra.field_id),
                                extra.name, extra.transform});
                        }
                    }
                    const auto *table_write_backend = lemo::get_environment("LEMO_STORAGE_HDFS_TABLE_WRITE_BACKEND");
                    const bool native_table_write = table_write_backend &&
                        std::string_view(table_write_backend) == "native";
                    if ((output.partition_source() || native_table_write) && target_write.location.rfind("hdfs://", 0) == 0)
                        output.upload_registry = catalog_endpoint->str();
                    const bool explicit_overwrite = statement.overwrite_scope || !statement.overwrite_partitions.empty();
                    const bool append = !statement.cow_delete && !statement.cow_update &&
                        statement.rewrite_files.empty();
                    bind_table_write_output_impl(plan, std::move(output),
                        (explicit_overwrite || append) ? planning_runtime.get() : nullptr);
                    check_cancelled();
                    return lemo::make_cluster_metadata_write(
                        std::move(plan), *catalog_endpoint, metadata_writes, operation, target_write.make_write);
                    } catch(...) {if(lifecycle)try {lifecycle->finish(false);}catch(...) {}throw;}
                }
                lemo::CatalogClient catalog(*catalog_endpoint);
                check_cancelled();
                const auto base=catalog.load(catalog_tables.at(target.source_name),target.snapshot->catalog_revision);
                require(base.table_id==target.snapshot->table_id && base.metadata_uri==target.snapshot->metadata_uri &&
                        base.schema==target.source_schema && base.revision==target.snapshot->snapshot_id,"fixed INSERT target changed");
                check_cancelled();
                lemo::InternalTableFormat{}.plan(base,lemo::LocalFileIO{});
                check_cancelled();
                auto plan=lower_with_scope(statement.query,partitions,principal,check_cancelled,{}, {},false,&jobs,true);
                check_cancelled();
                bind_table_write_output_impl(plan, TableOutput{plan.result_port,base.schema}, planning_runtime.get());
                return lemo::PreparedClusterWrite{std::move(plan),
                    [base,operation,catalog_endpoint,internal_warehouse,transaction_cleanup](const std::vector<lemo::ResultManifest> &selected,const std::string &query) {
                        lemo::CatalogClient client(*catalog_endpoint);lemo::InternalTransaction tx(client,internal_warehouse);
                        lemo::InternalWrite write{operation,query,lemo::InternalWriteMode::Append,base,{}};
                        uint64_t rows=0;
                        for(const auto &m:selected){
                            require(m.outputs.size()==1,"internal INSERT requires one terminal file per Task");const auto &f=m.outputs.front();
                            require(f.rows<=UINT64_MAX-rows,"INSERT row count overflow");rows+=f.rows;
                            const auto digest=lemo::fingerprint_local_file(f.path);require(digest.bytes==f.bytes,"INSERT output changed");
                            write.selected.push_back({m.identity,{f.path.string(),f.rows,digest}});
                        }
                        try {
                            tx.prepare_for_commit(write);
                            lemo::CatalogSnapshot committed;
                            try {committed=tx.commit(operation);}
                            catch(const lemo::NetworkError &){committed=tx.commit(operation);}
                            return lemo::WriteResult{operation,committed.table_id,committed.metadata_uri,rows,committed.revision};
                        } catch(const lemo::CatalogConflict &e){transaction_cleanup->wake();throw lemo::ClusterQueryError("40001",std::string(e.what())+"; operation="+operation);}
                        catch(const std::exception &e){transaction_cleanup->wake();throw lemo::ClusterQueryError("08007",std::string("internal INSERT not confirmed; operation=")+operation+"; "+e.what());}
                    }};
            }) {}
PreparedClusterWrite QueryWritePreparer::operator()(const StatementPlan &statement, uint32_t partitions,
    const std::string &principal, const std::string &operation, bool pg_receipt, const PlanningCheck &check,
    PlanningJobExecutor &jobs) const {
    return prepare_(statement, partitions, principal, operation, pg_receipt, check, jobs);
}
QuerySchemaControl::QuerySchemaControl(QueryWritePreparer::Authorize authorize,
    QueryWritePreparer::Target internal_target, ManagedTarget managed_target,
    std::optional<Endpoint> catalog_endpoint, bool iceberg_metadata)
    : control_([authorize=std::move(authorize),internal_target=std::move(internal_target),
            managed_target=std::move(managed_target),catalog_endpoint=std::move(catalog_endpoint),iceberg_metadata]
            (const std::string &bytes) {
                lemo::wire::SchemaControlRequest request;require(request.ParseFromString(bytes),"invalid DDL request");authorize(request.principal());
                if(!iceberg_metadata || !catalog_endpoint)throw lemo::ClusterQueryError("0A000","DDL requires Iceberg metadata service");
                const bool drop_recovery=request.drop_table() && (request.action()=="recover" || request.action()=="ack");
                if(request.action()!="list" && !drop_recovery) {
                    if(request.has_create() && !managed_target(request.source()))
                        throw lemo::ClusterQueryError("0A000","CREATE requires a configured managed namespace");
                    auto table=internal_target(request.source());
                    request.mutable_table()->set_catalog(table.catalog);request.mutable_table()->set_ns(table.ns);request.mutable_table()->set_name(table.name);
                }
                try {
                    auto bytes=lemo::MetadataClient(*catalog_endpoint).schema_control(request.SerializeAsString());
                    lemo::wire::SchemaControlResponse response;require(response.ParseFromString(bytes),"invalid metadata DDL response");
                    for(const auto &item:response.items()) {
                        if(request.action()=="list" || (item.has_drop() && drop_recovery))continue;
                        auto table=internal_target(item.source());const auto &fixed=item.base().table();
                        if(table.catalog!=fixed.catalog() || table.ns!=fixed.ns() || table.name!=fixed.name())throw lemo::ClusterQueryError("40001","DDL source target changed");
                    }
                    return bytes;
                }catch(const lemo::MetadataError &error) {
                    const auto state=error.code==lemo::MetadataErrorCode::Conflict?"40001":error.code==lemo::MetadataErrorCode::Unsupported?"0A000":error.code==lemo::MetadataErrorCode::Validation?"22023":"08007";
                    throw lemo::ClusterQueryError(state,std::string(error.what())+"; operation="+request.operation());
                }
            }) {}
std::string QuerySchemaControl::operator()(const std::string &bytes) const { return control_(bytes); }
QueryWriteReceiptLookup::QueryWriteReceiptLookup(QueryWritePreparer::Authorize authorize,
    std::optional<Endpoint> catalog_endpoint, bool iceberg_metadata)
    : lookup_([authorize=std::move(authorize),catalog_endpoint=std::move(catalog_endpoint),iceberg_metadata]
            (const std::string &operation,const std::string &principal,const PlanningCheck &check) {
                if(check)check();
                authorize(principal);
                if (!iceberg_metadata || !catalog_endpoint)
                    throw lemo::ClusterQueryError("0A000", "write receipt lookup requires managed Iceberg");
                if(check)check();
                auto result=lemo::MetadataClient(*catalog_endpoint).lookup_write_receipt(operation,check);
                if(check)check();
                return result;
            }) {}
std::string QueryWriteReceiptLookup::operator()(const std::string &operation, const std::string &principal, const PlanningCheck &check) const {
    return lookup_(operation, principal,check);
}
} // namespace lemo
