// Spark 4.0.1, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#include "lemo/execution/datasources/v2/write_preparation.hpp"
#include "lemo/execution/datasources/file_write_support.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include "lemo/execution/datasources/v2/data_source_v2_strategy.hpp"
#include "lemo/catalyst/plans/logical/v2_write_commands.hpp"
#include "lemo/catalyst/plans/logical/data_source_relation.hpp"
#include "lemo/catalyst/catalog/supports_write.hpp"
#include "lemo/catalyst/connector/write/delta_write_builder.hpp"
#include "lemo/catalyst/connector/write/row_level_operation_table.hpp"
#include "lemo/catalyst/planning/group_based_row_level_operation.hpp"
#include "lemo/catalyst/connector/write/supports_overwrite_v2.hpp"
#include "lemo/catalyst/connector/write/supports_dynamic_overwrite.hpp"
#include "lemo/catalyst/catalog/catalog_errors.hpp"
#include "lemo/configuration/spark_exception.hpp"
#include <duckdb/common/types/uuid.hpp>
namespace lemo::execution::datasources::v2 {
namespace c = catalyst;
namespace v2 = catalyst::connector;
namespace {
using Options = std::map<std::string, std::string>;
Options merge_options(const Options &command, const Options &source) {
    if (command != source && !command.empty() && !source.empty())
        throw std::logic_error("WritePreparation mergeOptions assertion: command/source options differ");
    Options result = command;
    for (const auto &entry : source) result.insert_or_assign(entry.first, entry.second);
    return result;
}
v2::WriteBuilder::Ptr new_write_builder(PlanningBorrow<const c::Table> table, Options options,
        c::PlanSchema row_schema, std::optional<c::PlanSchema> metadata_schema = {},
        std::optional<c::PlanSchema> row_id_schema = {}, bool target_scan_eliminated = false) {
    auto access = c::CurrentAccess::get();
    const auto query_id = duckdb::UUID::ToString(duckdb::UUID::GenerateRandomUUID());
    auto info = c::NodeFactory<v2::LogicalWriteInfoImpl>::make(access, query_id, std::move(row_schema),
        c::CaseInsensitiveStringMap(std::move(options)), std::move(row_id_schema), std::move(metadata_schema));
    auto writable = access.cast<const c::SupportsWrite>(table);
    if (!writable) throw std::logic_error("Table does not implement SupportsWrite: " + table->name());
    const auto row_level = target_scan_eliminated ? access.cast<const v2::RowLevelOperationTable>(table) :
        PlanningBorrow<const v2::RowLevelOperationTable>{};
    auto builder = row_level ? row_level->operation()->new_write_builder_without_target_scan(info) :
        writable->new_write_builder(info);
    if (!builder) throw std::logic_error("SupportsWrite.newWriteBuilder returned null");
    return builder;
}
v2::Write::Ptr build(v2::WriteBuilder::Ptr builder) {
    if (!builder) throw std::logic_error("write builder configuration returned null");
    auto write = builder->build();
    if (!write) throw std::logic_error("WriteBuilder.build returned null");
    return write;
}
}
WritePreparation::Ptr WritePreparation::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null WritePreparation input");
    const auto configuration = conf();
    if (!configuration) throw UnsupportedQueryExecutionPath("write preparation requires actual SQLConf");
    const auto prepared = ::lemo::execution::datasources::prepare_file_writes(plan, configuration->planned_write_enabled());
    return prepared->transform_down([this](const Ptr &node) -> std::optional<Ptr> {
        auto access = c::CurrentAccess::get();
        if (auto append = access.cast<const c::AppendData>(node)) {
            auto relation = access.cast<const c::DataSourceRelation>(append->table());
            if (!relation || append->write()) return {};
            auto options = merge_options(append->write_options(), relation->options().as_case_sensitive_map());
            auto builder = new_write_builder(relation->table(), std::move(options), append->query()->schema());
            auto write = build(builder);
            auto query = DistributionAndOrderingUtils::prepare_query(write, append->query(), relation->fun_catalog(), resolution());
            return append->with_write_and_query(write, query);
        }
        if (auto overwrite = access.cast<const c::OverwriteByExpression>(node)) {
            auto relation = access.cast<const c::DataSourceRelation>(overwrite->table());
            if (!relation || overwrite->write()) return {};
            v2::SupportsOverwriteV2::Predicates predicates;
            for (auto expression : split_conjunctive_predicates(overwrite->delete_expr())) {
                auto predicate = DataSourceV2Strategy::translate_filter_v2(expression);
                if (!predicate) throw c::AnalysisException("_LEGACY_ERROR_TEMP_1109", "", {{"f", expression->sql()}},
                    expression->origin(), "Cannot translate expression to source filter: " + expression->sql());
                predicates.push_back(predicate);
            }
            auto options = merge_options(overwrite->write_options(), relation->options().as_case_sensitive_map());
            auto builder = new_write_builder(relation->table(), std::move(options), overwrite->query()->schema());
            v2::Write::Ptr write;
            auto truncate = access.cast<const v2::SupportsTruncate>(builder);
            if (truncate && predicates.size() == 1 && predicates.front()->name() == "ALWAYS_TRUE") {
                write = build(truncate->truncate());
            } else if (auto filtered = access.cast<const v2::SupportsOverwriteV2>(builder);
                    filtered && filtered->can_overwrite(predicates)) {
                write = build(filtered->overwrite(predicates));
            } else {
                throw SparkException("_LEGACY_ERROR_TEMP_2245: overwrite by unsupported expression: " + relation->table()->name());
            }
            auto query = DistributionAndOrderingUtils::prepare_query(write, overwrite->query(), relation->fun_catalog(), resolution());
            return overwrite->with_write_and_query(write, query);
        }
        if (auto dynamic = access.cast<const c::OverwritePartitionsDynamic>(node)) {
            auto relation = access.cast<const c::DataSourceRelation>(dynamic->table());
            if (!relation || dynamic->write()) return {};
            auto options = merge_options(dynamic->write_options(), relation->options().as_case_sensitive_map());
            auto builder = new_write_builder(relation->table(), std::move(options), dynamic->query()->schema());
            auto capability = access.cast<const v2::SupportsDynamicOverwrite>(builder);
            if (!capability) throw SparkException("_LEGACY_ERROR_TEMP_2246: dynamic partition overwrite unsupported: " + relation->table()->name());
            auto write = build(capability->overwrite_dynamic_partitions());
            auto query = DistributionAndOrderingUtils::prepare_query(write, dynamic->query(), relation->fun_catalog(), resolution());
            return dynamic->with_write_and_query(write, query);
        }
        if (auto replace = access.cast<const c::ReplaceData>(node)) {
            auto relation = access.cast<const c::DataSourceRelation>(replace->table());
            if (!relation || replace->write()) return {};
            auto options = merge_options({}, relation->options().as_case_sensitive_map());
            const bool target_scan_eliminated = access.cast<const v2::RowLevelOperationTable>(relation->table()) &&
                !c::GroupBasedRowLevelOperation::unapply(node);
            auto builder = new_write_builder(relation->table(), std::move(options), replace->row_projection_schema(),
                replace->metadata_projection_schema(), {}, target_scan_eliminated);
            auto write = build(builder);
            auto query = DistributionAndOrderingUtils::prepare_query(write, replace->query(), relation->fun_catalog(), resolution());
            return replace->with_write_and_query(write, query);
        }
        if (auto delta = access.cast<const c::WriteDelta>(node)) {
            auto relation = access.cast<const c::DataSourceRelation>(delta->table());
            if (!relation || delta->write()) return {};
            auto options = merge_options({}, relation->options().as_case_sensitive_map());
            auto row_schema = delta->row_projection_schema().value_or(c::PlanSchema{});
            auto builder = new_write_builder(relation->table(), std::move(options), std::move(row_schema),
                delta->metadata_projection_schema(), delta->row_id_projection_schema());
            auto delta_builder = access.cast<const v2::DeltaWriteBuilder>(builder);
            if (!delta_builder) throw std::logic_error("WritePreparation assertion: write builder must be DeltaWriteBuilder");
            auto write = delta_builder->build_delta();
            if (!write) throw std::logic_error("DeltaWriteBuilder.build returned null");
            auto query = DistributionAndOrderingUtils::prepare_query(write, delta->query(), relation->fun_catalog(), resolution());
            return delta->with_write_and_query(write, query);
        }
        return {};
    });
}
} // namespace lemo::execution::datasources::v2
