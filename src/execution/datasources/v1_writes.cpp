// Licensed under the Apache License, Version 2.0.
// V1Writes.scala, Spark 4.0.1, 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/datasources/v1_writes.hpp"
#include "lemo/execution/datasources/write_files.hpp"
#include "lemo/catalyst/expressions/attribute_map.hpp"
#include "lemo/catalyst/expressions/attribute_set.hpp"
#include "lemo/catalyst/expressions/string_expressions.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <algorithm>

namespace lemo::execution::datasources {
namespace c = catalyst;
namespace {
c::AttributeMap<c::AttributePtr> output_mapping(const c::LogicalPlan::Attributes &before,
        const c::LogicalPlan::Attributes &after) {
    if (before.size() != after.size()) throw std::logic_error("V1Writes changed the write query output width");
    c::AttributeMap<c::AttributePtr>::Entries entries;
    for (size_t i = 0; i < before.size(); ++i) entries.emplace_back(before[i], after[i]);
    return c::AttributeMap<c::AttributePtr>(std::move(entries));
}
c::AttributeSet attribute_set(const c::LogicalPlan::Attributes &attributes) {
    return c::AttributeSet::from_expressions(c::Expression::Children(attributes.begin(), attributes.end()));
}
c::AttributePtr column_named(const c::LogicalPlan::Attributes &columns, const std::string &name) {
    // Source find(_.name == c).get is exact/case-sensitive and keeps the first
    // occurrence; no resolver-based guessing or numeric-ID rebinding belongs here.
    const auto found = std::find_if(columns.begin(), columns.end(), [&](const auto &column) { return column->name() == name; });
    if (found == columns.end()) throw std::invalid_argument("V1 bucket column is absent from actual data output: " + name);
    return *found;
}
} // namespace

c::Expression::Ptr V1BucketExpressionFactory::hive_bucket_id(const Attributes &, int32_t) const {
    throw UnsupportedQueryExecutionPath("source HiveHash/BitwiseAnd/Pmod bucket expression factory unavailable");
}
c::Expression::Ptr V1BucketExpressionFactory::spark_bucket_id(PlanningBorrow<const c::HashPartitioning> partitioning) const {
    if (!partitioning) throw std::invalid_argument("Spark bucket expression requires its actual HashPartitioning");
    return partitioning->partition_id_expression();
}
WriterBucketSpec::GCArgs WriterBucketSpec::prepare(PlanningOwnerAccess &access,
        c::Expression::Ptr expression, bool hive) {
    if (!expression || expression->data_type() != duckdb::LogicalType::INTEGER)
        throw std::invalid_argument("writer bucket expression requires the actual source INTEGER bucket ID");
    return {access.member(expression), hive};
}
std::string WriterBucketSpec::file_name_prefix(int32_t bucket_id) const {
    if (!hive_) return {};
    const auto text = std::to_string(bucket_id);
    // JVM %05d keeps the sign before zero padding and never truncates values.
    const size_t width = 5;
    if (text.size() >= width) return text + "_0_";
    if (bucket_id < 0) return "-" + std::string(width - text.size(), '0') + text.substr(1) + "_0_";
    return std::string(width - text.size(), '0') + text + "_0_";
}
WriterBucketSpec::Ptr V1WritesUtils::get_writer_bucket_spec(const std::optional<c::BucketSpec> &spec,
        const Attributes &data_columns, const WriteOptions &options, V1BucketExpressionFactory::Ptr factory) {
    if (!spec) return {};
    Attributes columns;
    for (const auto &name : spec->bucket_column_names) columns.push_back(column_named(data_columns, name));
    // BucketingUtils.optionForHiveCompatibleBucketWrite: source option lookup
    // and its "true" value are case-sensitive, unlike storage option maps.
    const auto option = options.find("__hive_compatible_bucketed_table_insertion__");
    const bool hive = option != options.end() && option->second == "true";
    if (!factory) throw UnsupportedQueryExecutionPath(hive ?
        "actual source Hive bucket expression factory unavailable" : "actual source Spark bucket expression factory unavailable");
    auto access = c::CurrentAccess::get();
    c::Expression::Ptr expression;
    if (hive) {
        expression = factory->hive_bucket_id(columns, spec->num_buckets);
    } else {
        const auto partitioning = c::NodeFactory<c::HashPartitioning>::make(access,
            Expressions(columns.begin(), columns.end()), spec->num_buckets);
        expression = factory->spark_bucket_id(partitioning);
    }
    return c::NodeFactory<WriterBucketSpec>::make(access, expression, hive);
}
V1WritesUtils::Attributes V1WritesUtils::get_bucket_sort_columns(const std::optional<c::BucketSpec> &spec,
        const Attributes &data_columns) {
    Attributes columns;
    if (spec) for (const auto &name : spec->sort_column_names) columns.push_back(column_named(data_columns, name));
    return columns;
}
c::SortOrder::Ordering V1WritesUtils::get_sort_order(const Attributes &output,
        const Attributes &partitions, const std::optional<c::BucketSpec> &spec, const WriteOptions &options,
        int32_t num_static, V1BucketExpressionFactory::Ptr factory) {
    if (num_static > 0 && size_t(num_static) > partitions.size())
        throw std::invalid_argument("static partition prefix exceeds actual partition columns");
    const auto partition_set = attribute_set(partitions);
    Attributes data;
    for (const auto &attribute : output) if (!partition_set.contains(*attribute)) data.push_back(attribute);
    // Keep source evaluation order: bucket expression and sort-column lookup
    // happen before the concurrent-writer branch can suppress logical sorting.
    const auto writer_bucket = get_writer_bucket_spec(spec, data, options, factory);
    const auto sort_columns = get_bucket_sort_columns(spec, data);
    const auto conf = sql::internal::SQLConf::get();
    if (!conf) throw UnsupportedQueryExecutionPath("V1 write ordering requires actual SQLConf");
    if (conf->max_concurrent_output_file_writers() > 0 && sort_columns.empty()) return {};
    Expressions keys;
    const auto dynamic_begin = num_static > 0 ? size_t(num_static) : size_t(0);
    keys.insert(keys.end(), partitions.begin() + dynamic_begin, partitions.end());
    if (writer_bucket) keys.push_back(writer_bucket->bucket_id_expression());
    keys.insert(keys.end(), sort_columns.begin(), sort_columns.end());
    auto access = c::CurrentAccess::get();
    c::SortOrder::Ordering result;
    for (const auto &key : keys) result.push_back(c::NodeFactory<c::SortOrder>::make(access, key, c::SortDirection::ascending()));
    return result;
}
V1WritesUtils::NamedList V1WritesUtils::convert_empty_to_null(const Attributes &output, const Attributes &partitions) {
    const auto partition_set = attribute_set(partitions);
    auto access = c::CurrentAccess::get();
    bool needs_conversion = false;
    NamedList projects;
    for (const auto &attribute : output) {
        if (partition_set.contains(*attribute) && attribute->data_type() == duckdb::LogicalType::VARCHAR && attribute->nullable()) {
            const auto empty_to_null = c::NodeFactory<c::Empty2Null>::make(access, attribute);
            // Source Alias() allocates a new full ExprId; it does not reuse the
            // partition attribute's ID. All remaining slots retain their identity.
            projects.push_back(c::NodeFactory<c::Alias>::make(access, empty_to_null, attribute->name()));
            needs_conversion = true;
        } else {
            projects.push_back(attribute);
        }
    }
    return needs_conversion ? projects : NamedList{};
}
bool V1WritesUtils::has_empty_to_null(const Expressions &expressions) {
    return std::any_of(expressions.begin(), expressions.end(), [](const auto &expression) {
        return expression->exists([](const c::Expression::Ptr &node) {
            return bool(c::CurrentAccess::get().cast<const c::Empty2Null>(node));
        });
    });
}
bool V1WritesUtils::is_ordering_matched(const Expressions &required, const c::SortOrder::Ordering &output) {
    if (required.size() > output.size()) return false;
    auto access = c::CurrentAccess::get();
    for (size_t i = 0; i < required.size(); ++i) {
        if (!required[i] || !output[i]) throw std::invalid_argument("V1 write ordering contains no actual expression");
        // Source compares only the required key to the output prefix while
        // copying that output order's direction/null ordering/equivalent keys.
        const auto expected = c::NodeFactory<c::SortOrder>::make(access, required[i], output[i]->direction(),
            output[i]->null_ordering(), output[i]->same_order_expressions());
        if (!output[i]->satisfies(*expected)) return false;
    }
    return true;
}
PlanningBorrow<const WriteFilesExecBase> V1WritesUtils::get_write_files_opt(SparkPlan::Ptr child) {
    if (!child) throw std::invalid_argument("write-files lookup requires its actual physical child");
    auto access = c::CurrentAccess::get();
    const auto found = child->find([&](const SparkPlan::Ptr &plan) { return bool(access.cast<const WriteFilesExecBase>(plan)); });
    return found ? access.cast<const WriteFilesExecBase>(found) : PlanningBorrow<const WriteFilesExecBase>{};
}

c::LogicalPlan::Ptr V1Writes::prepare_query(PlanningBorrow<const V1WriteCommand> write, c::LogicalPlan::Ptr query) {
    auto access = c::CurrentAccess::get();
    const auto projects = V1WritesUtils::convert_empty_to_null(query->output(), write->partition_columns());
    const c::LogicalPlan::Ptr converted = projects.empty() ? query : c::NodeFactory<c::Project>::make(access, projects, query);
    const auto mapping = output_mapping(query->output(), converted->output());
    c::SortOrder::Ordering required;
    for (const auto &order : write->required_ordering()) {
        const auto rewritten = order->transform_down([&](const c::Expression::Ptr &expression) -> std::optional<c::Expression::Ptr> {
            const auto attribute = access.cast<const c::Attribute>(expression);
            if (!attribute) return {};
            const auto replacement = mapping.get(*attribute);
            return replacement ? std::optional<c::Expression::Ptr>(*replacement) : std::optional<c::Expression::Ptr>(attribute);
        });
        const auto rewritten_order = access.cast<const c::SortOrder>(rewritten);
        if (!rewritten_order) throw std::logic_error("V1 write attribute remapping lost SortOrder");
        required.push_back(rewritten_order);
    }
    V1WritesUtils::Expressions keys;
    for (const auto &order : required) keys.push_back(order->child());
    if (V1WritesUtils::is_ordering_matched(keys, converted->output_ordering())) return converted;
    return c::NodeFactory<c::Sort>::make(access, required, false, converted);
}
c::LogicalPlan::Ptr V1Writes::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("V1Writes requires its actual logical plan");
    const auto configuration = conf();
    if (!configuration) throw UnsupportedQueryExecutionPath("V1Writes requires actual SQLConf");
    if (!configuration->planned_write_enabled()) return plan;
    auto access = c::CurrentAccess::get();
    return plan->transform_up([&](const Ptr &node) -> std::optional<Ptr> {
        const auto write = access.cast<const V1WriteCommand>(node);
        if (!write || access.cast<const WriteFiles>(write->child())) return {};
        const auto prepared = prepare_query(write, write->query());
        const auto mapping = output_mapping(write->query()->output(), prepared->output());
        const auto files = c::NodeFactory<WriteFiles>::make(access, prepared, write->file_format(),
            write->partition_columns(), write->bucket_spec(), write->options(), write->static_partitions());
        const auto rebind_ids = [&](const c::Expression::Ptr &expression) -> std::optional<c::Expression::Ptr> {
            const auto attribute = access.cast<const c::Attribute>(expression);
            if (!attribute) return {};
            const auto replacement = mapping.get(*attribute);
            if (!replacement) return {};
            // Only ExprId changes here. Preserve this occurrence's name,
            // qualifier, nullability, metadata and native type annotations.
            return attribute->with_expr_id((*replacement)->expr_id());
        };
        const auto child = files->transform_expressions(rebind_ids);
        return write->with_new_children({child})->transform_expressions(rebind_ids);
    });
}
} // namespace lemo::execution::datasources
