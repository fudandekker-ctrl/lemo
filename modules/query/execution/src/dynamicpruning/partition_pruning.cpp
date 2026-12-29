// Spark 4.0.1 PartitionPruning.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#include "lemo/execution/dynamicpruning/partition_pruning.hpp"
#include "lemo/execution/datasources/logical_relation.hpp"
#include "lemo/execution/datasources/hadoop_fs_relation.hpp"
#include "lemo/execution/datasources/v2/v2_expression_utils.hpp"
#include "lemo/execution/columnar/in_memory_relation.hpp"
#include "lemo/catalyst/plans/logical/hive_table_relation.hpp"
#include "lemo/catalyst/plans/logical/data_source_scan_relation.hpp"
#include "lemo/catalyst/plans/logical/subquery.hpp"
#include "lemo/catalyst/connector/read/supports_runtime_v2_filtering.hpp"
#include "lemo/catalyst/expressions/dynamic_pruning_subquery.hpp"
#include "lemo/catalyst/analysis/analyzer.hpp"
#include "lemo/execution/query_execution.hpp"
#include <functional>
namespace lemo::execution::dynamicpruning {
namespace c = catalyst;
namespace {
bool selective(PartitionPruning::Ptr plan) {
    return plan->exists([](const c::LogicalPlan::Ptr &node) {
        const auto filter = c::CurrentAccess::get().cast<const c::Filter>(node);
        return filter && c::PredicateHelper::is_likely_selective(filter->condition());
    });
}
bool has_pruning_filter(PartitionPruning::Ptr plan) {
    return !plan->is_streaming() && selective(plan);
}
c::BigInt pruning_scan_bytes(PartitionPruning::Ptr plan, const c::StatisticsOptions &options, bool native_independent) {
    const auto &stats = plan->stats(options);
    if (native_independent && stats.size_in_bytes == c::BigInt(options.default_size_in_bytes)) {
        auto access = c::CurrentAccess::get();
        const auto relation = access.cast<const c::DataSourceScanRelation>(plan);
        const auto scan = relation ? access.cast<const c::SupportsRuntimeV2Filtering>(relation->scan()) :
            c::PlanningBorrow<const c::SupportsRuntimeV2Filtering>{};
        if (scan) {
            if (const auto rows = scan->runtime_filter_cost_row_count())
                return c::EstimationUtils::get_output_size(relation->output(), c::BigInt(*rows), stats.attribute_stats);
        }
    }
    return stats.size_in_bytes;
}
std::optional<c::BigInt> distinct_count(c::AttributePtr attribute,PartitionPruning::Ptr plan,const c::StatisticsOptions &options) {
    const auto column = plan->stats(options).attribute_stats.get(*attribute);
    return column ? column->distinct_count : std::optional<c::BigInt>{};
}
}
std::optional<PartitionPruning::Ptr> PartitionPruning::get_filterable_table_scan(c::Expression::Ptr expression,Ptr plan) {
    const auto source = find_expression_and_track_lineage_down(expression, plan);
    if (!source) return {};
    const auto value = source->first;
    const auto leaf = source->second;
    auto access = c::CurrentAccess::get();
    if (auto relation = access.cast<const datasources::LogicalRelation>(leaf)) {
        const auto fs = access.cast<const datasources::HadoopFsRelation>(relation->relation());
        if (!fs) return {};
        const auto session = fs->spark_session();
        if (!session || !session->sql_conf()) {
            throw std::logic_error("DPP filesystem relation requires its actual Session resolver");
        }
        const bool sensitive = session->sql_conf()->case_sensitive_analysis();
        const c::LogicalPlan::Resolver resolver = [sensitive](const std::string &a, const std::string &b) {
            return sensitive ? a == b : duckdb::Identifier(a) == duckdb::Identifier(b);
        };
        const auto columns = relation->resolve_schema(fs->partition_schema(), resolver);
        if (value->references().subset_of(c::AttributeSet::from_expressions({columns.begin(), columns.end()}))) {
            return leaf;
        }
        return {};
    }
    if (auto relation = access.cast<const c::HiveTableRelation>(leaf)) {
        const auto columns = relation->partition_cols();
        if (value->references().subset_of(c::AttributeSet::from_expressions({columns.begin(), columns.end()}))) {
            return leaf;
        }
        return {};
    }
    if (auto relation = access.cast<const c::DataSourceScanRelation>(leaf)) {
        const auto scan = access.cast<const c::SupportsRuntimeV2Filtering>(relation->scan());
        if (!scan) return {};
        const auto named = datasources::v2::V2ExpressionUtils::resolve_refs(scan->filter_attributes(), relation);
        c::Expression::Children columns;
        for (auto name : named) {
            auto attribute = access.cast<const c::Attribute>(name);
            if (!attribute) {
                throw std::logic_error("DPP runtime filter reference did not resolve to an Attribute");
            }
            columns.push_back(attribute);
        }
        if (value->references().subset_of(c::AttributeSet::from_expressions(columns))) return leaf;
    }
    return {};
}
PartitionPruning::Ptr PartitionPruning::insert_predicate(c::Expression::Ptr pruning_key,Ptr pruning_plan,
        const c::Expression::Children &filtering_keys,Ptr filtering_plan,const c::Expression::Children &join_keys,Ptr scan) const {
    if (filtering_keys.size() != 1) {
        throw std::invalid_argument("DPP Filters should only have a single broadcasting key "
            "since there are no usage for multiple broadcasting keys at the moment.");
    }
    int32_t index = -1;
    for (size_t i = 0; i < join_keys.size(); ++i) {
        if (join_keys[i]->fast_equals(*filtering_keys[0])) {
            index = int32_t(i);
            break;
        }
    }
    std::optional<bool> computed;
    const auto benefit = [&] {
        if (!computed) computed = pruning_has_benefit(pruning_key, scan, filtering_keys[0], filtering_plan);
        return *computed;
    };
    if (conf()->exchange_reuse_enabled() || benefit()) {
        auto access = c::CurrentAccess::get();
        const auto predicate = c::NodeFactory<c::DynamicPruningSubquery>::make(access, pruning_key, filtering_plan,
            join_keys, std::vector<int32_t>{index}, conf()->dynamic_partition_pruning_reuse_broadcast_only() || !benefit());
        // A bound equality may compare inputs with different nested NULL
        // annotations. The optional pruning key must also be reusable as-is.
        if (!predicate->resolved()) return pruning_plan;
        return c::NodeFactory<c::Filter>::make(access, predicate, pruning_plan);
    }
    return pruning_plan;
}
bool PartitionPruning::pruning_has_benefit(c::Expression::Ptr partition_expression,Ptr partition_plan,
        c::Expression::Ptr other_expression,Ptr other_plan) const {
    double ratio = conf()->dynamic_partition_pruning_fallback_filter_ratio();
    const auto left = partition_expression->references().to_seq();
    const auto right = other_expression->references().to_seq();
    if (left.size() == 1 && right.size() == 1 && conf()->dynamic_partition_pruning_use_stats()) {
        const auto partition_count = distinct_count(left[0], partition_plan, statistics());
        const auto other_count = distinct_count(right[0], other_plan, statistics());
        if (partition_count && *partition_count > 0 && other_count) {
            const double a = partition_count->convert_to<double>();
            const double b = other_count->convert_to<double>();
            if (a > b) ratio = 1.0 - b / a;
        }
    }
    const bool native_independent = !conf()->exchange_reuse_enabled() &&
        !conf()->dynamic_partition_pruning_reuse_broadcast_only();
    const double bytes = ratio * pruning_scan_bytes(partition_plan, statistics(), native_independent).convert_to<float>();
    return bytes > calculate_plan_overhead(other_plan);
}
float PartitionPruning::calculate_plan_overhead(Ptr plan) const {
    c::BigInt scan_bytes = 0;
    double cached_bytes = 0;
    const bool native_independent = !conf()->exchange_reuse_enabled() &&
        !conf()->dynamic_partition_pruning_reuse_broadcast_only();
    std::function<void(Ptr)> visit = [&](Ptr node) {
        if (!node->children().empty()) {
            for (auto child : node->children()) visit(child);
            return;
        }
        if (auto cache = c::CurrentAccess::get().cast<const columnar::InMemoryRelation>(node)) {
            const auto storage = cache->cache_builder()->storage_level();
            const auto size = cache->stats(statistics()).size_in_bytes.convert_to<float>();
            if (storage->use_disk() && !storage->use_memory()) {
                cached_bytes += size;
            } else if (storage->use_disk()) {
                cached_bytes += size * 0.2;
            } else if (!storage->use_memory()) {
                throw std::logic_error("DPP cache overhead requires source disk or memory storage");
            }
        } else {
            scan_bytes += pruning_scan_bytes(node, statistics(), native_independent);
        }
    };
    visit(plan);
    return scan_bytes.convert_to<float>() + float(cached_bytes);
}
PartitionPruning::Ptr PartitionPruning::prune(Ptr plan) const {
    auto access = c::CurrentAccess::get();
    return plan->transform_up([&](const Ptr &node) -> std::optional<Ptr> {
        auto join = access.cast<const c::Join>(node);
        if (!join || !join->condition()) return {};
        for (auto side : {join->left(), join->right()}) {
            if (auto filter = access.cast<const c::Filter>(side)) {
                if (access.cast<const c::DynamicPruningSubquery>(filter->condition())) return node;
            }
        }
        const auto left = join->left();
        const auto right = join->right();
        auto new_left = left;
        auto new_right = right;
        c::Expression::Children left_keys, right_keys;
        if (const auto keys = c::ExtractEquiJoinKeys::unapply(*join, default_literal())) {
            left_keys = keys->left_keys;
            right_keys = keys->right_keys;
        }
        const auto from_left_right = [&](c::Expression::Ptr x, c::Expression::Ptr y) {
            return !x->references().empty() && x->references().subset_of(left->output_set()) &&
                !y->references().empty() && y->references().subset_of(right->output_set());
        };
        for (auto predicate : split_conjunctive_predicates(*join->condition())) {
            if (auto equal = access.cast<const c::EqualTo>(predicate)) {
                auto a = equal->left();
                auto b = equal->right();
                if (!from_left_right(a, b) && !from_left_right(b, a)) continue;
                const auto l = from_left_right(a, b) ? a : b;
                const auto r = from_left_right(a, b) ? b : a;
                auto scan = get_filterable_table_scan(l, left);
                if (scan && c::JoinSelectionHelper::can_prune_left(join->join_type()) && has_pruning_filter(right)) {
                    new_left = insert_predicate(l, new_left, {r}, right, right_keys, *scan);
                } else {
                    scan = get_filterable_table_scan(r, right);
                    if (scan && c::JoinSelectionHelper::can_prune_right(join->join_type()) && has_pruning_filter(left)) {
                        new_right = insert_predicate(r, new_right, {l}, left, left_keys, *scan);
                    }
                }
            }
        }
        return c::NodeFactory<c::Join>::make(access, new_left, new_right, join->join_type(), join->condition(), join->hint());
    });
}
PartitionPruning::Ptr PartitionPruning::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("PartitionPruning requires its logical plan");
    if (auto subquery = c::CurrentAccess::get().cast<const c::Subquery>(plan)) {
        if (subquery->correlated()) return plan;
    }
    if (!conf()->dynamic_partition_pruning_enabled()) return plan;
    return prune(plan);
}
}
