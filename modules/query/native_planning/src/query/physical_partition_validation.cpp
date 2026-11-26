#include "physical_session_internal.hpp"
#include "evaluation_demand.hpp"
#include "physical_builder.hpp"
#include "lemo/native_planning/fragment_compilation.hpp"
#include <duckdb/planner/expression/bound_window_expression.hpp>
#include <duckdb/planner/operator/logical_cteref.hpp>
#include <duckdb/planner/operator/logical_limit.hpp>
#include <duckdb/planner/operator/logical_materialized_cte.hpp>
#include <duckdb/planner/operator/logical_set_operation.hpp>
#include <algorithm>
#include <map>
#include <set>

namespace lemo {
using namespace native_physical;

void NativePlanningSession::validate_partitioned_execution(
    const p::PreparedPhysicalPlan &prepared, const p::PartitionedPhysicalPlan &partitioned) const {
    using K = d::LogicalOperatorType;
    using P = p::PhysicalNodeKind;
    const auto &plan = prepared.plan();
    const auto is_gather = [](const p::PhysicalNode &node) {
        return node.kind() == P::Exchange &&
            static_cast<const p::ExchangeNode &>(node).parameters().mode == p::ExchangeMode::Gather;
    };
    const auto is_state = [](const auto &column) { return column.role == p::ValueRole::AggregateState; };
    // A capped lower bound in the selected partition domain. An aligned
    // Union can overlay branches, while concatenated Union allocates disjoint
    // partition IDs. Window and aggregate fallbacks can also recognize
    // unaggregated Join output domains.
    enum class JoinRows { None, Hash, Partitioned };
    const auto is_partitioned_join = [](P kind) {
        return kind == P::HashPartitionedJoin || kind == P::BroadcastJoin ||
            kind == P::PartitionedNestedLoopJoin;
    };
    const auto forwards_source_partitions = [](P kind) {
        return kind == P::PartitionLocal || kind == P::SharedRead || kind == P::SharedBoundary;
    };
    std::map<std::pair<p::OutputRef, JoinRows>, size_t> source_partition_bounds;
    const auto source_partitions = [&](const auto &self, p::OutputRef ref, JoinRows join_rows) -> size_t {
        const auto key = std::make_pair(ref, join_rows);
        const auto cached = source_partition_bounds.find(key);
        if (cached != source_partition_bounds.end()) return cached->second;
        const auto &node = plan.node(ref.node);
        size_t count = 0;
        if (node.kind() == P::Source) {
            const auto source = static_cast<const p::SourceNode &>(node).parameters().source;
            const auto estimate = plan.estimates().find(ref);
            // A zero-row Parquet occurrence can still have one read partition.
            const bool known_empty = estimate != plan.estimates().end() && estimate->second.rows == 0;
            if (!plan.sources().at(source).empty && !known_empty)
                count = partitioned.output(ref).partitions.size();
        } else if ((join_rows == JoinRows::Hash && node.kind() == P::HashPartitionedJoin) ||
                   (join_rows == JoinRows::Partitioned && is_partitioned_join(node.kind()))) {
            count = partitioned.output(ref).partitions.size();
        } else if (forwards_source_partitions(node.kind())) {
            count = self(self, node.inputs().front().producer, join_rows);
        } else if (node.kind() == P::UnionAll) {
            const bool concatenated = partitioned.output(ref).concatenated_inputs;
            for (const auto &branch : node.inputs()) {
                const auto child = self(self, branch.producer, join_rows);
                count = concatenated ? count + child : std::max(count, child);
                if (count >= 2) break;
            }
        }
        return source_partition_bounds.emplace(key, std::min<size_t>(2, count)).first->second;
    };
    const auto concentrates_source_rows = [&](const p::PhysicalNode &consumer,
                                              JoinRows join_rows,
                                              const std::set<uint32_t> *window_ports = nullptr) {
        std::set<p::OutputRef> producers;
        size_t partitions = 0;
        for (const auto &edge : consumer.inputs()) {
            if (window_ports && !window_ports->count(edge.port)) continue;
            auto ref = edge.producer;
            const auto *input = &plan.node(ref.node);
            if (input->kind() == P::Sort &&
                static_cast<const p::SortNode &>(*input).parameters().scope == p::OrderScope::PartitionLocal) {
                ref = input->inputs().front().producer;
                input = &plan.node(ref.node);
            }
            if (is_gather(*input)) ref = input->inputs().front().producer;
            const auto &columns = plan.output(ref).columns;
            auto producer = ref;
            if (window_ports) {
                // Two ports can read the same materialized occurrence. Its
                // forwarding nodes do not create another producer partition.
                for (;;) {
                    const auto &forward = plan.node(producer.node);
                    if (!forwards_source_partitions(forward.kind())) break;
                    producer = forward.inputs().front().producer;
                }
            }
            if (std::none_of(columns.begin(), columns.end(), is_state) && producers.insert(producer).second)
                partitions += source_partitions(source_partitions, producer, join_rows);
            if (partitions > 1) return true;
        }
        return false;
    };
    // A materialized CTE outputs its continuation. A bound read enters
    // that owner's producer in its outer scope, where the owner is not visible.
    using CteScope = std::vector<d::LogicalOperator *>;
    const auto cte_input = [](d::LogicalOperator &op, CteScope &scope) -> d::LogicalOperator * {
        if (op.type == K::LOGICAL_MATERIALIZED_CTE) {
            if (op.children.size() != 2 ||
                !op.Cast<d::LogicalMaterializedCTE>().correlated_columns.empty()) return nullptr;
            scope.push_back(&op);
            return op.children[1].get();
        }
        const auto &ref = op.Cast<d::LogicalCTERef>();
        if (ref.is_recurring || ref.correlated_columns) return nullptr;
        while (!scope.empty()) {
            auto &owner = *scope.back();
            scope.pop_back();
            if (owner.Cast<d::LogicalMaterializedCTE>().table_index == ref.cte_index)
                return owner.children[0].get();
        }
        return nullptr;
    };
    const auto closed_window_concentrates = [&](const p::PhysicalNode &node, bool require_finite) {
        if (node.kind() != P::SingleRegion) return false;
        const auto &spec = static_cast<const p::SingleRegionNode &>(node).parameters();
        if (require_finite && spec.reason != p::SingleRegionReason::ClosedEvaluation) return false;
        const auto &region = state().get(spec.computation);
        std::set<uint32_t> ports;
        std::set<const d::LogicalOperator *> visited;
        const auto collect_ports = [&](const auto &self, d::LogicalOperator &op, CteScope scope) -> bool {
            // A shared native producer can be reached by multiple bound reads.
            if (!visited.insert(&op).second) return true;
            if (op.type == K::LOGICAL_MATERIALIZED_CTE || op.type == K::LOGICAL_CTE_REF) {
                auto *input = cte_input(op, scope);
                return input && self(self, *input, std::move(scope));
            }
            if (op.type == K::LOGICAL_GET && op.children.empty()) {
                const auto sources = native_fragment_sources(op);
                if (sources.size() != 1) return false;
                const auto mapped = std::find_if(region.info.inputs.begin(), region.info.inputs.end(),
                    [&](const NativeRegionInput &input) { return input.proxy.port == sources.front().port; });
                if (mapped == region.info.inputs.end()) return false;
                ports.insert(mapped->port);
                return true;
            }
            if (op.type == K::LOGICAL_DUMMY_SCAN || op.type == K::LOGICAL_EMPTY_RESULT)
                return op.children.empty();
            if (op.type == K::LOGICAL_UNION && op.Cast<d::LogicalSetOperation>().setop_all)
                return std::all_of(op.children.begin(), op.children.end(), [&](const auto &child) {
                    return self(self, *child, scope);
                });
            return (op.type == K::LOGICAL_PROJECTION || op.type == K::LOGICAL_FILTER ||
                    op.type == K::LOGICAL_ORDER_BY || op.type == K::LOGICAL_WINDOW ||
                    op.type == K::LOGICAL_EXPRESSION_GET) &&
                op.children.size() == 1 && self(self, *op.children.front(), std::move(scope));
        };
        CteScope scope;
        bool finite = false;
        auto *op = region.plan.root.get();
        while (op) {
            if (op->type == K::LOGICAL_MATERIALIZED_CTE || op->type == K::LOGICAL_CTE_REF) {
                op = cte_input(*op, scope);
                continue;
            }
            if (op->children.size() != 1) break;
            switch (op->type) {
            case K::LOGICAL_WINDOW:
                return (!require_finite || finite) &&
                    std::all_of(op->expressions.begin(), op->expressions.end(), [](const auto &expression) {
                        return expression->template Cast<d::BoundWindowExpression>().Partitions().empty();
                    }) && collect_ports(collect_ports, *op->children.front(), std::move(scope)) &&
                    concentrates_source_rows(node, JoinRows::Partitioned, &ports);
            case K::LOGICAL_PROJECTION:
            case K::LOGICAL_FILTER:
            case K::LOGICAL_ORDER_BY:
                break;
            case K::LOGICAL_LIMIT:
            case K::LOGICAL_TOP_N:
                finite = true;
                break;
            default:
                return false;
            }
            op = op->children.front().get();
        }
        return false;
    };
    const auto traces_single_input = [&](P kind) {
        return forwards_source_partitions(kind) || kind == P::TopN || kind == P::Limit || kind == P::Sort;
    };
    const auto first_concentrating_gather = [&](p::OutputRef upstream) -> std::optional<p::OutputRef> {
        // A candidate applied to an already-Single input cannot bound an
        // earlier Gather. Follow it, and any Gather with one producer
        // partition, until the first boundary that actually concentrates rows.
        while (partitioned.output(upstream).partitions.size() == 1) {
            const auto &input = plan.node(upstream.node);
            if (is_gather(input)) {
                const auto producer = input.inputs().front().producer;
                if (partitioned.output(producer).partitions.size() > 1) return upstream;
            } else if (input.inputs().size() != 1 || !traces_single_input(input.kind())) {
                break;
            }
            upstream = input.inputs().front().producer;
        }
        return {};
    };
    const auto gathers_input_rows = [&](p::OutputRef gather, bool require_source_proof, JoinRows join_rows = JoinRows::None) {
        const auto producer = plan.node(gather.node).inputs().front().producer;
        const auto &columns = plan.output(producer).columns;
        return (!require_source_proof || source_partitions(source_partitions, producer, join_rows) > 1) &&
            std::none_of(columns.begin(), columns.end(), is_state);
    };

    const auto validate_closed_finite_filter = [&](const p::SingleRegionNode &node) {
        const auto &spec = node.parameters();
        if (spec.reason != p::SingleRegionReason::ClosedEvaluation ||
            spec.semantic_families != std::vector<std::string>{"evaluation_demand"}) return;
        const auto &region = state().get(spec.computation);
        auto &root = *region.plan.root;
        if (root.type == K::LOGICAL_LIMIT && root.children.size() == 1) {
            const auto &limit = root.Cast<d::LogicalLimit>().limit_val;
            if (limit.Type() != d::LimitNodeType::CONSTANT_VALUE || limit.GetConstantValue() == 0) return;
        } else if (root.type != K::LOGICAL_MATERIALIZED_CTE || root.children.size() != 2) {
            return;
        }

        if (root.type == K::LOGICAL_MATERIALIZED_CTE) {
            // Reuse the same scoped proof on the frozen body. A complete reader
            // dominates finite readers; a finite filter elsewhere in the region
            // does not imply that this producer is finitely consumed.
            const auto demands = native_query_detail::evaluation_demands(root);
            const auto producer_demand = demands.shared.find(root.Cast<d::LogicalMaterializedCTE>().table_index.index);
            if (producer_demand == demands.shared.end() || !native_query_detail::finite_demand(producer_demand->second) ||
                (producer_demand->second.kind == native_query_detail::DemandKind::Prefix &&
                 producer_demand->second.rows == 0)) return;
        }

        const auto validate_branch = [&](const auto &self, d::LogicalOperator &op, bool sensitive_filter) -> void {
            if (op.type == K::LOGICAL_UNION && op.Cast<d::LogicalSetOperation>().setop_all) {
                for (auto &child : op.children) self(self, *child, sensitive_filter);
                return;
            }
            if ((op.type == K::LOGICAL_FILTER || op.type == K::LOGICAL_PROJECTION) && op.children.size() == 1) {
                sensitive_filter |= op.type == K::LOGICAL_FILTER && native_query_detail::evaluation_sensitive(op);
                self(self, *op.children.front(), sensitive_filter);
                return;
            }
            if (!sensitive_filter || op.type != K::LOGICAL_GET || !op.children.empty()) return;
            const auto sources = native_fragment_sources(op);
            if (sources.size() != 1) return;
            const auto region_input = std::find_if(region.info.inputs.begin(), region.info.inputs.end(),
                [&](const NativeRegionInput &input) { return input.proxy.port == sources.front().port; });
            if (region_input == region.info.inputs.end()) return;
            const auto input = std::find_if(node.inputs().begin(), node.inputs().end(),
                [&](const p::InputPort &input) { return input.port == region_input->port; });
            if (input == node.inputs().end()) return;
            const auto gather = first_concentrating_gather(input->producer);
            if (!gather) return;
            auto producer = plan.node(gather->node).inputs().front().producer;
            while (forwards_source_partitions(plan.node(producer.node).kind()))
                producer = plan.node(producer.node).inputs().front().producer;
            if (!is_partitioned_join(plan.node(producer.node).kind()) ||
                !gathers_input_rows(*gather, true, JoinRows::Partitioned)) return;
            unavailable("filter has no safe distributed plan: finite filter would gather input rows into one task");
        };
        validate_branch(validate_branch, *root.children.front(), false);
    };

    const auto validate_closed_global_aggregate = [&](const p::SingleRegionNode &node) {
        const auto &spec = node.parameters();
        if (spec.reason != p::SingleRegionReason::ClosedNativeRegion ||
            spec.semantic_families != std::vector<std::string>{"global_aggregate_finalize"}) return;
        const auto &region = state().get(spec.computation);

        // Check the prepared producer of each proxy reached through an
        // ungrouped aggregate. Preparation may have inserted a Gather.
        const auto validate_proxy = [&](d::LogicalOperator &op) {
            const auto sources = native_fragment_sources(op);
            if (sources.size() != 1) return;
            const auto region_input = std::find_if(region.info.inputs.begin(), region.info.inputs.end(),
                [&](const NativeRegionInput &input) { return input.proxy.port == sources.front().port; });
            if (region_input == region.info.inputs.end()) return;
            const auto prepared_input = std::find_if(node.inputs().begin(), node.inputs().end(),
                [&](const p::InputPort &input) { return input.port == region_input->port; });
            if (prepared_input == node.inputs().end()) return;
            const auto gather = first_concentrating_gather(prepared_input->producer);
            if (gather && gathers_input_rows(*gather, true, JoinRows::Partitioned))
                unavailable("aggregate has no safe distributed plan: closed global aggregate would gather input rows into one task");
        };

        // Scalar CROSS JOIN branches can read the same bound CTE producer.
        // Keep each branch's scope and remember whether its path crossed an
        // aggregate, even when an outer aggregate already consumes reduced rows.
        std::set<const d::LogicalOperator *> visited[2];
        const auto walk = [&](const auto &self, d::LogicalOperator &op, CteScope scope, bool found_aggregate) -> void {
            if (!visited[found_aggregate].insert(&op).second) return;
            if (op.type == K::LOGICAL_MATERIALIZED_CTE || op.type == K::LOGICAL_CTE_REF) {
                if (auto *input = cte_input(op, scope)) self(self, *input, std::move(scope), found_aggregate);
                return;
            }
            if (op.type == K::LOGICAL_CROSS_PRODUCT && op.children.size() == 2) {
                for (const auto &child : op.children) self(self, *child, scope, found_aggregate);
                return;
            }
            if (op.type == K::LOGICAL_GET && op.children.empty()) {
                if (found_aggregate) validate_proxy(op);
                return;
            }
            if (op.children.size() != 1) return;
            if (op.type == K::LOGICAL_AGGREGATE_AND_GROUP_BY) {
                if (!op.Cast<d::LogicalAggregate>().groups.empty()) return;
                found_aggregate = true;
            } else if (op.type != K::LOGICAL_PROJECTION &&
                       (found_aggregate ? op.type != K::LOGICAL_FILTER : op.type != K::LOGICAL_LIMIT)) {
                return;
            }
            self(self, *op.children.front(), std::move(scope), found_aggregate);
        };
        walk(walk, *region.plan.root, {}, false);
    };

    // Keep GroupingSets diagnostics ahead of those on upstream operators.
    for (const auto &entry : plan.nodes()) {
        const auto &node = *entry.second;
        if (node.kind() != P::GroupingSetsAggregate) continue;
        const auto direct_input = node.inputs().front().producer;
        if (const auto gather = first_concentrating_gather(direct_input)) {
            const bool direct = *gather == direct_input;
            if (gathers_input_rows(*gather, !direct)) {
                if (direct)
                    unavailable("GROUPING SETS has no safe distributed plan: native fallback would gather input rows into one task");
                unavailable("GROUPING SETS has no safe distributed plan: upstream operator would gather input rows into one task");
            }
        }
        const auto &input = plan.node(direct_input.node);
        if (closed_window_concentrates(input, false))
            unavailable("GROUPING SETS has no safe distributed plan: upstream window would gather input rows into one task");
    }
    // Keep required complete domains, but reject a fallback that would
    // concentrate source rows instead of using a proven decomposition.
    for (const auto &entry : plan.nodes()) {
        const auto &node = *entry.second;
        if ((state().finite_global_windows.count(node.id()) && concentrates_source_rows(node, JoinRows::None)) ||
            closed_window_concentrates(node, true))
            unavailable("global window has no safe distributed plan: finite consumption would gather input rows into one task");
        const char *gather_error = nullptr;
        auto join_rows = JoinRows::None;
        if (node.kind() == P::Sort &&
            static_cast<const p::SortNode &>(node).parameters().scope == p::OrderScope::Global) {
            gather_error = "ORDER BY has no safe distributed plan: global sort would gather input rows into one task";
        } else if (node.kind() == P::TopN &&
            static_cast<const p::TopNNode &>(node).parameters().slice.role == p::SliceRole::GlobalFinal) {
            gather_error = "TOP N has no safe distributed plan: global TopN would gather input rows into one task";
        } else if (node.kind() == P::Window &&
            static_cast<const p::WindowNode &>(node).parameters().partition_keys.empty()) {
            gather_error = "global window has no safe distributed plan: complete window would gather input rows into one task";
            join_rows = JoinRows::Partitioned;
        } else if (node.kind() == P::CompleteAggregate &&
            static_cast<const p::CompleteAggregateNode &>(node).parameters().groups.empty()) {
            gather_error = "aggregate has no safe distributed plan: complete global aggregate would gather input rows into one task";
            join_rows = JoinRows::Hash;
        }
        if (gather_error) {
            const auto gather = first_concentrating_gather(node.inputs().front().producer);
            if (gather && gathers_input_rows(*gather, true, join_rows)) unavailable(gather_error);
        }
        if (node.kind() == P::SingleRegion) {
            const auto &region = static_cast<const p::SingleRegionNode &>(node);
            validate_closed_global_aggregate(region);
            validate_closed_finite_filter(region);
        }
    }
}

} // namespace lemo
