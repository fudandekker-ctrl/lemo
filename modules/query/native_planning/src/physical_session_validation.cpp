#include "physical_session_internal.hpp"
#include <duckdb/main/connection.hpp>
#include <duckdb/planner/operator/logical_materialized_cte.hpp>
#include <duckdb/planner/operator/logical_cteref.hpp>
#include <duckdb/planner/expression/bound_window_expression.hpp>
#include <duckdb/function/window_function.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/planner/operator/logical_any_join.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <algorithm>
#include <atomic>
#include <limits>
#include <mutex>
#include <set>

namespace lemo {
using namespace native_physical;
using namespace native_session_detail;

void NativePlanningSession::validate_distributed_execution(const p::PreparedPhysicalPlan &prepared) const {
    using K = d::LogicalOperatorType;
    const auto reject = [](const p::PhysicalNode &node, const std::string &reason) {
        unavailable("no safe distributed plan for node " + std::to_string(node.id().value) + ": " + reason);
    };
    // Closed native bodies can contain a whole relational operator even though
    // the outer node only describes a scalar or evaluation boundary.
    const auto physical_scalar = [&](const auto &self, p::OutputRef output) -> bool {
        const auto &producer = prepared.plan().node(output.node);
        if (producer.kind() == p::PhysicalNodeKind::FinalAggregate)
            return static_cast<const p::FinalAggregateNode &>(producer).parameters().groups.empty();
        if (producer.kind() == p::PhysicalNodeKind::CompleteAggregate)
            return static_cast<const p::CompleteAggregateNode &>(producer).parameters().groups.empty();
        if (producer.kind() == p::PhysicalNodeKind::PartitionLocal)
            return self(self, producer.inputs().front().producer);
        if (producer.kind() == p::PhysicalNodeKind::Exchange &&
            static_cast<const p::ExchangeNode &>(producer).parameters().mode == p::ExchangeMode::Gather)
            return self(self, producer.inputs().front().producer);
        return false;
    };
    const auto check_closed = [&](const p::PhysicalNode &node, p::RegionRef region) {
        const auto &body = state().get(region);
        auto &root = *body.plan.root;
        // A proven source-free closure owns one independent native evaluation,
        // including its local VALUES/CTE and scalar guards. It gathers no
        // distributed input. External source/proxy regions still need every
        // ordinary distribution proof below.
        if (body.info.independent_evaluation && body.info.inputs.empty() &&
            node.inputs().empty() && native_fragment_sources(root).empty()) return;
        // A cut Empty leaf is represented by a source proxy inside the native
        // body. Retain its proven zero-row domain across that boundary; source
        // estimates or an unknown/file input never establish this fact.
        const auto empty_output = [&](const auto &self, p::OutputRef ref) -> bool {
            const auto &producer = prepared.plan().node(ref.node);
            if (producer.kind() == p::PhysicalNodeKind::Empty) return true;
            if (producer.kind() == p::PhysicalNodeKind::PartitionLocal ||
                producer.kind() == p::PhysicalNodeKind::SharedRead ||
                producer.kind() == p::PhysicalNodeKind::SharedBoundary ||
                producer.kind() == p::PhysicalNodeKind::Exchange)
                return producer.inputs().size() == 1 && self(self, producer.inputs().front().producer);
            if (producer.kind() == p::PhysicalNodeKind::UnionAll)
                return !producer.inputs().empty() && std::all_of(producer.inputs().begin(), producer.inputs().end(),
                    [&](const auto &input) { return self(self, input.producer); });
            return false;
        };
        // A closed body whose only external values are proven scalar/empty
        // outputs is another local control domain. Internal VALUES/CTE rows do
        // not turn those reduced inputs back into distributed business rows.
        const auto sources = native_fragment_sources(root);
        const bool reduced_inputs = !body.info.inputs.empty() &&
            std::all_of(body.info.inputs.begin(), body.info.inputs.end(), [&](const auto &input) {
                return state().scalar_outputs.count(input.producer) || empty_output(empty_output, input.producer);
            }) && std::all_of(sources.begin(), sources.end(), [&](const auto &source) {
                return std::any_of(body.info.inputs.begin(), body.info.inputs.end(), [&](const auto &input) {
                    return input.proxy.port == source.port && input.proxy.identity == source.identity &&
                        input.proxy.types == source.types && input.proxy.names == source.names;
                });
            });
        if (reduced_inputs) return;
        std::map<uint64_t, d::LogicalOperator *> empty_cte_inputs;
        const auto collect_ctes = [&](const auto &self, d::LogicalOperator &op) -> void {
            if (op.type == K::LOGICAL_MATERIALIZED_CTE && op.children.size() == 2)
                empty_cte_inputs.emplace(op.Cast<d::LogicalMaterializedCTE>().table_index.index, op.children[0].get());
            for (auto &child : op.children) self(self, *child);
        };
        collect_ctes(collect_ctes, root);
        const auto empty_input = [&](const auto &self, d::LogicalOperator &op) -> bool {
            if(op.type==K::LOGICAL_EMPTY_RESULT)return true;
            if(op.type==K::LOGICAL_GET && op.children.empty()) {
                const auto sources=native_fragment_sources(op);
                if(sources.size()!=1)return false;
                const auto input=std::find_if(body.info.inputs.begin(),body.info.inputs.end(),[&](const auto &value){
                    return value.proxy.port==sources[0].port;
                });
                if(input==body.info.inputs.end())return false;
                return empty_output(empty_output, input->producer);
            }
            if (op.type == K::LOGICAL_CTE_REF) {
                const auto producer = empty_cte_inputs.find(op.Cast<d::LogicalCTERef>().cte_index.index);
                return producer != empty_cte_inputs.end() && self(self, *producer->second);
            }
            if (op.type == K::LOGICAL_MATERIALIZED_CTE)
                return op.children.size() == 2 && self(self, *op.children[1]);
            switch(op.type) {
            case K::LOGICAL_PROJECTION: case K::LOGICAL_FILTER: case K::LOGICAL_ORDER_BY:
            case K::LOGICAL_TOP_N: case K::LOGICAL_LIMIT: case K::LOGICAL_DISTINCT: case K::LOGICAL_WINDOW:
                return op.children.size()==1 && self(self,*op.children.front());
            case K::LOGICAL_AGGREGATE_AND_GROUP_BY: {
                const auto &aggregate=op.Cast<d::LogicalAggregate>();
                if(aggregate.groups.empty() || std::any_of(aggregate.grouping_sets.begin(),aggregate.grouping_sets.end(),
                        [](const auto &set){return set.empty();}))return false;
                return op.children.size()==1 && self(self,*op.children.front());
            }
            case K::LOGICAL_UNION: case K::LOGICAL_INTERSECT: case K::LOGICAL_EXCEPT:
            case K::LOGICAL_COMPARISON_JOIN: case K::LOGICAL_ANY_JOIN: case K::LOGICAL_CROSS_PRODUCT:
                return !op.children.empty() && std::all_of(op.children.begin(),op.children.end(),
                    [&](const auto &child){return self(self,*child);});
            default:return false;
            }
        };
        const auto scalar_input = [&](const auto &self, d::LogicalOperator &op) -> bool {
            if (native_scalar_input(op)) return true;
            if (op.type == K::LOGICAL_GET && op.children.empty()) {
                const auto sources = native_fragment_sources(op);
                if (sources.size() != 1) return false;
                const auto input = std::find_if(body.info.inputs.begin(), body.info.inputs.end(), [&](const auto &value) {
                    return value.proxy.port == sources[0].port;
                });
                if (input == body.info.inputs.end()) return false;
                if (state().scalar_outputs.count(input->producer)) return true;
                const auto prepared_input = std::find_if(node.inputs().begin(), node.inputs().end(),
                    [&](const p::InputPort &value) { return value.port == input->port; });
                return prepared_input != node.inputs().end() &&
                    physical_scalar(physical_scalar, prepared_input->producer);
            }
            return (op.type == K::LOGICAL_PROJECTION || op.type == K::LOGICAL_FILTER || op.type == K::LOGICAL_LIMIT) &&
                op.children.size() == 1 && self(self, *op.children.front());
        };
        const auto walk = [&](const auto &self, d::LogicalOperator &op) -> void {
            const auto join_type = op.type == K::LOGICAL_COMPARISON_JOIN ? op.Cast<d::LogicalComparisonJoin>().join_type :
                op.type == K::LOGICAL_ANY_JOIN ? op.Cast<d::LogicalAnyJoin>().join_type : d::JoinType::INVALID;
            const bool ordinary_join = op.type == K::LOGICAL_CROSS_PRODUCT || (join_type != d::JoinType::INVALID &&
                join_type != d::JoinType::MARK && join_type != d::JoinType::SINGLE);
            const auto has_non_scalar_input = [&] {
                return std::any_of(op.children.begin(), op.children.end(), [&](const auto &child) {
                    return !scalar_input(scalar_input, *child) && !empty_input(empty_input,*child);
                });
            };
            if (ordinary_join && has_non_scalar_input()) {
                // Describe the actual rejected region without serializing SQL,
                // expressions or VALUES payloads. Bound both traversal and text.
                const auto describe = [](const d::LogicalOperator &start) {
                    size_t remaining = 24;
                    const auto render = [&](const auto &visit, const d::LogicalOperator &entry) -> std::string {
                        if (!remaining) return "...";
                        --remaining;
                        auto text = entry.GetName();
                        if (text.size() > 64) text.resize(64);
                        if (entry.type == K::LOGICAL_CTE_REF)
                            text += "#" + std::to_string(entry.Cast<d::LogicalCTERef>().cte_index.index);
                        else if (entry.type == K::LOGICAL_MATERIALIZED_CTE)
                            text += "#" + std::to_string(entry.Cast<d::LogicalMaterializedCTE>().table_index.index);
                        else if (entry.type == K::LOGICAL_AGGREGATE_AND_GROUP_BY)
                            text += "[groups=" + std::to_string(entry.Cast<d::LogicalAggregate>().groups.size()) + "]";
                        if (!entry.children.empty()) {
                            text += "(";
                            bool first = true;
                            for (const auto &child : entry.children) {
                                if (!first) text += ",";
                                first = false;
                                if (!remaining) { text += "..."; break; }
                                text += visit(visit, *child);
                            }
                            text += ")";
                        }
                        return text;
                    };
                    return render(render, start);
                };
                reject(node, "closed evaluation would execute an ordinary JOIN in a single task; join=" +
                    describe(op) + "; region=" + describe(root));
            }
            if (op.type == K::LOGICAL_AGGREGATE_AND_GROUP_BY &&
                !op.Cast<d::LogicalAggregate>().groups.empty() && has_non_scalar_input())
                reject(node, "closed evaluation would execute GROUP BY in a single task");
            if (op.type == K::LOGICAL_DISTINCT && has_non_scalar_input())
                reject(node, "closed evaluation would execute DISTINCT in a single task");
            if ((op.type == K::LOGICAL_INTERSECT || op.type == K::LOGICAL_EXCEPT) && has_non_scalar_input())
                reject(node, "closed evaluation would execute INTERSECT or EXCEPT in a single task");
            if (op.type == K::LOGICAL_WINDOW && has_non_scalar_input() &&
                std::any_of(op.expressions.begin(), op.expressions.end(), [](const auto &expression) {
                    return !expression->template Cast<d::BoundWindowExpression>().Partitions().empty();
                }))
                reject(node, "closed evaluation would execute a partitioned window in a single task");
            for (const auto &child : op.children) self(self, *child);
        };
        walk(walk, root);
    };
    for (const auto &entry : prepared.plan().nodes()) {
        const auto &node = *entry.second;
        switch (node.kind()) {
        case p::PhysicalNodeKind::SingleJoin:
            reject(node, "JOIN would gather its inputs into a single task");
            break;
        case p::PhysicalNodeKind::Distinct:
            if (!dynamic_cast<const p::DistinctNode &>(node).parameters().hash)
                reject(node, "DISTINCT has no complete group partitioning");
            break;
        case p::PhysicalNodeKind::OrderedDistinct:
            if (!dynamic_cast<const p::OrderedDistinctNode &>(node).parameters().hash)
                reject(node, "DISTINCT ON has no complete group partitioning");
            break;
        case p::PhysicalNodeKind::SetOperation:
            if (!dynamic_cast<const p::SetOperationNode &>(node).parameters().hash)
                reject(node, "INTERSECT or EXCEPT has no complete group partitioning");
            break;
        case p::PhysicalNodeKind::Window: {
            const auto &window = dynamic_cast<const p::WindowNode &>(node).parameters();
            if (!window.partition_keys.empty() && !window.hash)
                reject(node, "partitioned window has no complete group partitioning");
            break;
        }
        case p::PhysicalNodeKind::SingleRegion:
            check_closed(node, dynamic_cast<const p::SingleRegionNode &>(node).parameters().computation);
            break;
        case p::PhysicalNodeKind::ClosedSubquery: {
            const auto &subquery = dynamic_cast<const p::ClosedSubqueryNode &>(node).parameters();
            if (!subquery.stream_port) check_closed(node, subquery.computation);
            break;
        }
        default:
            break;
        }
    }
}

} // namespace lemo
