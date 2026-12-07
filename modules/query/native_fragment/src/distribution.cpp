#include <duckdb/function/aggregate_function.hpp>
#include "lemo/native_planning/distribution.hpp"
#include "lemo/native_planning/state.hpp"
#include <duckdb/function/aggregate_function.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_distinct.hpp>
#include <duckdb/planner/operator/logical_window.hpp>
#include <duckdb/planner/expression/bound_window_expression.hpp>
#include <algorithm>
#include <stdexcept>
#include <set>

namespace lemo {
namespace {
bool integral(const duckdb::LogicalType &type) {
    using T = duckdb::LogicalTypeId;
    switch (type.id()) {
    case T::TINYINT: case T::SMALLINT: case T::INTEGER: case T::BIGINT:
    case T::UTINYINT: case T::USMALLINT: case T::UINTEGER: case T::UBIGINT:
        return true;
    default: return false;
    }
}
std::optional<uint32_t> field(duckdb::LogicalOperator &child, const duckdb::Expression &expression) {
    if (expression.GetExpressionClass() != duckdb::ExpressionClass::BOUND_COLUMN_REF) return {};
    const auto &ref = expression.Cast<duckdb::BoundColumnRefExpression>();
    if (ref.Depth()) return {};
    const auto bindings = child.GetColumnBindings();
    const auto found = std::find(bindings.begin(), bindings.end(), ref.Binding());
    if (found == bindings.end()) return {};
    const auto index = static_cast<uint32_t>(found - bindings.begin());
    if (index >= child.types.size() || child.types[index] != ref.GetReturnType()) return {};
    return index;
}
bool ordinary_join(duckdb::JoinType type) {
    using J = duckdb::JoinType;
    return type == J::INNER || type == J::LEFT || type == J::RIGHT || type == J::OUTER ||
        type == J::SEMI || type == J::ANTI || type == J::RIGHT_SEMI || type == J::RIGHT_ANTI;
}
struct PartitionedFields {
    std::vector<uint32_t> fields;
    bool grouped = false;
};
bool row_local_input(duckdb::LogicalOperator &op) {
    using O = duckdb::LogicalOperatorType;
    if (op.type == O::LOGICAL_GET) return op.children.empty();
    return (op.type == O::LOGICAL_FILTER || op.type == O::LOGICAL_PROJECTION) &&
        op.children.size() == 1 && row_local_input(*op.children[0]);
}
PartitionedFields partitioned_fields(duckdb::LogicalOperator &op, uint32_t buckets) {
    using O = duckdb::LogicalOperatorType;
    const auto output = op.GetColumnBindings();
    PartitionedFields result;
    if (op.type == O::LOGICAL_COMPARISON_JOIN && op.children.size() == 2) {
        const auto &join = op.Cast<duckdb::LogicalComparisonJoin>();
        if (join.join_type != duckdb::JoinType::INNER ||
            !row_local_input(*op.children[0]) || !row_local_input(*op.children[1])) return result;
        // Use exactly the equality chosen by lowering, not another equivalent-looking predicate.
        const auto demands = native_distribution_requirements(op, buckets).front();
        for (size_t side = 0; side < 2; ++side) {
            const auto &demand = demands.children[side];
            if (demand.kind != NativeDistributionKind::Hash || !demand.key_field) return {};
            auto &child = *op.children[side];
            const auto bindings = child.GetColumnBindings();
            if (*demand.key_field >= bindings.size()) return {};
            for (uint32_t i = 0; i < output.size(); ++i) {
                if (output[i] == bindings[*demand.key_field] && i < op.types.size() &&
                    op.types[i] == child.types[*demand.key_field]) result.fields.push_back(i);
            }
        }
        return result;
    }
    if (op.children.size() != 1) return result;
    if (op.type != O::LOGICAL_FILTER && op.type != O::LOGICAL_PROJECTION &&
        op.type != O::LOGICAL_AGGREGATE_AND_GROUP_BY) return result;
    auto &child = *op.children[0];
    auto inherited = partitioned_fields(child, buckets);
    if (inherited.fields.empty()) return result;
    result.grouped = inherited.grouped;
    if (op.type == O::LOGICAL_FILTER) {
        const auto bindings = child.GetColumnBindings();
        for (uint32_t i = 0; i < output.size(); ++i) for (auto key : inherited.fields) {
            if (output[i] == bindings[key] && i < op.types.size() && op.types[i] == child.types[key]) {
                result.fields.push_back(i);
                break;
            }
        }
        return result;
    }
    const auto inherited_key = [&](const duckdb::Expression &expression) {
        const auto index = field(child, expression);
        return index && std::find(inherited.fields.begin(), inherited.fields.end(), *index) != inherited.fields.end();
    };
    if (op.type == O::LOGICAL_PROJECTION) {
        for (uint32_t i = 0; i < op.expressions.size(); ++i) {
            if (i < output.size() && i < op.types.size() &&
                op.types[i] == op.expressions[i]->GetReturnType() && inherited_key(*op.expressions[i]))
                result.fields.push_back(i);
        }
        return result;
    }
    const auto &aggregate = op.Cast<duckdb::LogicalAggregate>();
    // Lowering and worker validation fuse one aggregate over one join only.
    // A second grouping boundary needs its own distributed planning proof.
    if (inherited.grouped) return {};
    if (aggregate.groups.empty() || !aggregate.grouping_functions.empty() || aggregate.grouping_sets.size() > 1)
        return {};
    if (!aggregate.grouping_sets.empty()) {
        const auto &set = aggregate.grouping_sets[0];
        if (set.size() != aggregate.groups.size()) return {};
        for (size_t i = 0; i < aggregate.groups.size(); ++i)
            if (!set.count(duckdb::ProjectionIndex(i))) return {};
    }
    result.grouped = true;
    for (uint32_t i = 0; i < aggregate.groups.size(); ++i) {
        const auto binding = duckdb::ColumnBinding(aggregate.group_index, duckdb::ProjectionIndex(i));
        if (!inherited_key(*aggregate.groups[i])) continue;
        for (uint32_t j = 0; j < output.size(); ++j) {
            if (output[j] == binding && j < op.types.size() &&
                op.types[j] == aggregate.groups[i]->GetReturnType()) result.fields.push_back(j);
        }
    }
    return result;
}
void visit(duckdb::LogicalOperator &op, uint32_t buckets, std::vector<uint32_t> &path,
    std::vector<NativeOperatorRequirements> &result, bool broad_join_keys, bool composite_join_keys, bool composite_window_keys, bool composite_distinct_keys, bool composite_set_keys, bool ordered_mark) {
    using O = duckdb::LogicalOperatorType;
    NativeOperatorRequirements requirements;
    requirements.path = path;
    requirements.children.resize(op.children.size(), {NativeDistributionKind::Single, 1, {}});
    // Projection and filter are row-local. No output Hash guarantee is inferred.
    if (op.type == O::LOGICAL_PROJECTION || op.type == O::LOGICAL_FILTER)
        for (auto &child : requirements.children) child = {NativeDistributionKind::Any, 1, {}};
    if (op.type == O::LOGICAL_COMPARISON_JOIN && op.children.size() == 2) {
        auto &join = op.Cast<duckdb::LogicalComparisonJoin>();
        if (ordinary_join(join.join_type) || (ordered_mark && path.empty() && join.join_type==duckdb::JoinType::MARK)) for (const auto &condition : join.conditions) {
            if (!condition.IsComparison()) continue;
            const auto comparison = condition.GetComparisonType();
            if (comparison != duckdb::ExpressionType::COMPARE_EQUAL &&
                comparison != duckdb::ExpressionType::COMPARE_NOT_DISTINCT_FROM) continue;
            const auto &left = condition.GetLHS();
            const auto &right = condition.GetRHS();
            const auto &type=left.GetReturnType();
            if (!native_join_hash_type(type,broad_join_keys) || type != right.GetReturnType()) continue;
            auto lhs = field(*op.children[0], left), rhs = field(*op.children[1], right);
            if (!lhs || !rhs) continue;
            if (requirements.children[0].kind != NativeDistributionKind::Hash) {
                requirements.children[0] = {NativeDistributionKind::Hash, buckets, lhs};
                requirements.children[1] = {NativeDistributionKind::Hash, buckets, rhs};
            }
            if (!composite_join_keys) break;
            requirements.children[0].key_fields.push_back(*lhs);
            requirements.children[1].key_fields.push_back(*rhs);
        }
    }
    if(op.type==O::LOGICAL_WINDOW && op.children.size()==1 && !op.expressions.empty()) {
        const duckdb::BoundWindowExpression *first=nullptr;bool compatible=true,ordinary=true;
        for(const auto &expression:op.expressions) {
            if(expression->GetExpressionClass()!=duckdb::ExpressionClass::BOUND_WINDOW){compatible=false;break;}
            const auto &window=expression->Cast<duckdb::BoundWindowExpression>();
            if(window.AggregateFunction() && window.AggregateFunction()->GetName().GetIdentifierName()=="combine_aggr")ordinary=false;
            if(!first)first=&window;
            else compatible=compatible && first->PartitionsAreEquivalent(window);
        }
        if(compatible && first && !first->Partitions().empty()) {
            if(composite_window_keys && ordinary && first->Partitions().size()>1) {
                std::vector<uint32_t> keys;
                for(const auto &key:first->Partitions()) {
                    const auto index=field(*op.children[0],*key);
                    if(key->GetReturnType().IsAggregateState() || !native_join_hash_type(key->GetReturnType(),true) || !index) {keys.clear();break;}
                    keys.push_back(*index);
                }
                if(!keys.empty()) requirements.children[0]={NativeDistributionKind::Hash,buckets,keys.front(),std::move(keys)};
            }
            // Unsupported tuples keep the existing legal single-key route.
            // Native Window still compares every logical partition key.
            if(requirements.children[0].kind!=NativeDistributionKind::Hash) for (const auto &key : first->Partitions()) {
                if (key->GetReturnType().IsAggregateState() || !native_join_hash_type(key->GetReturnType(),true)) continue;
                const auto index=field(*op.children[0],*key);
                if (!index) continue;
                requirements.children[0]={NativeDistributionKind::Hash,buckets,index};
                break;
            }
        }
    }
    if ((op.type==O::LOGICAL_INTERSECT || op.type==O::LOGICAL_EXCEPT) && op.children.size()==2 &&
        !op.types.empty() && op.children[0]->types==op.types && op.children[1]->types==op.types) {
        // Both sides share the existing 10000-key protocol budget.
        if(composite_set_keys && op.types.size()>1 && op.types.size()<=5000) {
            std::vector<uint32_t> keys;
            for(uint32_t i=0;i<op.types.size();++i) {
                if(op.types[i].IsAggregateState() || !native_join_hash_type(op.types[i],true)){keys.clear();break;}
                keys.push_back(i);
            }
            if(!keys.empty())for(size_t side=0;side<2;++side)
                requirements.children[side]={NativeDistributionKind::Hash,buckets,keys.front(),keys};
        }
        if(requirements.children[0].kind!=NativeDistributionKind::Hash) for (uint32_t i=0;i<op.types.size();++i) {
            if (op.types[i].IsAggregateState() || !native_join_hash_type(op.types[i],true)) continue;
            requirements.children[0]={NativeDistributionKind::Hash,buckets,i};
            requirements.children[1]={NativeDistributionKind::Hash,buckets,i};
            break;
        }
    }
    if(op.type==O::LOGICAL_DISTINCT && op.children.size()==1) {
        const auto &distinct=op.Cast<duckdb::LogicalDistinct>();
        std::set<uint32_t> fields;
        bool full=distinct.distinct_type==duckdb::DistinctType::DISTINCT && !distinct.order_by &&
            distinct.distinct_targets.size()==op.children[0]->types.size() && !distinct.distinct_targets.empty();
        for(const auto &target:distinct.distinct_targets) {
            const auto index=field(*op.children[0],*target);
            full=full && index && fields.insert(index.value_or(0)).second;
        }
        const bool ordered=distinct.distinct_type==duckdb::DistinctType::DISTINCT_ON &&
            !distinct.distinct_targets.empty() && !op.HasSideEffects() && !op.HasVolatileExpressions() &&
            std::all_of(distinct.distinct_targets.begin(),distinct.distinct_targets.end(),[&](const auto &target){return bool(field(*op.children[0],*target));});
        if(full || ordered) {
            if(composite_distinct_keys && distinct.distinct_targets.size()>1) {
                std::vector<uint32_t> keys;
                for(const auto &target:distinct.distinct_targets) {
                    const auto index=field(*op.children[0],*target);
                    if(target->GetReturnType().IsAggregateState() || !native_join_hash_type(target->GetReturnType(),true) || !index) {keys.clear();break;}
                    keys.push_back(*index);
                }
                if(!keys.empty()) requirements.children[0]={NativeDistributionKind::Hash,buckets,keys.front(),std::move(keys)};
            }
            if(requirements.children[0].kind!=NativeDistributionKind::Hash) for (const auto &key : distinct.distinct_targets) {
                if (key->GetReturnType().IsAggregateState() || !native_join_hash_type(key->GetReturnType(),true)) continue;
                const auto index=field(*op.children[0],*key);
                if (!index) continue;
                requirements.children[0]={NativeDistributionKind::Hash,buckets,index};
                break;
            }
        }
    }
    if(op.type==O::LOGICAL_AGGREGATE_AND_GROUP_BY && op.children.size()==1) {
        const auto &aggregate=op.Cast<duckdb::LogicalAggregate>();
        bool ordinary=!aggregate.groups.empty() && aggregate.grouping_functions.empty() && aggregate.grouping_sets.size()<=1;
        if(ordinary && !aggregate.grouping_sets.empty()) {
            const auto &set=aggregate.grouping_sets[0];ordinary=set.size()==aggregate.groups.size();
            for(size_t i=0;i<aggregate.groups.size();++i)ordinary=ordinary && set.count(duckdb::ProjectionIndex(i));
        }
        if(ordinary) {
            const auto &group=*aggregate.groups[0];
            const auto &type=group.GetReturnType();
            // Complex types are outside the public native source schema; collated text needs its normalized key.
            const auto id=type.id();
            const bool supported=integral(type) || (native_routing_value_type(type) && !type.IsAggregateState()) || id==duckdb::LogicalTypeId::BOOLEAN || id==duckdb::LogicalTypeId::DECIMAL ||
                id==duckdb::LogicalTypeId::FLOAT || id==duckdb::LogicalTypeId::DOUBLE ||
                (id==duckdb::LogicalTypeId::VARCHAR && duckdb::StringType::GetCollation(type).empty()) ||
                id==duckdb::LogicalTypeId::DATE || id==duckdb::LogicalTypeId::TIMESTAMP || id==duckdb::LogicalTypeId::TIMESTAMP_TZ ||
                id==duckdb::LogicalTypeId::TIME || id==duckdb::LogicalTypeId::UUID || id==duckdb::LogicalTypeId::BLOB;
            const auto key=field(*op.children[0],group);
            if(supported && key)requirements.children[0]={NativeDistributionKind::Hash,buckets,key};
        }
    }
    if(native_partial_aggregate(op) && op.children.size()==1)requirements.children[0]={NativeDistributionKind::Any,1,{}};
    result.push_back(std::move(requirements));
    for (uint32_t i = 0; i < op.children.size(); ++i) {
        path.push_back(i);
        visit(*op.children[i], buckets, path, result, broad_join_keys, composite_join_keys, composite_window_keys, composite_distinct_keys, composite_set_keys, ordered_mark);
        path.pop_back();
    }
}
} // namespace
bool native_join_hash_type(const duckdb::LogicalType &type,bool broad) {
    if(integral(type))return true;
    if(!broad)return false;
    using T=duckdb::LogicalTypeId;const auto id=type.id();
    return id==T::BOOLEAN || id==T::DECIMAL || id==T::FLOAT || id==T::DOUBLE ||
        (id==T::VARCHAR && duckdb::StringType::GetCollation(type).empty()) ||
        id==T::DATE || id==T::TIME || id==T::TIMESTAMP || id==T::TIMESTAMP_TZ || id==T::UUID || id==T::BLOB;
}
std::vector<NativeOperatorRequirements> native_distribution_requirements(
    duckdb::LogicalOperator &root, uint32_t buckets, bool broad_join_keys, bool composite_join_keys, bool composite_window_keys, bool composite_distinct_keys, bool composite_set_keys, bool ordered_mark) {
    if (!buckets || buckets > 4096) throw std::invalid_argument("native distribution: invalid bucket count");
    std::vector<NativeOperatorRequirements> result;
    std::vector<uint32_t> path;
    visit(root, buckets, path, result, broad_join_keys, composite_join_keys, composite_window_keys, composite_distinct_keys, composite_set_keys, ordered_mark);
    return result;
}
std::optional<uint32_t> native_partitioned_group_key(duckdb::LogicalOperator &root, uint32_t buckets) {
    if (!buckets || buckets > 4096) throw std::invalid_argument("native distribution: invalid bucket count");
    const auto proof = partitioned_fields(root, buckets);
    if (!proof.grouped || proof.fields.empty()) return {};
    return proof.fields.front();
}
} // namespace lemo
