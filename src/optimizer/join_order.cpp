#include "cspark/optimizer/physical.hpp"
#include <algorithm>

namespace cspark::physical {
namespace {
void join_conjuncts(const Expression &expression, std::vector<Expression> &terms) {
    if (!expression) return;
    if (expression->kind == ExpressionKind::And) {
        for (const auto &child : expression->children) join_conjuncts(child, terms);
    } else {
        terms.push_back(expression);
    }
}

Expression join_conjunction(std::vector<Expression> terms) {
    if (terms.empty()) return {};
    if (terms.size() == 1) return std::move(terms.front());
    return std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::And, {TypeKind::Boolean}, true, 0, 0, {}, {}, 0, std::move(terms)});
}

struct JoinEdge {
    Expression predicate;
    uint32_t left;
    uint32_t right;
    bool equality;
};

std::optional<JoinEdge> local_join_edge(const Expression &term, size_t inputs) {
    if (term->kind != ExpressionKind::Compare || term->children.size() != 2) return {};
    const auto &left = *term->children[0];
    const auto &right = *term->children[1];
    if (left.kind != ExpressionKind::Column || right.kind != ExpressionKind::Column ||
        !left.relation_id || left.relation_id > inputs || !right.relation_id ||
        right.relation_id > inputs || left.relation_id == right.relation_id ||
        left.type != right.type) return {};
    return JoinEdge{term, left.relation_id, right.relation_id, term->name == "="};
}

// One bounded candidate using only explicit Inner Join edges. Source IDs and
// lexical bindings stay stable. Keep other WHERE terms on their original owner.
bool prefer_equality_edges(NativeQueryBlock &block) {
    const auto count = block.inputs.size();
    if (block.kind != NativeQueryKind::Select || count < 3 || count > 32 ||
        !block.join_root || block.joins.size() != 2 * count - 1 || !block.subqueries.empty()) return false;
    std::vector<JoinEdge> edges;
    for (const auto &join : block.joins) {
        if (join.source) continue;
        if (join.kind != NativeJoinKind::Inner) return false;
        std::vector<Expression> terms;
        join_conjuncts(join.condition, terms);
        for (const auto &term : terms) {
            if (term->kind == ExpressionKind::BooleanLiteral && term->integer == 1) continue;
            const auto edge = local_join_edge(term, count);
            if (!edge) return false;
            edges.push_back(*edge);
        }
    }
    std::vector<Expression> filters, remaining;
    join_conjuncts(block.filter, filters);
    for (const auto &filter : filters) {
        if (const auto edge = local_join_edge(filter, count)) edges.push_back(*edge);
        else remaining.push_back(filter);
    }
    if (remaining.size() > 10000 || edges.size() > 10000) return false;
    if (std::none_of(edges.begin(), edges.end(), [](const auto &edge) { return !edge.equality; })) return false;

    std::vector<bool> selected(count + 1);
    selected[1] = true;
    std::vector<NativeJoinNode> joins{{1, 0, 0, NativeJoinKind::Inner, {}}};
    uint32_t root = 1;
    for (size_t joined = 1; joined < count; ++joined) {
        uint32_t next = 0;
        for (const auto &edge : edges) {
            if (!edge.equality || selected[edge.left] == selected[edge.right]) continue;
            const auto candidate = selected[edge.left] ? edge.right : edge.left;
            if (!next || candidate < next) next = candidate;
        }
        if (!next) return false;
        std::vector<Expression> predicates;
        for (const auto &edge : edges) {
            if ((edge.left == next && selected[edge.right]) ||
                (edge.right == next && selected[edge.left])) predicates.push_back(edge.predicate);
        }
        selected[next] = true;
        joins.push_back({next, 0, 0, NativeJoinKind::Inner, {}});
        joins.push_back({0, root, static_cast<uint32_t>(joins.size()), NativeJoinKind::Inner,
                         join_conjunction(std::move(predicates))});
        root = static_cast<uint32_t>(joins.size());
    }
    block.joins = std::move(joins);
    block.join_root = root;
    block.filter = join_conjunction(std::move(remaining));
    return true;
}

} // namespace

JoinOrderCost estimate_join_order_cost(const JoinOrderStatistics &statistics, uint32_t buckets,
                                      JoinStrategy strategy) {
    JoinOrderCost cost;
    for (const auto &join : statistics) {
        const auto left = join.left_rows * join.left_columns;
        const auto right = join.right_rows * join.right_columns;
        if (join.keyed) {
            ++cost.keyed;
            cost.pairs += join.left_rows + join.right_rows;
            cost.shuffle_values += strategy == JoinStrategy::BroadcastRight ? right * buckets : left + right;
        } else {
            ++cost.unkeyed;
            cost.pairs += join.left_rows * join.right_rows;
            cost.shuffle_values += right * buckets;
        }
        cost.shuffle_values += join.output_rows * join.output_columns;
    }
    return cost;
}

bool join_order_candidate_improves(const JoinOrderCost &current, const JoinOrderCost &candidate) {
    return candidate.pairs + candidate.shuffle_values < current.pairs + current.shuffle_values;
}

std::optional<NativeQuery> equality_join_order_candidate(const NativeQuery &query) {
    auto candidate = query;
    bool reordered = false;
    for (auto &block : candidate.native_blocks) reordered |= prefer_equality_edges(block);
    if (!reordered) return {};
    return candidate;
}
} // namespace cspark::physical
