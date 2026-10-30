// Included after physical_subquery.inc inside NativePlanningSession::Impl.
// DuckDB v2.0.0 GroupingSetsOptimizer::TryRewriteGroupingSets owns this
// export/combine/finalize cascade. Its aggregate states are private values,
// never a public task Schema or a user-visible shared materialization.
bool contains_private_aggregate_state(d::LogicalOperator &root) {
    for (const auto &type : root.types) if (type.IsAggregateState()) return true;
    bool found = false;
    d::LogicalOperatorVisitor::EnumerateExpressions(root, [&](d::unique_ptr<d::Expression> *expression) {
        d::ExpressionIterator::EnumerateExpression(*expression, [&](d::Expression &value) {
            found = found || value.GetReturnType().IsAggregateState();
        });
    });
    if (found) return true;
    for (auto &child : root.children) if (contains_private_aggregate_state(*child)) return true;
    return false;
}

bool private_grouping_state_family(d::LogicalOperator &root) {
    using K = d::LogicalOperatorType;
    // The CTE owner is the finite boundary. Do not absorb an outer Window,
    // Filter, Project, Sort or Limit merely because it contains private state.
    if (root.type != K::LOGICAL_MATERIALIZED_CTE || root.children.size() != 2 ||
        !contains_private_aggregate_state(root)) return false;
    if (!closed_input(root, true, true)) return false;
    size_t exports = 0, combines = 0, finalizers = 0, unions = 0;
    bool valid = true;
    std::function<void(d::LogicalOperator &)> inspect = [&](d::LogicalOperator &node) {
        if (!valid) return;
        if (node.type == K::LOGICAL_UNION) {
            if (!node.Cast<d::LogicalSetOperation>().setop_all) { valid = false; return; }
            ++unions;
        }
        // Only the optimizer's relational cascade may carry state. Ordinary
        // business-typed input subtrees remain independent finite domains.
        if (contains_private_aggregate_state(node)) {
            switch (node.type) {
            case K::LOGICAL_MATERIALIZED_CTE: case K::LOGICAL_CTE_REF:
            case K::LOGICAL_AGGREGATE_AND_GROUP_BY: case K::LOGICAL_PROJECTION:
            case K::LOGICAL_UNION: break;
            default: valid = false; return;
            }
        }
        d::LogicalOperatorVisitor::EnumerateExpressions(node, [&](d::unique_ptr<d::Expression> *expression) {
            d::ExpressionIterator::EnumerateExpression(*expression, [&](d::Expression &value) {
                if (value.GetExpressionClass() == d::ExpressionClass::BOUND_AGGREGATE &&
                    value.GetReturnType().IsAggregateState()) {
                    const auto &call = value.Cast<d::BoundAggregateExpression>();
                    if (call.StateExportMode() == d::AggregateStateExportMode::STATE_EXPORT) ++exports;
                    else if (call.Function().GetName().GetIdentifierName() == "combine_aggr" &&
                        call.GetChildren().size() == 1 &&
                        call.GetChildren().front()->GetReturnType() == call.GetReturnType()) ++combines;
                    else valid = false;
                } else if (value.GetExpressionClass() == d::ExpressionClass::BOUND_FUNCTION) {
                    const auto &call = value.Cast<d::BoundFunctionExpression>();
                    bool state_argument = false;
                    for (const auto &argument : call.GetChildren())
                        state_argument = state_argument || argument->GetReturnType().IsAggregateState();
                    if (state_argument) {
                        if (call.Function().GetName().GetIdentifierName() == "finalize" &&
                            call.GetChildren().size() == 1 && !call.GetReturnType().IsAggregateState()) ++finalizers;
                        else valid = false;
                    }
                } else if (value.GetReturnType().IsAggregateState() &&
                    value.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF) valid = false;
            });
        });
        for (auto &child : node.children) inspect(*child);
    };
    inspect(root);
    return valid && exports && combines && finalizers && unions;
}

std::optional<p::OutputRef> build_private_states(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
                                               const std::vector<uint32_t> &path) {
    if (!private_grouping_state_family(op)) return std::nullopt;
    return closed_subquery(op, draft, path, nullptr, true);
}
