// A scalar-cardinality guard is part of its closed evaluation domain. Inspect
// only this operator's expressions: an ordinary Project/Filter above a closed
// child remains an explicit physical node rather than swallowing the subtree.
bool owns_subquery_expression(d::LogicalOperator &op) {
    bool found = false;
    d::LogicalOperatorVisitor::EnumerateExpressions(op, [&](d::unique_ptr<d::Expression> *expression) {
        d::ExpressionIterator::EnumerateExpression(*expression, [&](d::Expression &value) {
            if (value.GetExpressionClass() == d::ExpressionClass::BOUND_AGGREGATE) {
                const auto &call = value.Cast<d::BoundAggregateExpression>();
                if (call.Function().GetName().GetIdentifierName() == "first") {
                    require(call.GetChildren().size() == 1 &&
                        call.GetReturnType() == call.GetChildren()[0]->GetReturnType() &&
                        !call.IsDistinct() && !call.GetFilter() && !call.GetOrderBys(),
                        "native scalar FIRST signature");
                    found = true;
                }
            }
            if (value.GetExpressionClass() != d::ExpressionClass::BOUND_FUNCTION) return;
            const auto &call = value.Cast<d::BoundFunctionExpression>();
            if (call.Function().GetName().GetIdentifierName() != "error" || call.GetChildren().size() != 1 ||
                call.GetChildren()[0]->GetExpressionClass() != d::ExpressionClass::BOUND_CONSTANT) return;
            const auto &message = call.GetChildren()[0]->Cast<d::BoundConstantExpression>().GetValue();
            if (message.type() != d::LogicalType::VARCHAR || message.IsNull()) return;
            const auto text = message.GetValue<d::string>();
            if (text.rfind("More than one row returned by a subquery", 0) != 0) return;
            require(text ==
                "More than one row returned by a subquery used as an expression - scalar subqueries can only return a single row.\n\nUse \"SET scalar_subquery_error_on_multiple_rows=false\" to revert to previous behavior of returning a random row.",
                "native scalar error identity");
            found = true;
        });
    });
    return found;
}

// Proofs for the closed grouping region's public output. These come from
// known expression semantics, not the caller's requested NOT NULL metadata.
bool closed_grouping_nonnull(const Expression &expression, const NativeQueryBlock &block) {
    if (!expression) return false;
    if (expression->kind == ExpressionKind::Cast && expression->children.size() == 1)
        return closed_grouping_nonnull(expression->children.front(), block);
    if (expression->kind != ExpressionKind::Scalar) return false;
    if (expression->name == "__cspark_native_grouping") return true;
    if (expression->name != "__cspark_native_aggregate" || !expression->children.empty() ||
        expression->integer <= 0 || static_cast<uint64_t>(expression->integer) > block.aggregates.size()) return false;
    const auto &aggregate = block.aggregates[static_cast<size_t>(expression->integer - 1)];
    return aggregate.function == "count" || aggregate.function == "count_star";
}

// Included in the session implementation: only explicitly recognized native
// subquery closures use this path. Every external source/shared-read occurrence
// is a separate physical input; the closed DuckDB domain is evaluated once.
p::OutputRef closed_subquery(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
                             const std::vector<uint32_t> &path,
                             const NativeQueryBlock *grouping = nullptr) {
    struct Leaf {
        std::vector<uint32_t> path;
        p::OutputRef producer;
        NativeFragmentSource proxy;
    };
    std::vector<Leaf> leaves;
    p::SubqueryMode mode = p::SubqueryMode::Scalar;
    bool has_mark = false;
    std::function<void(d::LogicalOperator &, std::vector<uint32_t>)> collect =
        [&](d::LogicalOperator &node, std::vector<uint32_t> position) {
            if (position.size() > 256 || path.size() + position.size() > 256)
                unavailable("closed subquery region depth limit");
            if (node.type == d::LogicalOperatorType::LOGICAL_DELIM_JOIN || node.type == d::LogicalOperatorType::LOGICAL_DELIM_GET)
                mode = p::SubqueryMode::Delim;
            if (node.type == d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
                node.type == d::LogicalOperatorType::LOGICAL_DELIM_JOIN) {
                const auto type = node.Cast<d::LogicalComparisonJoin>().join_type;
                has_mark = has_mark || type == d::JoinType::MARK;
                if (mode != p::SubqueryMode::Delim) {
                    if (type == d::JoinType::MARK) mode = p::SubqueryMode::Mark;
                    else if (type == d::JoinType::SINGLE && mode != p::SubqueryMode::Mark) mode = p::SubqueryMode::Single;
                }
            }
            const bool external_source = node.type == d::LogicalOperatorType::LOGICAL_GET && !native_generator_graph(node);
            const bool external_shared = node.type == d::LogicalOperatorType::LOGICAL_CTE_REF &&
                shared_ctes.count(node.Cast<d::LogicalCTERef>().cte_index.index);
            if (external_source || external_shared) {
                auto source_path = path; source_path.insert(source_path.end(), position.begin(), position.end());
                const auto producer = external_source ? source(node, draft, source_path) :
                    *build_shared(node, draft, source_path);
                NativeFragmentSource proxy;
                require(next_proxy && next_proxy <= 128, "closed subquery proxy budget");
                proxy.port = next_proxy++;
                proxy.identity = "physical-closed-input-" + std::to_string(session.value) + "-" + std::to_string(proxy.port);
                for (size_t i = 0; i < node.types.size(); ++i) {
                    proxy.names.push_back("__physical_input_" + std::to_string(i));
                    proxy.types.push_back(node.types[i]);
                }
                register_native_fragment_source(*connection, proxy);
                leaves.push_back({std::move(position), producer, std::move(proxy)});
                return;
            }
            for (size_t i = 0; i < node.children.size(); ++i) {
                auto child = position; child.push_back(i); collect(*node.children[i], std::move(child));
            }
        };
    collect(op, {});
    if (leaves.empty() && grouping) unavailable("source-free GroupingSets input is not connected");
    if (grouping && (leaves.size() != 1 || grouping->inputs.size() != 1 ||
        !grouping->inputs.front().source || grouping->inputs.front().query ||
        grouping->grouping_sets.empty()))
        unavailable("closed GroupingSets requires one direct source and explicit set occurrences");
    p::Columns columns;
    const auto types = public_types(op.types);
    if (grouping)
        require(grouping->projections.size() == types.size() && grouping->output_schema.size() == types.size(),
            "closed GroupingSets output signature width differs");
    for (size_t i = 0; i < types.size(); ++i) {
        // Keep the public descriptor exact even if COUNT/GROUPING internally
        // prove a stronger guarantee. A requested NOT NULL still needs proof.
        const bool nonnull = grouping && !grouping->output_schema[i].nullable &&
            closed_grouping_nonnull(grouping->projections[i].expression, *grouping);
        columns.push_back({allocate_id<p::ValueId>(next_value), "__closed_" + std::to_string(i),
            types[i], !nonnull, p::ValueRole::Business, comparison(op.types[i])});
    }
    const auto ref = region_id();
    p::NodeDescription description{allocate_id<p::NodeId>(next_node), {}, {output(columns)}, {ref},
        {{}, grouping ? "closed GroupingSets complete source domain" : "closed native subquery complete source domain"}};
    NativeRegionInfo info{ref, description.id, op.GetName(), path, description.outputs, {}, {}};
    info.source_leaf_inputs = true;
    info.independent_evaluation = leaves.empty();
    d::vector<d::unique_ptr<d::QueryNode>> queries;
    for (size_t side = 0; side < leaves.size(); ++side) {
        const auto &leaf = leaves[side];
        p::InputPort input; input.port = side; input.producer = leaf.producer;
        input.columns = draft.plan().output(leaf.producer).columns; input.domain = p::ConsumptionDomain::Complete;
        for (size_t i = 0; i < input.columns.size(); ++i)
            input.bindings.push_back({static_cast<uint32_t>(i), static_cast<uint32_t>(i), input.columns[i].value});
        description.inputs.push_back(input);
        info.inputs.push_back({input.port, input.producer, leaf.proxy});
        queries.push_back(connection->TableFunction(native_source_function(leaf.proxy.port))->GetQueryNode());
    }
    NativeLogicalPlan body;
    connection->context->RunFunctionInTransaction([&] {
        auto binder = d::Binder::CreateBinder(*connection->context);
        d::LogicalPlanStatement statement(op.Copy(*connection->context));
        auto bound = binder->Bind(static_cast<d::SQLStatement &>(statement));
        d::ColumnBindingReplacer replacements;
        for (size_t side = 0; side < leaves.size(); ++side) {
            auto *target = &bound.plan;
            for (auto index : leaves[side].path) target = &(*target)->children[index];
            const auto before = (*target)->GetColumnBindings();
            auto child_binder = d::Binder::CreateBinder(*connection->context, binder.get());
            auto child = child_binder->Bind(*queries[side]); child.plan->ResolveOperatorTypes();
            const auto after = child.plan->GetColumnBindings();
            require(before.size() == after.size(), "closed subquery source width differs");
            replacements.AddReplacements(before, after);
            const auto &input = description.inputs[side];
            for (size_t i = 0; i < after.size(); ++i)
                info.bindings.push_back({ref, {input.producer, static_cast<uint32_t>(i), input.columns[i].value},
                    after[i], before[i], NativeBindingDirection::Input, input.port, static_cast<uint32_t>(i)});
            *target = std::move(child.plan);
        }
        replacements.VisitOperator(*bound.plan);
        bound.plan->ResolveOperatorTypes();
        d::Planner::VerifyPlan(*connection->context, bound.plan);
        body = native_plan(std::move(bound.plan), columns);
    });
    remember(std::move(info), std::move(body), op.GetColumnBindings());
    const p::OutputRef result{description.id, 0};
    if (grouping) {
        p::GroupingSetsSpec spec;
        spec.aggregate.computation = ref;
        spec.aggregate.buckets = 1;
        spec.sets = grouping->grouping_sets; // Preserve order and duplicate occurrences.
        const auto producer = leaves.front().producer;
        const auto &input_columns = description.inputs.front().columns;
        const auto same_column = [](const Expression &left, const Expression &right) {
            return left && right && left->kind == ExpressionKind::Column && right->kind == ExpressionKind::Column &&
                left->relation_id == right->relation_id && left->column_id == right->column_id &&
                left->type == right->type;
        };
        for (const auto &group : grouping->groups) {
            if (!group || group->kind != ExpressionKind::Column)
                unavailable("closed GroupingSets requires a direct materialized group column");
            std::optional<size_t> ordinal;
            for (size_t i = 0; i < input_columns.size(); ++i) {
                if (input_columns[i].name != group->name) continue;
                require(!ordinal, "closed GroupingSets source field name is ambiguous");
                require(input_columns[i].type == group->type, "closed GroupingSets group type differs from source");
                ordinal = i;
            }
            if (!ordinal) unavailable("closed GroupingSets group is absent from its source projection");
            spec.aggregate.groups.push_back({producer, static_cast<uint32_t>(*ordinal), input_columns[*ordinal].value});
        }
        std::function<void(const Expression &)> grouping_functions = [&](const Expression &expression) {
            if (!expression) return;
            if (expression->kind == ExpressionKind::Scalar && expression->name == "__cspark_native_grouping") {
                std::vector<uint32_t> keys;
                for (const auto &argument : expression->children) {
                    std::optional<uint32_t> found;
                    for (size_t i = 0; i < grouping->groups.size(); ++i)
                        if (same_column(argument, grouping->groups[i])) { found = static_cast<uint32_t>(i); break; }
                    if (!found) unavailable("closed GROUPING argument is not a direct group key");
                    keys.push_back(*found);
                }
                spec.grouping_functions.push_back(std::move(keys));
            }
            for (const auto &child : expression->children) grouping_functions(child);
        };
        require(grouping->projections.size() == columns.size(), "closed GroupingSets public projection width differs");
        for (size_t slot = 0; slot < grouping->projections.size(); ++slot) {
            const auto &expression = grouping->projections[slot].expression;
            for (const auto &group : grouping->groups)
                if (same_column(expression, group)) {
                    spec.synthetic_null_outputs.push_back(columns[slot].value);
                    break;
                }
            grouping_functions(expression);
        }
        grouping_functions(grouping->having);
        for (const auto &order : grouping->order) grouping_functions(order.expression);
        regions.at(ref.region).info.grouping_sets = spec;
        draft.add_node(std::make_unique<p::GroupingSetsAggregateNode>(description, std::move(spec)));
    } else {
        p::ClosedSubquerySpec spec; spec.mode = mode; spec.computation = ref;
        spec.null_aware = has_mark; spec.reject_multiple_rows = true;
        spec.independent_evaluation = leaves.empty();
        draft.add_node(std::make_unique<p::ClosedSubqueryNode>(description, std::move(spec)));
    }
    return result;
}

p::OutputRef build_closed_grouping(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
                                    const std::vector<uint32_t> &path, const NativeQueryBlock &block) {
    return closed_subquery(op, draft, path, &block);
}
