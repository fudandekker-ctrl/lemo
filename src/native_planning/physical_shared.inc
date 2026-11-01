// Included inside NativePlanningSession::Impl. The materialized CTE body is
// compiled once, and every native CTE reference gets an explicit occurrence.
struct SharedCTEBinding {
    p::SharedId shared;
    p::OutputRef producer;
    uint64_t next_occurrence = 1;
};
uint64_t next_shared = 1;
std::map<uint64_t, SharedCTEBinding> shared_ctes;

p::NodeDescription shared_description(p::OutputRef producer, p::Columns columns,
                                     p::DraftPhysicalPlan &draft, p::InputKind kind,
                                     const std::string &reason) {
    p::NodeDescription description;
    description.id = allocate_id<p::NodeId>(next_node);
    description.outputs = {output(std::move(columns))};
    description.logical.reason = reason;
    p::InputPort input;
    input.port = 0;
    input.producer = producer;
    input.kind = kind;
    input.columns = draft.plan().output(producer).columns;
    for (size_t i = 0; i < input.columns.size(); ++i)
        input.bindings.push_back({static_cast<uint32_t>(i), static_cast<uint32_t>(i), input.columns[i].value});
    description.inputs.push_back(std::move(input));
    return description;
}

std::optional<p::OutputRef> build_shared(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
                                        const std::vector<uint32_t> &path) {
    if (op.type == d::LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
        auto &cte = op.Cast<d::LogicalMaterializedCTE>();
        require(op.children.size() == 2, "materialized CTE requires producer and continuation");
        if (!cte.correlated_columns.empty())
            unavailable("correlated materialized CTE requires an explicitly closed domain");
        const auto index = cte.table_index.index;
        require(!shared_ctes.count(index), "materialized CTE index has multiple producers");
        auto producer_path = path;
        producer_path.push_back(0);
        const auto producer = build(*op.children[0], draft, std::move(producer_path));
        require(draft.plan().output(producer).columns.size()==op.children[0]->types.size(),
            "CTE producer physical/native width differs: " + std::to_string(draft.plan().output(producer).columns.size()) +
            "/" + std::to_string(op.children[0]->types.size()));
        auto description = shared_description(producer, draft.plan().output(producer).columns,
            draft, p::InputKind::Data, "native materialized CTE " + cte.ctename.GetIdentifierName());
        const auto shared = allocate_id<p::SharedId>(next_shared);
        const p::OutputRef boundary{description.id, 0};
        auto boundary_node = std::make_unique<p::SharedBoundaryNode>(std::move(description), p::SharedSpec{shared, true});
        freeze_computation(*boundary_node); draft.add_node(std::move(boundary_node));
        shared_ctes.emplace(index, SharedCTEBinding{shared, boundary, 1});
        auto consumer_path = path;
        consumer_path.push_back(1);
        const auto result = build(*op.children[1], draft, std::move(consumer_path));
        if (shared_ctes.at(index).next_occurrence == 1)
            unavailable("materialized CTE without a retained read requires an explicit evaluation boundary");
        // DuckDB's materialized CTE wrapper returns the continuation's bindings;
        // it is not another computation over the producer and continuation.
        return result;
    }
    if (op.type != d::LogicalOperatorType::LOGICAL_CTE_REF) return std::nullopt;
    auto &ref = op.Cast<d::LogicalCTERef>();
    require(op.children.empty(), "CTE reference cannot have children");
    if (ref.is_recurring || ref.correlated_columns)
        unavailable("recursive or correlated CTE read requires an explicitly supported domain");
    const auto found = shared_ctes.find(ref.cte_index.index);
    if (found == shared_ctes.end())
        unavailable("CTE reference has no preceding materialized producer");
    auto &binding = found->second;
    auto columns = draft.plan().output(binding.producer).columns;
    const auto types = boundary_types(op);
    require(types.size() == columns.size(),
        "CTE read width differs from its materialized producer: " + std::to_string(types.size()) + "/" + std::to_string(columns.size()));
    for (size_t i = 0; i < columns.size(); ++i) {
        require(types[i].EqualsIncludingCollation(columns[i].type) &&
            comparison(op.types[i]).domain == columns[i].comparison.domain &&
            comparison(op.types[i]).collation == columns[i].comparison.collation,
            "CTE read type or comparison differs from its materialized producer");
        // DuckDB CTERefPruner compacts types and bindings but retains bound_columns.
        // Execution identity comes from the compact slot; retain producer labels.
    }
    require(binding.next_occurrence && binding.next_occurrence < std::numeric_limits<uint64_t>::max(),
        "shared CTE occurrence identity exhausted");
    const auto occurrence = binding.next_occurrence++;
    // Every CTE reference is a distinct relation binding. Equal source columns
    // remain equal within this occurrence, but not across independently read rows.
    std::map<p::ValueId, p::ValueId> read_values;
    for (size_t i = 0; i < columns.size(); ++i) {
        auto &column = columns[i];
        const auto source_value = column.value;
        auto found_value = read_values.find(source_value);
        if (found_value == read_values.end())
            found_value = read_values.emplace(source_value, allocate_id<p::ValueId>(next_value)).first;
        column.value = found_value->second;
        const auto inserted = computational_types.emplace(column.value, op.types[i]);
        require(inserted.second || inserted.first->second.EqualsIncludingCollation(op.types[i]),
            "CTE occurrence changes computational type");
    }
    auto description = shared_description(binding.producer, std::move(columns), draft,
        p::InputKind::Shared, "native materialized CTE read occurrence " + std::to_string(occurrence));
    const p::OutputRef result{description.id, 0};
    auto read_node = std::make_unique<p::SharedReadNode>(std::move(description), p::SharedReadSpec{binding.shared, occurrence});
    freeze_computation(*read_node); draft.add_node(std::move(read_node));
    // Materialization has no cross-Stage row-order proof. In particular, do not
    // copy the producer's semantic_order into this newly bound CTE occurrence.
    return result;
}
