// Included after row_local. This proves only a candidate filter, never a
// complete window domain. Recomputed when restoring the actual native tree.
bool window_candidate_graph(d::LogicalOperator &root) {
    auto *node=&root;auto wanted=root.GetColumnBindings();
    if(!native_window_limit::projections(node,wanted) || node->type!=d::LogicalOperatorType::LOGICAL_FILTER ||
        node->children.size()!=1 || node->expressions.size()!=1)return false;
    const auto &predicate=*node->expressions[0];
    if(predicate.GetExpressionType()!=d::ExpressionType::COMPARE_LESSTHANOREQUALTO)return false;
    const auto bound=native_window_limit::upper_bound(predicate);if(!bound)return false;
    auto rank=bound->binding;node=node->children[0].get();
    wanted.push_back(rank);
    if(!native_window_limit::projections(node,wanted) || node->type!=d::LogicalOperatorType::LOGICAL_WINDOW ||
        node->children.size()!=1 || node->expressions.empty())return false;
    rank=wanted.back();wanted.pop_back();
    const auto inputs=node->children[0]->GetColumnBindings();
    if(wanted!=inputs)return false; // No computed output, hidden rank or lost input occurrence.
    const auto outputs=node->GetColumnBindings();
    if(std::find(outputs.begin()+inputs.size(),outputs.end(),rank)==outputs.end())return false;
    const d::BoundWindowExpression *first=nullptr;
    for(const auto &e:node->expressions) {
        if(e->GetExpressionClass()!=d::ExpressionClass::BOUND_WINDOW)return false;
        const auto &window=e->Cast<d::BoundWindowExpression>();
        if(!native_window_limit::ranking(window))return false;
        if(first) {
            if(!native_window_limit::same_keys(*first,window))return false;
        } else first=&window;
    }
    auto *input=node->children[0].get();auto source_slots=input->GetColumnBindings();
    if(!native_window_limit::projections(input,source_slots) || input->type!=d::LogicalOperatorType::LOGICAL_GET ||
        !input->children.empty() || !input->expressions.empty() || input->Cast<d::LogicalGet>().table_filters.HasFilters())return false;
    std::vector<uint32_t> ports;
    return row_local(*input,ports) && ports.size()==1;
}
