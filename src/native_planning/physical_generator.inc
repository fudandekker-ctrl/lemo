// Included inside Impl. Spark v4.0.1 RangeExec partitions element positions;
// DuckDB v2.0.0 executes each inclusive BIGINT interval. No new runtime state.
size_t generator_split_budget=0;
void split_constant_generators(d::unique_ptr<d::LogicalOperator> &op, d::Binder &binder) {
    for (auto &child : op->children) split_constant_generators(child,binder);
    using K=d::LogicalOperatorType;
    if (buckets<=1 || op->type!=K::LOGICAL_GET || !native_generator_graph(*op)) return;
    auto &get=op->Cast<d::LogicalGet>();
    if (!get.projected_input.empty() || get.children.size()!=1 ||
        get.children.front()->type!=K::LOGICAL_PROJECTION) return;
    const auto &seed=get.children.front()->Cast<d::LogicalProjection>();
    if (seed.children.size()!=1 || seed.expressions.size()!=3) return;
    size_t branch_nodes=4;
    auto *one_row=seed.children.front().get();
    while (one_row->type==K::LOGICAL_PROJECTION && one_row->children.size()==1) {
        for (const auto &expression : one_row->expressions)
            if (expression->GetExpressionClass()!=d::ExpressionClass::BOUND_CONSTANT) return;
        ++branch_nodes; one_row=one_row->children.front().get();
    }
    if (one_row->type!=K::LOGICAL_DUMMY_SCAN) return;
    for (size_t i=0;i<get.projection_ids.size();++i)
        if (get.projection_ids[i].GetIndex()!=i || get.projection_ids.size()!=get.GetColumnIds().size()) return;
    int64_t values[3];
    for (size_t i=0;i<3;++i) {
        const auto &expression=*seed.expressions[i];
        if (expression.GetExpressionClass()!=d::ExpressionClass::BOUND_CONSTANT || expression.GetReturnType()!=d::LogicalType::BIGINT) return;
        const auto &value=expression.Cast<d::BoundConstantExpression>().GetValue();
        if (value.IsNull()) return;
        values[i]=value.GetValue<int64_t>();
    }
    const int64_t start=values[0], end=values[1], step=values[2];
    // Leave NULL/zero/empty behavior to the existing native implementation.
    if (!step || (step>0 && start>end) || (step<0 && start<end)) return;
    const d::hugeint_t first=start, last=end, increment=step;
    const auto cardinality=(last-first)/increment+d::hugeint_t(1);
    int64_t count;
    if (!d::Hugeint::TryCast<int64_t>(cardinality,count) || count<=1) return;
    // Bound static branch expansion by the existing 128-proxy compilation budget.
    const uint32_t parts=static_cast<uint32_t>(std::min<int64_t>(count,
        std::min<size_t>(std::min<uint32_t>(buckets,16),1+(generator_split_budget>=3?(generator_split_budget-3)/branch_nodes:0))));
    if (parts<=1) return;
    const auto original_bindings=get.GetColumnBindings();
    for (size_t i=0;i<original_bindings.size();++i)
        if (original_bindings[i]!=d::ColumnBinding(get.table_index,d::ProjectionIndex(i))) return;
    generator_split_budget-=(parts-1)*branch_nodes+3;
    const auto original_types=op->types;
    d::vector<d::unique_ptr<d::LogicalOperator>> branches;
    int64_t consumed=0;
    for (uint32_t part=0;part<parts;++part) {
        const auto length=count/parts+(part<static_cast<uint64_t>(count%parts));
        auto branch=op->Copy(*connection->context);
        auto &series=branch->Cast<d::LogicalGet>(); series.table_index=binder.GenerateTableIndex();
        auto &input=series.children.front()->Cast<d::LogicalProjection>(); input.table_index=binder.GenerateTableIndex();
        auto *one=input.children.front().get();
        while (one->type==K::LOGICAL_PROJECTION) {
            one->Cast<d::LogicalProjection>().table_index=binder.GenerateTableIndex(); one=one->children.front().get();
        }
        one->Cast<d::LogicalDummyScan>().table_index=binder.GenerateTableIndex();
        const auto low=d::Hugeint::Cast<int64_t>(first+increment*d::hugeint_t(consumed));
        const auto high=d::Hugeint::Cast<int64_t>(first+increment*d::hugeint_t(consumed+length-1));
        input.expressions[0]=d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(low));
        input.expressions[1]=d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(high));
        branch->ResolveOperatorTypes();
        const auto bindings=branch->GetColumnBindings();
        d::vector<d::unique_ptr<d::Expression>> fields;
        for (size_t i=0;i<bindings.size();++i) {
            d::unique_ptr<d::Expression> value=d::make_uniq<d::BoundColumnRefExpression>(branch->types[i],bindings[i]);
            if (get.ordinality_idx.IsValid() && get.GetColumnIds()[i].GetPrimaryIndex()==get.ordinality_idx.GetIndex()) {
                auto &entry=d::Catalog::GetEntry<d::ScalarFunctionCatalogEntry>(*connection->context,
                    d::QualifiedName("system","main",d::Identifier("+")));
                d::vector<d::unique_ptr<d::Expression>> arguments; arguments.push_back(std::move(value));
                arguments.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(consumed)));
                d::FunctionBinder functions(*connection->context); d::ErrorData error;
                value=functions.BindScalarFunction(entry,std::move(arguments),error,false,&binder);
                if (!value) error.Throw();
            }
            fields.push_back(std::move(value));
        }
        auto project=d::make_uniq<d::LogicalProjection>(binder.GenerateTableIndex(),std::move(fields));
        project->children.push_back(std::move(branch)); branches.push_back(std::move(project));
        consumed+=length;
    }
    require(consumed==count,"constant Generator slices do not cover the original domain");
    const auto union_index=binder.GenerateTableIndex();
    auto combined=d::make_uniq<d::LogicalSetOperation>(union_index,original_types.size(),std::move(branches),K::LOGICAL_UNION,true);
    combined->ResolveOperatorTypes();
    d::vector<d::unique_ptr<d::Expression>> fields;
    for (size_t i=0;i<original_types.size();++i)
        fields.push_back(d::make_uniq<d::BoundColumnRefExpression>(original_types[i],d::ColumnBinding(union_index,d::ProjectionIndex(i))));
    auto restore=d::make_uniq<d::LogicalProjection>(get.table_index,std::move(fields));
    restore->children.push_back(std::move(combined)); restore->ResolveOperatorTypes();
    require(restore->types==original_types && restore->GetColumnBindings()==original_bindings,
        "constant Generator slicing changed output identity/types");
    op=std::move(restore);
}
