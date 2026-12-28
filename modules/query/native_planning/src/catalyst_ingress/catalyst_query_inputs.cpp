#include "catalyst_query_builder.hpp"
#include "catalyst_integer_series.hpp"
#include <duckdb/main/connection.hpp>
#include <unordered_set>
#include "lemo/catalyst/plans/logical/data_source_scan_relation.hpp"
#include <algorithm>
#include "lemo/catalyst/expressions/grouping.hpp"
#include "lemo/catalyst/expressions/eval_helper.hpp"
#include "lemo/native_planning/catalyst_query.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/plan/native_subquery.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/in_subquery.hpp"
#include "lemo/catalyst/expressions/sub_expr_utils.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/catalyst/expressions/datetime_expressions.hpp"
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/main/client_context.hpp>
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_inline_table.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/common/integer_series.hpp"
#include "lemo/catalyst/plans/logical/range.hpp"
#include "lemo/native_planning/catalyst_ranking_window.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/duckdb/types.hpp"
#include "lemo/catalyst/catalog/catalog_v2_util.hpp"
#include "lemo/catalyst/analysis/resolve_references_in_sort.hpp"
#include <map>
#include <limits>
#include <set>

namespace lemo::catalyst_ingress_detail {

c::LogicalPlan::Ptr Builder::values(const NativeQueryInput &input) {
    auto access = execution::CurrentAccess::get();
    if (const auto found=bound_values_.find(&input);found!=bound_values_.end())
        return found->second->new_instance(); // Share only immutable data; every occurrence gets fresh ExprIds.
    require(!input.source && !input.query && !input.generator && input.infer_numeric_columns.empty(),
        "Catalyst bound VALUES requires final PG column types without source or inference metadata");
    c::LogicalPlan::Attributes output;
    for (const auto &field : input.schema)
        output.push_back(c::NodeFactory<c::AttributeReference>::make(access,field.name,
            decode_duckdb_type(field.type),field.nullable));
    c::ResolvedInlineTable::Rows rows;
    rows.reserve(input.rows.size());
    bool inline_table=true,materializable=bool(inline_values_);
    CatalystExpressionCompiler compiler(connection_,c::AttributeSeq({}));
    // VALUES fixes the column boundary. Its cell operators can still have
    // their original PG signatures. Subqueries have their own Builder.
    struct CellScope {
        bool &active;
        bool saved;
        explicit CellScope(bool &flag) : active(flag), saved(flag) { active = true; }
        ~CellScope() { active = saved; }
    };
    for (const auto &row : input.rows) {
        require(row.size()==output.size(),"Catalyst bound VALUES row/output width mismatch");
        c::Expression::Children expressions;
        expressions.reserve(row.size());
        for (size_t i=0;i<row.size();++i) {
            // A cell has no local input/aggregate/Window scope. Explicit
            // v24 OuterReferences use the enclosing derived query's real
            // lexical captures and stay nonfoldable row expressions.
            auto value = [&] {
                CellScope cell(in_values_cell_);
                return scalar(row[i], {});
            }();
            const auto type=output[i]->data_type();
            if (!value->data_type().EqualsIncludingCollation(type)) {
                consume_entries(1);
                value=compiler.bind_cast(c::NodeFactory<c::Cast>::make(access,value,type));
            }
            require(value->resolved(),"Catalyst bound VALUES requires resolved cell expressions");
            inline_table=inline_table && value->foldable() && value->deterministic();
            materializable=materializable && inline_table && inline_values_->evaluable(value);
            expressions.push_back(std::move(value));
        }
        rows.push_back(std::move(expressions));
    }
    if(!inline_table) {
        // Spark's inline-table input contract is foldable. Keep PG's more
        // general row expressions in ordinary Projects, evaluated in their
        // own one-row domains. UNION ALL retains duplicate row occurrences.
        c::LogicalPlan::Children branches;
        for(auto &row:rows) {
            consume_entries(2+row.size());
            c::Project::ProjectList columns;
            for(size_t i=0;i<row.size();++i)
                columns.push_back(c::NodeFactory<c::Alias>::make(access,row[i],output[i]->name()));
            branches.push_back(c::NodeFactory<c::Project>::make(access,std::move(columns),c::NodeFactory<c::OneRowRelation>::make(access)));
        }
        if(branches.size()==1)return branches[0];
        return c::NodeFactory<c::Union>::make(access,std::move(branches));
    }
    if(!materializable) {
        // An unevaluated cell cannot justify a stronger non-NULL fact than
        // its expression contract, even if the input declaration says so.
        for(size_t i=0;i<output.size();++i)
            if(std::any_of(rows.begin(),rows.end(),[&](const auto &row){return row[i]->nullable();}))
                output[i]=output[i]->with_nullability(true);
        return c::NodeFactory<c::ResolvedInlineTable>::make(access,std::move(rows),std::move(output));
    }
    auto local=materialize_constants(std::move(output),std::move(rows));
    bound_values_.emplace(&input,local);
    return local;
}

execution::PlanningBorrow<const c::LocalRelation> Builder::materialize_constants(
        c::LogicalPlan::Attributes output,c::ResolvedInlineTable::Rows rows) {
    auto access=execution::CurrentAccess::get();
    require(bool(inline_values_),"Catalyst constant collection requires a controlled native owner");
    const auto count=rows.size();
    // Reuse the native evaluator and immutable collection used by the
    // translated inline-table mechanism; this evaluates finite constants,
    // never business source rows or a new Task row/value codec.
    auto table=c::NodeFactory<c::ResolvedInlineTable>::make(access,std::move(rows),output);
    auto data=inline_values_->evaluate(*table);
    require(data && data->row_count()==count,"Catalyst constant collection changed its row bag");
    const auto native=native_local_relation_data(*data);
    if (std::any_of(output.begin(),output.end(),[](const auto &field) { return !field->nullable(); }))
        native->for_each_chunk([&](const d::DataChunk &batch) {
            for (size_t col=0;col<output.size();++col) if (!output[col]->nullable())
                for (d::idx_t row=0;row<batch.size();++row)
                    require(!batch.GetValue(col,row).IsNull(),"Catalyst constant collection contradicts a nonnullable PG column");
        });
    return c::NodeFactory<c::LocalRelation>::make(access,std::move(output),data);
}

c::LogicalPlan::Ptr Builder::lateral_ordinal_series(const NativeQueryInput &input,const c::LogicalPlan::Attributes &prefix,bool left_lateral_rhs) {
    auto access=execution::CurrentAccess::get();
    require(input.lateral && input.generator && input.generator->ordinality && input.schema.size()==2,
        "Catalyst ordinal LATERAL input requires its two-column generator");
    CatalystExpressionCompiler compiler(connection_,c::AttributeSeq(prefix));
    c::Expression::Children arguments;
    for(const auto &descriptor:{input.generator->start,input.generator->end,input.generator->step}) {
        auto argument=scalar(descriptor,prefix);
        require(!argument->type_annotations() && (argument->data_type()==d::LogicalType::INTEGER || argument->data_type()==d::LogicalType::BIGINT),
            "Catalyst ordinal LATERAL requires actual plain INTEGER/BIGINT arguments");
        if(argument->data_type()!=d::LogicalType::BIGINT) {
            consume_entries(1);argument=compiler.bind_cast(c::NodeFactory<c::Cast>::make(access,argument,d::LogicalType::BIGINT));
        }
        argument=argument->transform_down([&](const c::Expression::Ptr &value)->std::optional<c::Expression::Ptr> {
            if(const auto field=access.cast<const c::Attribute>(value)) {
                require(std::any_of(prefix.begin(),prefix.end(),[&](const auto &visible){return visible->expr_id()==field->expr_id();}),
                    "Catalyst ordinal LATERAL parameter escapes its left prefix");
                consume_entries(1);return c::NodeFactory<c::OuterReference>::make(access,field);
            }
            return {};
        });
        arguments.push_back(argument);
    }
    if (std::all_of(arguments.begin(),arguments.end(),[](const auto &argument) {
        const auto prepared=c::EvalHelper::prepare_for_eval(argument);
        return prepared->foldable() && prepared->deterministic();
    })) return integer_series(input);
    const auto generator=bind_integer_series_generator(connection_,std::move(arguments),true,false,false,left_lateral_rhs);
    const auto value=c::NodeFactory<c::AttributeReference>::make(access,input.schema[0].name,d::LogicalType::BIGINT,false);
    const auto ordinal=c::NodeFactory<c::AttributeReference>::make(access,input.schema[1].name,d::LogicalType::BIGINT,false);
    consume_entries(5);
    c::LogicalPlan::Ptr result=c::NodeFactory<c::Generate>::make(access,generator,std::vector<int32_t>{},false,
        std::optional<std::string>{},c::LogicalPlan::Attributes{value,ordinal},c::NodeFactory<c::OneRowRelation>::make(access));
    c::Expression::Ptr public_value=value;
    if(input.generator->type==LogicalType{LogicalTypeId::Integer}) {
        public_value=CatalystExpressionCompiler(connection_,c::AttributeSeq(result->output())).bind_cast(
            c::NodeFactory<c::Cast>::make(access,value,d::LogicalType::INTEGER));consume_entries(1);
    }
    consume_entries(3);
    return c::NodeFactory<c::Project>::make(access,c::Project::ProjectList{
        c::NodeFactory<c::Alias>::make(access,public_value,input.schema[0].name),ordinal},result);
}

c::LogicalPlan::Ptr Builder::integer_series(const NativeQueryInput &input) {
    auto access=execution::CurrentAccess::get();
    require(inline_values_ && input.generator && !input.source && !input.query,
        "Catalyst integer series requires its bound generator and controlled native owner");
    const auto &generator=*input.generator;
    const auto type=decode_duckdb_type(generator.type);
    require(input.schema.size()==(generator.ordinality?2u:1u) && input.schema[0].type==generator.type && !input.schema[0].nullable &&
        (type==d::LogicalType::INTEGER || type==d::LogicalType::BIGINT),"Catalyst integer series output signature differs");
    if(generator.ordinality)require(decode_duckdb_type(input.schema[1].type)==d::LogicalType::BIGINT &&
        !input.schema[1].nullable,"Catalyst integer series ordinality signature differs");
    CatalystExpressionCompiler compiler(connection_,c::AttributeSeq({}));
    std::vector<Expression> arguments;
    for (const auto &argument : {generator.start,generator.end,generator.step}) {
        auto value=c::EvalHelper::prepare_for_eval(scalar(argument,{}));
        const std::string argument_name = "Catalyst integer series argument " +
            std::to_string(arguments.size() + 1) + " (" + value->node_name() + ")";
        if(!value->resolved() || !value->foldable() || !value->deterministic())
            throw std::invalid_argument(argument_name + " requires a resolved deterministic constant");
        if(!value->data_type().EqualsIncludingCollation(type))
            throw std::invalid_argument(argument_name + " has type " + value->data_type().ToString() +
                ", expected " + type.ToString());
        if(!inline_values_->evaluable(value))
            throw std::invalid_argument(argument_name + " is not foldable in the native empty field scope");
        auto evaluated=compiler.evaluate_constant(value);
        require(evaluated.type().EqualsIncludingCollation(type),"Catalyst integer series argument type changed");
        arguments.push_back(evaluated.IsNull()?null_expression():integer_expression(evaluated.GetValue<int64_t>()));
    }
    // Shared native admission applies strict NULL before zero-step and
    // bounds the complete domain to the existing signed row-index contract.
    const auto count=integer_series_cardinality(arguments);
    const auto attributes=[&]() -> c::LogicalPlan::Attributes {
        c::LogicalPlan::Attributes result;
        for(const auto &field:input.schema)
            result.push_back(c::NodeFactory<c::AttributeReference>::make(access,field.name,decode_duckdb_type(field.type),false));
        return result;
    };
    if (!count) {
        consume_entries(12);
        c::Expression::Children controls;
        for (const auto &argument : arguments)
            controls.push_back(c::NodeFactory<c::Literal>::make(access,d::Value::BIGINT(argument->integer)));
        const auto provider = bind_integer_series_generator(connection_,std::move(controls),generator.ordinality,true);
        const auto seed_field = c::NodeFactory<c::AttributeReference>::make(access,"series_seed",d::LogicalType::BIGINT,false);
        const auto seed = materialize_constants({seed_field},{{c::NodeFactory<c::Literal>::make(access,d::Value::BIGINT(1))}});
        auto output = attributes();
        const auto public_value = output.front();
        if (type == d::LogicalType::INTEGER)
            output.front() = c::NodeFactory<c::AttributeReference>::make(access,input.schema[0].name,d::LogicalType::BIGINT,false);
        const auto generated = c::NodeFactory<c::Generate>::make(access,provider,std::vector<int32_t>{0},false,
            std::optional<std::string>{},output,seed);
        if (type == d::LogicalType::BIGINT) return generated;
        auto value = CatalystExpressionCompiler(connection_,c::AttributeSeq(generated->output())).bind_cast(
            c::NodeFactory<c::Cast>::make(access,output.front(),type));
        c::Project::ProjectList projection{c::NodeFactory<c::Alias>::make(access,value,public_value->name())};
        if (generator.ordinality) projection.push_back(output[1]);
        return c::NodeFactory<c::Project>::make(access,std::move(projection),generated);
    }
    if (!*count) return c::NodeFactory<c::LocalRelation>::make(access,attributes());
    const auto start=arguments[0]->integer,step=arguments[2]->integer;
    const c::BigInt last_wide=c::BigInt(start)+c::BigInt(*count-1)*step;
    const auto minimum=std::numeric_limits<int64_t>::min(),maximum=std::numeric_limits<int64_t>::max();
    require(last_wide>=minimum && last_wide<=maximum,"Catalyst integer series final value exceeds its actual signed domain");
    const auto last=last_wide.convert_to<int64_t>();
    if(generator.ordinality) {
        // Spark's Range has one field. Use that field as the global 1-based
        // ordinal, then derive the actual series value in DuckDB Project.
        // A signed exclusive end cannot include INT64_MAX: append only that
        // actual final row through the existing constant-table/Union path.
        const bool tail=*count==uint64_t(maximum);
        const auto end=tail?maximum:int64_t(*count+1);
        consume_entries(16);
        const auto range=c::NodeFactory<c::Range>::make(access,1,end,1);
        require(range->num_elements()==c::BigInt(*count)-(tail?1:0),
            "Catalyst ordinal Range differs from the complete series cardinality");
        CatalystExpressionCompiler compiler(connection_,c::AttributeSeq(range->output()));
        const auto huge=[&](int64_t value) -> c::Expression::Ptr {
            return c::NodeFactory<c::Literal>::make(access,d::Value::BIGINT(value).DefaultCastAs(d::LogicalType::HUGEINT));
        };
        const auto ordinal=range->output()[0];
        auto index=compiler.bind_cast(c::NodeFactory<c::Cast>::make(access,ordinal,d::LogicalType::HUGEINT));
        const auto zero_based=bind_native_binary_arithmetic(connection_,
            c::NodeFactory<c::Subtract>::make(access,index,huge(1),c::EvalMode::Ansi));
        const auto displacement=bind_native_binary_arithmetic(connection_,
            c::NodeFactory<c::Multiply>::make(access,zero_based,huge(step),c::EvalMode::Ansi));
        const auto actual=bind_native_binary_arithmetic(connection_,
            c::NodeFactory<c::Add>::make(access,huge(start),displacement,c::EvalMode::Ansi));
        // The intermediate displacement may exceed BIGINT even though each
        // emitted value is in range. HUGEINT keeps that calculation exact.
        const auto value=compiler.bind_cast(c::NodeFactory<c::Cast>::make(access,actual,type));
        auto prefix=c::NodeFactory<c::Project>::make(access,c::Project::ProjectList{
            c::NodeFactory<c::Alias>::make(access,value,input.schema[0].name),
            c::NodeFactory<c::Alias>::make(access,ordinal,input.schema[1].name)},range);
        if(!tail)return prefix;
        consume_entries(5);
        const auto final=materialize_constants(attributes(),{{
            c::NodeFactory<c::Literal>::make(access,d::Value::BIGINT(last).DefaultCastAs(type)),
            c::NodeFactory<c::Literal>::make(access,d::Value::BIGINT(maximum))}});
        return c::NodeFactory<c::Union>::make(access,c::LogicalPlan::Children{prefix,final});
    }
    // A half-open Range with the next representable integer as end emits
    // exactly this inclusive sequence, without adding step in int64_t.
    const bool boundary=(step>0 && last==maximum) || (step<0 && last==minimum);
    const int64_t end=boundary?last:last+(step>0?1:-1);
    consume_entries(4); // Range, its field, the public Alias and Project.
    auto range=c::NodeFactory<c::Range>::make(access,start,end,step);
    require(range->num_elements()==c::BigInt(*count)-(boundary?1:0),
        "Catalyst integer series differs from the half-open Range cardinality");
    c::LogicalPlan::Ptr prefix;
    if (range->num_elements()>0) {
        c::Expression::Ptr field=range->output()[0];
        if (!field->data_type().EqualsIncludingCollation(type)) {
            consume_entries(1);
            field=CatalystExpressionCompiler(connection_,c::AttributeSeq(range->output())).bind_cast(
                c::NodeFactory<c::Cast>::make(access,field,type));
        }
        auto alias=c::NodeFactory<c::Alias>::make(access,field,input.schema[0].name);
        prefix=c::NodeFactory<c::Project>::make(access,c::Project::ProjectList{alias},range);
    }
    if (!boundary) return prefix;
    // INT64_MAX/MIN cannot be expressed as an exclusive end in this
    // direction. Append exactly the real final source value, not a marker
    // row or a larger intermediate materialization. Do not pass a temporary
    // descriptor to the VALUES identity cache.
    consume_entries(3);
    auto tail=materialize_constants(attributes(),{{c::NodeFactory<c::Literal>::make(access,
        d::Value::BIGINT(last).DefaultCastAs(type))}});
    if (!prefix) return tail;
    return c::NodeFactory<c::Union>::make(access,c::LogicalPlan::Children{prefix,tail});
}

} // namespace lemo::catalyst_ingress_detail
