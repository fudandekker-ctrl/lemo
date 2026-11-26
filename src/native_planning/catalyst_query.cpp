#include <duckdb/main/connection.hpp>
#include <unordered_set>
#include "lemo/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include <algorithm>
#include "lemo/catalyst/expressions/grouping.hpp"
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
namespace lemo {
namespace c=catalyst;
namespace d=duckdb;
namespace {
void require(bool value,const char *message) { if (!value) throw std::invalid_argument(message); }
// Construction-local immutable VALUES templates. The descriptor address is
// valid only during this build; no query/cache/execution handle is retained.
using BoundValues = std::map<const NativeQueryInput *,execution::PlanningBorrow<const c::LocalRelation>>;
class Builder : private c::PredicateHelper {
public:
    Builder(d::Connection &connection, NativeQueryTable::ReadBuilder read_builder,size_t &expanded_entries,BoundValues &bound_values,
            execution::PlanningBorrow<const NativeInlineTableEvaluator> inline_values = {})
        : connection_(connection), read_builder_(std::move(read_builder)),expanded_entries_(expanded_entries),
          bound_values_(bound_values),inline_values_(inline_values) {}
    c::LogicalPlan::Ptr build(const NativeQuery &query) {
        validate_native_query(query);
        require(!query.native_analysis_only,"Catalyst ingress rejects analysis-only metadata templates");
        return align_public_result(query.native_blocks.at(query.native_root-1),build_block(query,query.native_root));
    }
private:
    void consume_entries(size_t count) {
        require(count<=100000-expanded_entries_,"Catalyst ingress expanded query entry budget");
        expanded_entries_+=count;
    }
    c::LogicalPlan::Ptr build_block(const NativeQuery &query,uint32_t id) {
        auto access = execution::CurrentAccess::get();
        require(id && id<=query.native_blocks.size(),"Catalyst ingress query block ID is missing");
        // Shared descriptors expand per occurrence, allocating independent IDs.
        // Account for schema/LP entries and scalar visits together so a compact
        // input DAG cannot expand unboundedly before the next admission check.
        const auto &block=query.native_blocks[id-1];
        query_=&query; block_id_=id;
        size_t local_entries=1+block.output_schema.size()*3+block.joins.size();
        for (const auto &input:block.inputs) local_entries+=input.schema.size()+1;
        consume_entries(local_entries);
        require(!block.materialized,"Catalyst ingress materialized query block requires its shared execution owner");
        require(block.distinct_on.empty() && !block.project_set && !block.with_ties,
            "Catalyst ingress relational shape is not yet supported");
        if (block.kind!=NativeQueryKind::Select) return build_set(query,block);
        // FROM occurrences remain independent; only an expression subquery
        // receives the explicit lexical outer scope assembled below.
        require(block.aggregation || (block.groups.empty() && block.aggregates.empty()),
            "Catalyst ingress aggregate descriptors require an Aggregate scope");
        if (!block.windows.empty()) {
            require(!block.aggregation && block.inputs.size()==1 && block.order.empty() && !block.has_slice &&
                !block.limit && !block.offset &&
                (block.joins.empty() || (block.joins.size()==1 && block.join_root==1 &&
                 block.joins[0].source==1 && !block.joins[0].condition)),
                "Catalyst ingress Window requires one fixed nonaggregate input without terminal clauses");
        }
        require(!block.having || block.aggregation,
            "Catalyst ingress HAVING requires the PG aggregate scope");
        if (block.aggregation) require(!block.groups.empty() || !block.aggregates.empty(),
            "Catalyst ingress Aggregate requires grouping keys or a bound native aggregate instruction");
        if (block.having) require(block.grouping_sets.empty(),
            "Catalyst ingress HAVING over grouping sets requires prepared nullable grouping outputs");
        if (!block.grouping_sets.empty()) require(block.aggregation && !block.aggregates.empty() && block.groups.size() == 1 &&
            block.groups[0] && block.groups[0]->kind==ExpressionKind::Column && block.groups[0]->children.empty() &&
            block.grouping_sets == std::vector<std::vector<uint32_t>>{{0},{}},
            "Catalyst ingress supports GROUPING SETS ((key), ()) COUNT only");
        const auto *relations=bound_relations(query);require(relations,"Catalyst ingress fixed relations are missing");
        std::map<uint32_t,const BoundRelation *> definitions;
        for (const auto &relation:*relations) require(definitions.emplace(relation.id,&relation).second,"Catalyst ingress duplicate relation ID");
        std::map<uint32_t,c::LogicalPlan::Ptr> inputs;
        uint32_t occurrence=0;
        for (const auto &input:block.inputs) {
            ++occurrence;
            c::LogicalPlan::Ptr child;
            if (input.kind==NativeQueryInputKind::Values) {
                child=values(input);
            } else if (input.kind==NativeQueryInputKind::IntegerSeries) {
                child=integer_series(input);
            } else if (input.query) {
                require(!input.source && input.query<id,"Catalyst ingress derived input must precede its owner");
                // No name lookup or parent-scope reuse: the child allocates its
                // own scan/output/aggregate identities, including repeated refs.
                Builder nested(connection_,read_builder_,expanded_entries_,bound_values_,inline_values_);
                nested.outer_=outer_;
                // Non-LATERAL FROM cannot capture this block's input fields,
                // but ancestors remain reachable through their real parent IDs.
                nested.outer_.push_back({this,block_id_,{}});
                child=nested.build_block(query,input.query);
            } else {
                const auto found=definitions.find(input.source);require(found!=definitions.end(),"Catalyst ingress fixed source ID is missing");
                const auto &relation=*found->second;require(input.schema==relation.definition.schema,"Catalyst ingress input schema disagrees with fixed source");
                auto table=c::NodeFactory<NativeQueryTable>::make(access, relation, read_builder_);
                child=c::DataSourceV2Relation::create(access, table);
            }
            c::LogicalPlan::Ptr plan=c::NodeFactory<c::SubqueryAlias>::make(access, input.alias,child);
            const auto output=plan->output();require(output.size()==input.schema.size(),"Catalyst ingress input output size");
            for (size_t i=0;i<output.size();++i) {
                // Derived fields inherit the child's actual bound type. PG's
                // schema still supplies positional IDs, names and scope only.
                if (!input.query)
                    require(output[i]->data_type().EqualsIncludingCollation(decode_duckdb_type(input.schema[i].type)),
                        "Catalyst ingress input type disagrees with its bound schema");
                require(attributes_.emplace(std::make_pair(occurrence,input.schema[i].id),output[i]).second,
                    "Catalyst ingress duplicate source occurrence");
            }
            require(inputs.emplace(occurrence,std::move(plan)).second,"Catalyst ingress duplicate input occurrence");
        }
        c::LogicalPlan::Ptr root;
        if (block.joins.empty()) {
            require(inputs.size()<=1,"Catalyst ingress multiple inputs require an explicit join tree");
            root=inputs.empty()?c::NodeFactory<c::OneRowRelation>::make(access):inputs.begin()->second;
        } else {
            std::map<uint32_t,c::LogicalPlan::Ptr> nodes;
            std::map<uint32_t,std::set<uint32_t>> used;
            for (size_t i=0;i<block.joins.size();++i) {
                const auto &join=block.joins[i];const auto id=uint32_t(i+1);
                if (join.source) {
                    const auto found=inputs.find(join.source);require(found!=inputs.end(),"Catalyst ingress join leaf input is missing");nodes[id]=found->second;used[id]={join.source};
                } else {
                    require(join.left && join.right && join.left<id && join.right<id,"Catalyst ingress join tree is not postorder");
                    auto left=nodes.at(join.left),right=nodes.at(join.right);auto visible=left->output();const auto more=right->output();visible.insert(visible.end(),more.begin(),more.end());
                    auto sources=used.at(join.left);for (auto source:used.at(join.right)) require(sources.insert(source).second,"Catalyst ingress repeated join input");used[id]=std::move(sources);
                    std::optional<c::Expression::Ptr> condition;if (join.condition) { condition=scalar(join.condition,visible);require((*condition)->data_type()==d::LogicalType::BOOLEAN,"Catalyst ingress join condition is not BOOLEAN"); }
                    const char *kind=nullptr;switch(join.kind) { case NativeJoinKind::Inner:kind="inner";break;case NativeJoinKind::Left:kind="left";break;case NativeJoinKind::Right:kind="right";break;case NativeJoinKind::Full:kind="full";break; }
                    require(kind,"Catalyst ingress unknown join kind");nodes[id]=c::NodeFactory<c::Join>::make(access, left,right,c::JoinType::parse(kind),std::move(condition));
                }
            }
            require(nodes.count(block.join_root) && used.at(block.join_root).size()==inputs.size(),"Catalyst ingress join root does not cover all inputs");root=nodes.at(block.join_root);
        }
        if (block.filter) { auto filter=scalar(block.filter,root->output());require(filter->data_type()==d::LogicalType::BOOLEAN,"Catalyst ingress filter is not BOOLEAN");root=c::NodeFactory<c::Filter>::make(access, filter,root); }
        if (block.aggregation) root=aggregate(block,root);
        if (block.having) {
            // PG has already placed aggregate references in bound result slots.
            // Only aggregate outputs are visible here, never its raw input fields.
            auto condition=scalar(block.having,root->output());
            require(condition->data_type()==d::LogicalType::BOOLEAN,"Catalyst ingress HAVING condition is not BOOLEAN");
            root=c::NodeFactory<c::Filter>::make(access,std::move(condition),root);
        }
        if (!block.windows.empty()) root=window(block,root);
        std::vector<execution::PlanningBorrow<const c::NamedExpression>> projections;
        require(block.projections.size()==block.output_schema.size(),"Catalyst ingress output arity mismatch");
        for (size_t i=0;i<block.projections.size();++i) {
            const auto &projection=block.projections[i];
            auto value=scalar(projection.expression,root->output());
            require(projection.name==block.output_schema[i].name,"Catalyst ingress output name mismatch");
            projections.push_back(c::NodeFactory<c::Alias>::make(access, value,projection.name));
        }
        auto project=c::NodeFactory<c::Project>::make(access, std::move(projections),root);
        auto result=terminal(block,std::move(project));
        if (block.aggregation && !block.aggregates.empty()) require(!used_aggregate_slots_.empty(),
            "Catalyst ingress Aggregate requires a referenced aggregate slot in output, HAVING or ORDER BY");
        return check_block_output(block,result);
    }
    c::LogicalPlan::Ptr values(const NativeQueryInput &input) {
        auto access = execution::CurrentAccess::get();
        require(bool(inline_values_),"Catalyst bound VALUES requires a controlled native collection owner");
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
        CatalystExpressionCompiler compiler(connection_,c::AttributeSeq({}));
        for (const auto &row : input.rows) {
            require(row.size()==output.size(),"Catalyst bound VALUES row/output width mismatch");
            c::Expression::Children expressions;
            expressions.reserve(row.size());
            for (size_t i=0;i<row.size();++i) {
                // Each cell has an empty field scope. A bound query reference
                // cannot capture a preceding input, aggregate or Window slot.
                auto value=scalar(row[i],{});
                const auto type=output[i]->data_type();
                if (!value->data_type().EqualsIncludingCollation(type)) {
                    consume_entries(1);
                    value=compiler.bind_cast(c::NodeFactory<c::Cast>::make(access,value,type));
                }
                require(value->resolved() && value->foldable() && value->deterministic() &&
                    inline_values_->evaluable(value),"Catalyst bound VALUES requires a qualified constant expression");
                expressions.push_back(std::move(value));
            }
            rows.push_back(std::move(expressions));
        }
        auto local=materialize_constants(std::move(output),std::move(rows));
        bound_values_.emplace(&input,local);
        return local;
    }
    execution::PlanningBorrow<const c::LocalRelation> materialize_constants(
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
    c::LogicalPlan::Ptr integer_series(const NativeQueryInput &input) {
        auto access=execution::CurrentAccess::get();
        require(inline_values_ && input.generator && !input.source && !input.query,
            "Catalyst integer series requires its bound generator and controlled native owner");
        const auto &generator=*input.generator;
        require(!generator.ordinality,"Catalyst series ordinality requires its native Generator execution owner");
        const auto type=decode_duckdb_type(generator.type);
        require(input.schema.size()==1 && input.schema[0].type==generator.type && !input.schema[0].nullable &&
            (type==d::LogicalType::INTEGER || type==d::LogicalType::BIGINT),"Catalyst integer series output signature differs");
        CatalystExpressionCompiler compiler(connection_,c::AttributeSeq({}));
        std::vector<Expression> arguments;
        for (const auto &argument : {generator.start,generator.end,generator.step}) {
            auto value=scalar(argument,{});
            require(value->resolved() && value->foldable() && value->deterministic() &&
                value->data_type().EqualsIncludingCollation(type) && inline_values_->evaluable(value),
                "Catalyst integer series requires qualified constant arguments in an empty field scope");
            auto evaluated=compiler.evaluate_constant(value);
            require(evaluated.type().EqualsIncludingCollation(type),"Catalyst integer series argument type changed");
            arguments.push_back(evaluated.IsNull()?null_expression():integer_expression(evaluated.GetValue<int64_t>()));
        }
        // Shared native admission applies strict NULL before zero-step and
        // bounds the complete domain to the existing signed row-index contract.
        const auto count=integer_series_cardinality(arguments);
        require(count.has_value(),"Catalyst zero-step series requires a demand-driven native Generator error provider");
        const auto attributes=[&]() -> c::LogicalPlan::Attributes {
            return {c::NodeFactory<c::AttributeReference>::make(access,input.schema[0].name,type,false)};
        };
        if (!*count) return c::NodeFactory<c::LocalRelation>::make(access,attributes());
        const auto start=arguments[0]->integer,step=arguments[2]->integer;
        const c::BigInt last_wide=c::BigInt(start)+c::BigInt(*count-1)*step;
        const auto minimum=std::numeric_limits<int64_t>::min(),maximum=std::numeric_limits<int64_t>::max();
        require(last_wide>=minimum && last_wide<=maximum,"Catalyst integer series final value exceeds its actual signed domain");
        const auto last=last_wide.convert_to<int64_t>();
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
    c::LogicalPlan::Ptr check_block_output(const NativeQueryBlock &block,const c::LogicalPlan::Ptr &plan) const {
        require(bool(plan),"Catalyst ingress query block produced no LP");
        const auto output=plan->output();
        require(output.size()==block.output_schema.size(),"Catalyst ingress query block output arity");
        for (size_t i=0;i<output.size();++i)
            require(output[i]->name()==block.output_schema[i].name,
                "Catalyst ingress query block output name disagrees with its PG declaration");
        return plan;
    }
    c::LogicalPlan::Ptr align_public_result(const NativeQueryBlock &block,c::LogicalPlan::Ptr plan) {
        auto access=execution::CurrentAccess::get();
        const auto output=plan->output();
        c::Project::ProjectList projected;
        bool changed=false;
        for(size_t i=0;i<output.size();++i) {
            c::Expression::Ptr value=output[i];
            const auto target=decode_duckdb_type(block.output_schema[i].type);
            if (value->data_type()==d::LogicalType::HUGEINT && target==d::LogicalType::DECIMAL(38,0)) {
                // Existing PG export bridge, after the complete native query.
                // Internal blocks and consumers must never acquire this cast.
                value=CatalystExpressionCompiler(connection_,c::AttributeSeq(output)).bind_cast(
                    c::NodeFactory<c::Cast>::make(access,value,target));
                changed=true;
            }
            require(value->data_type().EqualsIncludingCollation(target),
                "Catalyst ingress expression type disagrees with PG output");
            projected.push_back(c::NodeFactory<c::Alias>::make(access,value,block.output_schema[i].name));
        }
        return changed ? c::NodeFactory<c::Project>::make(access,std::move(projected),plan) : plan;
    }
    c::LogicalPlan::Ptr align_set_branch(const NativeQueryBlock &block,c::LogicalPlan::Ptr child) {
        auto access=execution::CurrentAccess::get();
        const auto output=child->output();
        require(output.size()==block.output_schema.size(),"Catalyst ingress set branch width");
        c::Project::ProjectList projected;
        for (size_t i=0;i<output.size();++i) {
            c::Expression::Ptr value=output[i];
            const auto target=decode_duckdb_type(block.output_schema[i].type);
            // PG has selected the common type. This is an explicit native Cast
            // at that bound position, never a new C++ type promotion policy.
            if (!value->data_type().EqualsIncludingCollation(target)) {
                // A newly inferred opaque native result needs native common-
                // type binding; PG's public descriptor cannot narrow a branch.
                require(value->data_type()!=d::LogicalType::HUGEINT,
                    "Catalyst native HUGEINT set alignment requires common-type binding");
                value=CatalystExpressionCompiler(connection_,c::AttributeSeq(output)).bind_cast(
                    c::NodeFactory<c::Cast>::make(access,value,target));
            }
            projected.push_back(c::NodeFactory<c::Alias>::make(access,value,block.output_schema[i].name));
        }
        return c::NodeFactory<c::Project>::make(access,std::move(projected),std::move(child));
    }
    c::LogicalPlan::Ptr build_set(const NativeQuery &query,const NativeQueryBlock &block) {
        auto access=execution::CurrentAccess::get();
        Builder left_builder(connection_,read_builder_,expanded_entries_,bound_values_,inline_values_),right_builder(connection_,read_builder_,expanded_entries_,bound_values_,inline_values_);
        left_builder.outer_=outer_;right_builder.outer_=outer_;
        left_builder.outer_.push_back({this,block_id_,{}});
        right_builder.outer_.push_back({this,block_id_,{}});
        auto left=align_set_branch(block,left_builder.build_block(query,block.left));
        auto right=align_set_branch(block,right_builder.build_block(query,block.right));
        c::LogicalPlan::Ptr result;
        // Fixed Spark set-operation mapping. ALL is carried by the real nodes;
        // unsupported execution remains a downstream qualification failure.
        switch (block.kind) {
        case NativeQueryKind::UnionAll: case NativeQueryKind::UnionDistinct:
            result=c::NodeFactory<c::Union>::make(access,left,right);
            if (block.kind==NativeQueryKind::UnionDistinct)
                result=c::NodeFactory<c::Distinct>::make(access,result);
            break;
        case NativeQueryKind::IntersectAll: case NativeQueryKind::IntersectDistinct:
            result=c::NodeFactory<c::Intersect>::make(access,left,right,block.kind==NativeQueryKind::IntersectAll);
            break;
        case NativeQueryKind::ExceptAll: case NativeQueryKind::ExceptDistinct:
            result=c::NodeFactory<c::Except>::make(access,left,right,block.kind==NativeQueryKind::ExceptAll);
            break;
        case NativeQueryKind::Select: throw std::logic_error("SELECT reached set block builder");
        }
        require(bool(result),"Catalyst ingress unknown set block kind");
        const auto output=result->output();
        c::Project::ProjectList projected;
        for (size_t i=0;i<output.size();++i) {
            // The set's output is input occurrence 1 in the bound terminal
            // expressions. Export by declared field ID and position only.
            require(attributes_.emplace(std::make_pair(1u,block.output_schema[i].id),output[i]).second,
                "Catalyst ingress duplicate set output field identity");
            projected.push_back(c::NodeFactory<c::Alias>::make(access,output[i],block.output_schema[i].name));
        }
        auto project=c::NodeFactory<c::Project>::make(access,std::move(projected),result);
        return check_block_output(block,terminal(block,std::move(project)));
    }
    bool offset_descriptor(const Expression &value) const {
        return value && (value->kind==ExpressionKind::Add || value->kind==ExpressionKind::Subtract) &&
            value->type==DataType{TypeKind::BigInt} && value->children.size()==2 &&
            value->children[0] && value->children[0]->kind==ExpressionKind::Column && value->children[0]->children.empty() &&
            value->children[0]->type==DataType{TypeKind::BigInt} && value->children[1] &&
            value->children[1]->kind==ExpressionKind::Integer && value->children[1]->children.empty() &&
            (value->children[1]->type.kind==TypeKind::Integer || value->children[1]->type.kind==TypeKind::BigInt);
    }
    c::Expression::Ptr column_offset(const Expression &descriptor,const c::LogicalPlan::Attributes &input,
            c::AttributePtr replacement={}) {
        auto access=execution::CurrentAccess::get();
        require(descriptor && (descriptor->kind==ExpressionKind::Add || descriptor->kind==ExpressionKind::Subtract) &&
            descriptor->children.size()==2 && descriptor->children[0] && descriptor->children[1] &&
            descriptor->children[1]->kind==ExpressionKind::Integer && descriptor->children[1]->children.empty() &&
            (descriptor->children[1]->type.kind==TypeKind::Integer || descriptor->children[1]->type.kind==TypeKind::BigInt) &&
            decode_duckdb_type(descriptor->type)==d::LogicalType::BIGINT,
            "Catalyst ingress arithmetic requires BIGINT column +/- integer constant");
        const auto &column=descriptor->children[0];
        require(column->kind==ExpressionKind::Column && column->children.empty(),
            "Catalyst ingress arithmetic requires an actual direct projected attribute");
        const auto source=access.cast<const c::AttributeReference>(scalar(column,input));
        require(source && source->data_type()==d::LogicalType::BIGINT && !source->type_annotations(),
            "Catalyst ingress arithmetic requires BIGINT input");
        // Validate the PG literal in its declared domain before widening int4.
        const auto literal=access.cast<const c::Literal>(scalar(descriptor->children[1],input));
        auto right=c::NodeFactory<c::Literal>::make(access,literal->value().DefaultCastAs(d::LogicalType::BIGINT));
        const auto left=replacement?replacement:source;
        if(descriptor->kind==ExpressionKind::Add)
            return bind_native_binary_arithmetic(connection_,c::NodeFactory<c::Add>::make(access,left,right));
        return bind_native_binary_arithmetic(connection_,c::NodeFactory<c::Subtract>::make(access,left,right));
    }
    c::LogicalPlan::Ptr terminal(const NativeQueryBlock &block,execution::PlanningBorrow<const c::Project> project) {
        auto access = execution::CurrentAccess::get();
        c::LogicalPlan::Ptr result=project;
        if (block.distinct) result=c::NodeFactory<c::Distinct>::make(access,result);
        if(block.order.empty() && !block.has_slice)return result;
        if(block.has_slice) {
            const auto maximum=uint64_t(std::numeric_limits<int32_t>::max());
            require(block.offset<=maximum,"Catalyst ingress terminal OFFSET exceeds INTEGER bounds");
            if (block.limit) require(*block.limit<=maximum && block.offset<=maximum-*block.limit,
                "Catalyst ingress terminal LIMIT plus OFFSET exceeds INTEGER bounds");
        }
        if(!block.order.empty()) {
            const auto input=project->child()->output();const auto output=project->output();
            c::SortOrder::Ordering order;
            c::Project::ProjectList hidden_keys;
            bool missing=false;
            for(const auto &key:block.order) {
                require(bool(key.expression),"Catalyst ingress ORDER BY requires an expression");
                const auto &descriptor=key.expression;
                const bool arithmetic=offset_descriptor(descriptor);
                const auto expression=scalar(descriptor,input);
                c::Expression::Ptr ordering;
                // PG expands a sort target/alias back to its bound expression.
                // Match its actual definition, never its label or ordinal. As in
                // Spark alias resolution, comparison then uses Project output.
                for(size_t i=0;i<project->project_list().size();++i) {
                    const auto alias=access.cast<const c::Alias>(project->project_list()[i]);
                    if(alias && alias->child()->semantic_equals(*expression)) { ordering=output[i];break; }
                }
                if(!ordering) {
                    // The already selected expression can be any admitted
                    // scalar, including an aggregate slot or a literal. Hidden
                    // keys retain their separate native qualification below.
                    if (!arithmetic && !access.cast<const c::AttributeReference>(expression)) {
                        require(!block.distinct,"Catalyst ingress DISTINCT ordering must reference its selected bound expressions");
                        for (const auto &hidden:hidden_keys) {
                            const auto alias=access.cast<const c::Alias>(hidden);
                            if (alias->child()->semantic_equals(*expression)) { ordering=hidden->to_attribute();break; }
                        }
                        if (!ordering) {
                            consume_entries(1);
                            auto hidden=c::NodeFactory<c::Alias>::make(access,expression,
                                "__native_sort_"+std::to_string(hidden_keys.size()+1));
                            ordering=hidden->to_attribute();hidden_keys.push_back(hidden);
                        }
                    } else if(arithmetic) {
                        const auto value=access.cast<const c::BinaryArithmetic>(expression);
                        c::AttributePtr selected;
                        for(size_t i=0;i<project->project_list().size();++i) {
                            const auto alias=access.cast<const c::Alias>(project->project_list()[i]);
                            const auto reference=alias?access.cast<const c::AttributeReference>(alias->child()):c::AttributePtr{};
                            if(reference && reference->semantic_equals(*value->left())) { selected=output[i];break; }
                        }
                        ordering=selected?column_offset(descriptor,input,selected):expression;
                        missing|=!selected;
                    } else { ordering=expression;missing=true; }
                }
                order.push_back(c::NodeFactory<c::SortOrder>::make(access, ordering,
                    key.descending?c::SortDirection::descending():c::SortDirection::ascending(),
                    key.nulls_first?c::NullOrdering::nulls_first():c::NullOrdering::nulls_last()));
            }
            require(!block.distinct || !missing,
                "Catalyst ingress DISTINCT ordering must reference its selected bound expressions");
            if (!hidden_keys.empty()) {
                const auto visible=project->project_list();
                c::Project::ProjectList expanded;
                for(const auto &column:visible)expanded.push_back(column);
                expanded.insert(expanded.end(),hidden_keys.begin(),hidden_keys.end());
                result=c::NodeFactory<c::Project>::make(access,std::move(expanded),project->child());
            }
            auto sort=c::NodeFactory<c::Sort>::make(access, std::move(order),true,result);
            result=missing?c::ResolveReferencesInSort::apply_bound(sort):c::LogicalPlan::Ptr(sort);
            const auto final_project=access.cast<const c::Project>(result);
            const auto actual=final_project?access.cast<const c::Sort>(final_project->child()):access.cast<const c::Sort>(result);
            require(bool(actual),"Catalyst ingress missing-attribute resolution lost Sort");
            CatalystExpressionCompiler compiler(connection_,c::AttributeSeq(actual->child()->output()));
            c::SortOrder::Ordering qualified;
            for(const auto &key:actual->order())qualified.push_back(compiler.bind_order(key));
            auto bound=c::NodeFactory<c::Sort>::make(access,std::move(qualified),true,actual->child(),actual->hint());
            result=final_project?final_project->with_new_children({bound}):c::LogicalPlan::Ptr(bound);
            if (!hidden_keys.empty())
                result=c::NodeFactory<c::Project>::make(access,c::Project::ProjectList(output.begin(),output.end()),result);
        }
        if(!block.has_slice)return result;
        // Spark AstBuilder.withQueryResultClauses: query Project, global Sort,
        // Offset, then Limit.apply (GlobalLimit(LocalLimit(...))). The original
        // strategy owns upper=limit+offset and its fallback threshold.
        if(block.offset)result=c::NodeFactory<c::Offset>::make(access, c::NodeFactory<c::Literal>::make(access,
            d::Value::INTEGER(int32_t(block.offset))),result);
        if (block.limit)
            result=c::Limit::apply(c::NodeFactory<c::Literal>::make(access, d::Value::INTEGER(int32_t(*block.limit))),result);
        return result;
    }
    c::LogicalPlan::Ptr window(const NativeQueryBlock &block,const c::LogicalPlan::Ptr &child) {
        auto access = execution::CurrentAccess::get();
        const auto input=child->output();
        CatalystExpressionCompiler compiler(connection_,c::AttributeSeq(input));
        c::Expression::Children common_partitions;
        c::SortOrder::Ordering common_order;
        c::Window::WindowExpressions outputs;
        for (const auto &call:block.windows) {
            require(call.arguments.empty() && !call.filter && !call.order.empty(),
                "Catalyst ingress Window requires zero-argument ranking with ORDER");
            require((call.frame_unit==NativeWindowFrameUnit::Rows || call.frame_unit==NativeWindowFrameUnit::Range) &&
                call.start==NativeWindowBoundary::UnboundedPreceding && call.end==NativeWindowBoundary::CurrentRow &&
                call.exclusion==NativeWindowExclusion::NoOthers && !call.start_offset && !call.end_offset &&
                !call.start_expression && !call.end_expression && !call.start_calendar && !call.end_calendar,
                "Catalyst ingress Window requires canonical unbounded-preceding/current-row frame without offsets or exclusion");
            // Owned PG references resolve by source occurrence/column ID to
            // the actual immediate child attributes. Preserve complete tuple
            // order and repetitions; display labels never select a key.
            c::Expression::Children partitions;
            for (const auto &key:call.partitions) {
                require(key && key->kind==ExpressionKind::Column && key->children.empty(),
                    "Catalyst ingress Window PARTITION BY requires an actual direct input attribute");
                auto attribute=access.cast<const c::AttributeReference>(scalar(key,input));
                require(bool(attribute),"Catalyst ingress Window PARTITION BY has no actual input attribute");
                partitions.push_back(std::move(attribute));
            }
            if(outputs.empty())common_partitions=partitions;
            require(common_partitions.size()==partitions.size(),
                "Catalyst ingress Window requires one common PARTITION BY specification");
            for(size_t i=0;i<partitions.size();++i)
                require(common_partitions[i]->fast_equals(*partitions[i]),
                    "Catalyst ingress Window requires one common PARTITION BY specification");
            c::SortOrder::Ordering orders;
            c::Expression::Children internal_order;
            for (const auto &key:call.order) {
                require(key.expression && key.expression->kind==ExpressionKind::Column && key.expression->children.empty(),
                    "Catalyst ingress Window ORDER requires an actual direct input attribute");
                auto attribute=access.cast<const c::AttributeReference>(scalar(key.expression,input));
                require(bool(attribute),"Catalyst ingress Window ORDER has no actual input attribute");
                orders.push_back(compiler.bind_order(c::NodeFactory<c::SortOrder>::make(access, attribute,
                    key.descending?c::SortDirection::descending():c::SortDirection::ascending(),
                    key.nulls_first?c::NullOrdering::nulls_first():c::NullOrdering::nulls_last())));
                internal_order.push_back(attribute);
            }
            if (outputs.empty()) common_order=orders;
            require(common_order.size()==orders.size(),"Catalyst ingress Window requires one common ORDER specification");
            for (size_t i=0;i<orders.size();++i)
                require(common_order[i]->fast_equals(*orders[i]),"Catalyst ingress Window requires one common ORDER specification");
            execution::PlanningBorrow<const c::RankingWindowFunction> raw;
            if (call.function=="row_number") raw=c::NodeFactory<c::RowNumber>::make(access);
            else if (call.function=="rank") raw=c::NodeFactory<c::Rank>::make(access, internal_order);
            else if (call.function=="dense_rank") raw=c::NodeFactory<c::DenseRank>::make(access, internal_order);
            else throw std::invalid_argument("Catalyst ingress Window requires a canonical native ranking instruction");
            auto function=bind_native_ranking_window(connection_,raw);
            require(function->data_type()==d::LogicalType::BIGINT &&
                function->data_type().EqualsIncludingCollation(decode_duckdb_type(call.type)),
                "Catalyst ingress Window result type disagrees with PG descriptor");
            // PG 17.4 ranking prosupport functions normalize this equivalent
            // ROWS/RANGE subset to ROWS UP/CURRENT ROW. Construct the complete
            // native-bound expression before the application's Before proof;
            // the ordinary Analyzer still owns analysis of the returned LP.
            auto frame=c::NodeFactory<c::SpecifiedWindowFrame>::make(access, c::RowFrame,
                c::NodeFactory<c::UnboundedPreceding>::make(access),c::NodeFactory<c::CurrentRow>::make(access));
            auto spec=c::NodeFactory<c::WindowSpecDefinition>::make(access, partitions,orders,frame);
            auto expression=c::NodeFactory<c::WindowExpression>::make(access, function,spec);
            auto alias=c::NodeFactory<c::Alias>::make(access, expression,"__native_window_"+std::to_string(window_slots_.size()+1));
            window_slots_.push_back(alias->to_attribute());outputs.push_back(std::move(alias));
        }
        // Keep the complete actual child (including hidden ORDER columns).
        // Only the final public Project may drop or rename these positions.
        return c::NodeFactory<c::Window>::make(access, std::move(outputs),std::move(common_partitions),std::move(common_order),child);
    }
    c::LogicalPlan::Ptr aggregate(const NativeQueryBlock &block,const c::LogicalPlan::Ptr &child) {
        auto access = execution::CurrentAccess::get();
        const auto input=child->output();
        c::LogicalPlan::Expressions groups;
        c::Aggregate::AggregateList outputs;
        for (const auto &group:block.groups) {
            auto expression=scalar(group,input);
            require(expression->deterministic(),"Catalyst ingress grouping expression must be deterministic");
            groups.push_back(expression);
            auto named=access.cast<const c::NamedExpression>(expression);
            if (!named) {
                const auto previous=std::find_if(group_outputs_.begin(),group_outputs_.end(),[&](const auto &entry) {
                    return same_group_descriptor(group,entry.first);
                });
                if (previous!=group_outputs_.end()) continue;
                named=c::NodeFactory<c::Alias>::make(access,expression,
                    "__native_group_"+std::to_string(group_outputs_.size()+1));
                group_outputs_.emplace_back(group,named->to_attribute());
            }
            // Keep the actual grouping expressions for the source rule to pull
            // out below Aggregate. Public consumers reference only its outputs;
            // raw fields inside a compound grouping key remain out of scope.
            if (std::none_of(outputs.begin(),outputs.end(),[&](const auto &output) {
                    return output->expr_id()==named->expr_id();
                })) outputs.push_back(named);
        }
        // PG owns OID/namespace admission. This adapter accepts its canonical
        // aggregate instructions and keeps the full bound argument tuple and
        // FILTER until the Spark rewrite/strategy lowers them.
        static const std::set<std::string> functions{
            "count", "count_star", "sum", "min", "max", "avg", "stddev_samp", "stddev_pop",
            "var_samp", "var_pop", "bool_and", "bool_or", "covar_pop", "covar_samp", "corr",
            "regr_count", "regr_slope", "regr_intercept", "regr_r2", "regr_avgx", "regr_avgy",
            "regr_sxx", "regr_syy", "regr_sxy"};
        for (const auto &call : block.aggregates) {
            require(functions.count(call.function), "Catalyst ingress requires a canonical native aggregate instruction");
            c::Expression::Children arguments;
            for (const auto &argument : call.arguments) arguments.push_back(scalar(argument,input));
            const auto function = bind_native_catalyst_aggregate(connection_,call.function,std::move(arguments));
            // PG supplies the admitted call and its arguments. DuckDB owns
            // the bound result type used by our Aggregate and every slot
            // consumer; the provisional PG return descriptor is not a cast.
            std::optional<c::Expression::Ptr> filter;
            if (call.filter) {
                filter = scalar(call.filter,input);
                require((*filter)->data_type() == d::LogicalType::BOOLEAN,
                    "Catalyst ingress aggregate FILTER must be BOOLEAN");
            }
            auto expression = c::NodeFactory<c::AggregateExpression>::make(access,function,c::AggregateMode::Complete,
                call.distinct,std::move(filter));
            auto alias = c::NodeFactory<c::Alias>::make(access,expression,
                "__native_aggregate_"+std::to_string(aggregate_slots_.size()+1));
            aggregate_slots_.push_back(alias->to_attribute());
            outputs.push_back(std::move(alias));
        }
        for (const auto &projection : block.projections) {
            const auto &marker = projection.expression;
            if (!marker || marker->kind != ExpressionKind::Scalar || marker->name != "__cspark_native_grouping") continue;
            require(block.grouping_sets == std::vector<std::vector<uint32_t>>{{0},{}} && groups.size() == 1 &&
                marker->children.size() == 1 && marker->children[0] && marker->children[0]->kind == ExpressionKind::Column &&
                !marker->nullable && !marker->relation_id && !marker->column_id && marker->qualifier.empty() && !marker->integer &&
                marker->type == DataType{TypeKind::Integer},
                "Catalyst ingress GROUPING requires a single grouping column and PG INTEGER output");
            const auto argument = scalar(marker->children[0],input);
            require(argument->semantic_equals(*groups[0]), "Catalyst ingress GROUPING argument is not its grouping key");
            if (!grouping_slot_) {
                const auto flag = c::NodeFactory<c::Alias>::make(access,c::NodeFactory<c::Grouping>::make(access,groups[0]),"__native_grouping_flag");
                grouping_slot_ = flag->to_attribute();outputs.push_back(flag);
            }
        }
        if (!block.grouping_sets.empty()) {
            const auto grouping = c::NodeFactory<c::GroupingSets>::make(access,c::BaseGroupingSets::Groups{{groups[0]}, {}});
            groups = {grouping};
        }
        return c::NodeFactory<c::Aggregate>::make(access, std::move(groups),std::move(outputs),child);
    }
    void coerce_comparison_inputs(c::Expression::Ptr &left, c::Expression::Ptr &right,
            d::ExpressionType operation, const c::LogicalPlan::Attributes &visible) {
        // PG has admitted the operator and retained its typed operands. DuckDB
        // owns the comparison domain; materialize its required conversions in
        // the permanent LP before publishing native comparison facts.
        d::LogicalType common;
        connection_.context->RunFunctionInTransaction([&] {
            common = d::BoundComparisonExpression::BindComparison(*connection_.context,
                left->data_type(), right->data_type(), operation);
        });
        auto access = execution::CurrentAccess::get();
        CatalystExpressionCompiler compiler(connection_,c::AttributeSeq(visible));
        const auto convert = [&](c::Expression::Ptr value) -> c::Expression::Ptr {
            if (value->data_type().EqualsIncludingCollation(common)) return value;
            consume_entries(1);
            return compiler.bind_cast(c::NodeFactory<c::Cast>::make(access,value,common));
        };
        left = convert(left);
        right = convert(right);
    }
    bool same_group_descriptor(const Expression &left,const Expression &right) {
        consume_entries(1);
        if (!left || !right) return left==right;
        if (left->kind!=right->kind || !(left->type==right->type) || left->nullable!=right->nullable ||
                left->relation_id!=right->relation_id || left->column_id!=right->column_id ||
                left->qualifier!=right->qualifier || left->name!=right->name || left->integer!=right->integer ||
                left->children.size()!=right->children.size()) return false;
        for (size_t i=0;i<left->children.size();++i)
            if (!same_group_descriptor(left->children[i],right->children[i])) return false;
        return true;
    }
    c::Expression::Ptr scalar(const Expression &value,const c::LogicalPlan::Attributes &visible) {
        for (const auto &group:group_outputs_) {
            consume_entries(1);
            const auto present=std::find_if(visible.begin(),visible.end(),[&](const auto &attribute) {
                return attribute->expr_id()==group.second->expr_id();
            });
            if (present!=visible.end() && same_group_descriptor(value,group.first)) return *present;
        }
        auto result=scalar_value(value,visible);
        // An aggregate slot resolves by its actual bound output identity.
        // Its PG marker carries a provisional return type, not an instruction
        // to change the DuckDB calculation or narrow the slot for consumers.
        const bool bound_slot=value->kind==ExpressionKind::Column ||
            (value->kind==ExpressionKind::Scalar && value->name=="__cspark_native_aggregate");
        if (!bound_slot)
            require(result->data_type().EqualsIncludingCollation(decode_duckdb_type(value->type)),"Catalyst ingress scalar type disagrees with PG descriptor");
        return result;
    }
    c::Expression::Ptr scalar_value(const Expression &value,const c::LogicalPlan::Attributes &visible) {
        consume_entries(1);
        auto access = execution::CurrentAccess::get();
        require(bool(value),"Catalyst ingress missing expression");
        if(value->kind==ExpressionKind::Scalar && value->name=="__cspark_native_subquery_column") {
            require(value->children.empty() && value->integer>0 && uint64_t(value->integer)<=quantified_output_.size(),
                "Catalyst ingress quantified output slot has no actual RHS scope");
            const auto &attribute=quantified_output_[size_t(value->integer)-1];
            require(std::any_of(visible.begin(),visible.end(),[&](const auto &candidate){return candidate->expr_id()==attribute->expr_id();}),
                "Catalyst ingress quantified output slot escapes its RHS");
            return attribute;
        }
        if (value->kind==ExpressionKind::Scalar && value->name=="__cspark_native_outer_ref") {
            require(query_ && value->children.size()==1 && value->integer>0,
                "Catalyst ingress outer reference has no lexical owner");
            auto ancestor=block_id_;
            for(int64_t depth=0;depth<value->integer;++depth) {
                require(ancestor && ancestor<=query_->native_blocks.size(),"Catalyst ingress outer lexical depth");
                ancestor=query_->native_blocks[ancestor-1].parent;
            }
            const auto found=std::find_if(outer_.rbegin(),outer_.rend(),[&](const auto &scope){return scope.block==ancestor;});
            require(ancestor && found!=outer_.rend(),"Catalyst ingress outer reference has no lexical owner");
            const auto &owner=*found;
            const auto field=owner.builder->attributes_.find({value->children[0]->relation_id,value->children[0]->column_id});
            require(field!=owner.builder->attributes_.end(),"Catalyst ingress outer column ID is missing");
            for(const auto &attribute:owner.visible)if(attribute->expr_id()==field->second->expr_id())
                return c::NodeFactory<c::OuterReference>::make(access,attribute);
            throw std::invalid_argument("Catalyst ingress outer reference escapes its lexical input scope");
        }
        if (value->kind==ExpressionKind::Scalar && value->name=="__cspark_native_subquery") {
            require(query_ && value->integer>0 && uint64_t(value->integer)<=query_->native_blocks[block_id_-1].subqueries.size(),
                "Catalyst ingress subquery slot is outside its owner");
            const auto &descriptor=query_->native_blocks[block_id_-1].subqueries[size_t(value->integer)-1];
            require(descriptor.query && descriptor.query<block_id_ && query_->native_blocks[descriptor.query-1].parent==block_id_,
                "Catalyst ingress expression subquery has a different lexical owner");
            Builder nested(connection_,read_builder_,expanded_entries_,bound_values_,inline_values_);
            nested.outer_=outer_;nested.outer_.push_back({this,block_id_,visible});
            auto plan=nested.build_block(*query_,descriptor.query);
            auto outer=c::SubExprUtils::get_outer_references(*plan);
            if(descriptor.kind==NativeQuerySubqueryKind::Scalar)
                return c::NodeFactory<c::ScalarSubquery>::make(access,plan,outer);
            if(descriptor.kind==NativeQuerySubqueryKind::Exists)
                return c::NodeFactory<c::Exists>::make(access,plan,outer);
            // IN and NOT IN are PG's = ANY and <> ALL descriptions. Keep row
            // order and all RHS columns; arbitrary quantified operators have
            // a separate compatibility boundary rather than SQL reparsing.
            c::Expression::Children values;
            c::Project::ProjectList outputs;
            Builder rhs_builder(connection_,read_builder_,expanded_entries_,bound_values_,inline_values_);
            rhs_builder.quantified_output_=plan->output();
            const bool negate=descriptor.kind==NativeQuerySubqueryKind::All;
            std::vector<Expression> comparisons;
            std::function<void(const Expression &)> collect=[&](const Expression &test) {
                if(test && test->kind==(negate?ExpressionKind::Or:ExpressionKind::And))for(const auto &child:test->children)collect(child);
                else comparisons.push_back(test);
            };
            collect(descriptor.test);
            require(comparisons.size()==plan->output().size(),"Catalyst ingress quantified row width");
            for(size_t i=0;i<comparisons.size();++i) {
                const auto &test=comparisons[i];
                require(test && test->kind==ExpressionKind::Compare && test->children.size()==2 &&
                    test->name==(negate?"<>":"="),"Catalyst ingress requires IN/NOT IN quantified equality");
                auto slot=test->children[1];
                while(slot && slot->kind==ExpressionKind::Cast && slot->children.size()==1)slot=slot->children[0];
                require(slot && slot->kind==ExpressionKind::Scalar && slot->name=="__cspark_native_subquery_column" &&
                    slot->integer==int64_t(i+1),"Catalyst ingress IN requires ordered quantified output slots");
                values.push_back(scalar(test->children[0],visible));
                auto right=rhs_builder.scalar(test->children[1],plan->output());
                require(right->data_type().EqualsIncludingCollation(values.back()->data_type()),
                    "Catalyst ingress IN requires the actual PG comparison coercions");
                outputs.push_back(c::NodeFactory<c::Alias>::make(access,right,plan->output()[i]->name()));
            }
            plan=c::NodeFactory<c::Project>::make(access,outputs,plan);
            auto list=c::NodeFactory<c::ListQuery>::make(access,plan,outer,c::ExprId::new_expr_id(),int32_t(values.size()));
            auto in=CatalystExpressionCompiler(connection_,c::AttributeSeq(visible)).bind_in_subquery(
                c::NodeFactory<c::InSubquery>::make(access,values,list));
            return negate?c::Expression::Ptr(c::NodeFactory<c::Not>::make(access,in)):c::Expression::Ptr(in);
        }
        if (value->kind==ExpressionKind::Scalar && value->name=="__cspark_native_window") {
            require(value->children.empty() && !value->relation_id && !value->column_id && value->qualifier.empty() &&
                value->integer>0 && uint64_t(value->integer)<=window_slots_.size(),
                "Catalyst ingress window slot is outside its scope or has forged metadata");
            const auto &attribute=window_slots_.at(size_t(value->integer)-1);
            require(attribute->data_type().EqualsIncludingCollation(decode_duckdb_type(value->type)),
                "Catalyst ingress window slot type differs from its actual definition");
            for (const auto &candidate:visible) if (candidate->expr_id()==attribute->expr_id()) return candidate;
            throw std::invalid_argument("Catalyst ingress window slot escapes its input scope");
        }
        if (value->kind==ExpressionKind::Scalar && value->name=="__cspark_native_grouping") {
            require(grouping_slot_ && std::any_of(visible.begin(),visible.end(),[&](const auto &field) {
                return field->expr_id() == grouping_slot_->expr_id();}), "Catalyst ingress GROUPING escapes its aggregate scope");
            require(value->type.kind == TypeKind::Integer, "Catalyst ingress GROUPING output type");
            // PG's existing GROUPING descriptor is int4. Native GROUPING stays
            // BIGINT; DuckDB owns the explicit output-boundary conversion.
            return CatalystExpressionCompiler(connection_,c::AttributeSeq(visible)).bind_cast(
                c::NodeFactory<c::Cast>::make(access,grouping_slot_,d::LogicalType::INTEGER));
        }
        if (value->kind==ExpressionKind::Scalar && value->name=="__cspark_native_aggregate") {
            require(value->children.empty() && !value->relation_id && !value->column_id && value->integer>0 &&
                uint64_t(value->integer)<=aggregate_slots_.size(),"Catalyst ingress aggregate slot is outside its scope");
            const auto slot=size_t(value->integer);const auto &attribute=aggregate_slots_.at(slot-1);
            for (const auto &candidate:visible) if (candidate->expr_id()==attribute->expr_id()) {
                used_aggregate_slots_.insert(slot);return candidate;
            }
            throw std::invalid_argument("Catalyst ingress aggregate slot escapes its input scope");
        }
        if (value->kind==ExpressionKind::Column) {
            const auto found=attributes_.find({value->relation_id,value->column_id});require(found!=attributes_.end(),"Catalyst ingress column ID is missing");
            for (const auto &attribute:visible) if (attribute->expr_id()==found->second->expr_id()) {
                return attribute; // The actual bound field owns its type, including derived native results.
            }
            throw std::invalid_argument("Catalyst ingress column escapes its input scope");
        }
        if (value->kind == ExpressionKind::Cast) {
            require(value->children.size() == 1, "Catalyst ingress Cast requires one argument");
            auto child = scalar(value->children[0],visible);
            return CatalystExpressionCompiler(connection_,c::AttributeSeq(visible)).bind_cast(
                c::NodeFactory<c::Cast>::make(access,std::move(child),decode_duckdb_type(value->type)));
        }
        if (value->kind==ExpressionKind::Integer) {
            require(value->children.empty(),"Catalyst ingress integer arity");auto type=decode_duckdb_type(value->type);require(type.IsIntegral(),"Catalyst ingress integer type is not integral");return c::NodeFactory<c::Literal>::make(access, d::Value::BIGINT(value->integer).DefaultCastAs(type));
        }
        if (value->kind==ExpressionKind::DecimalLiteral || value->kind==ExpressionKind::DoubleLiteral ||
                value->kind==ExpressionKind::DateLiteral) {
            require(value->children.empty(),"Catalyst ingress typed literal arity");
            const auto type=decode_duckdb_type(value->type);
            require((value->kind==ExpressionKind::DecimalLiteral && type.id()==d::LogicalTypeId::DECIMAL) ||
                (value->kind==ExpressionKind::DoubleLiteral && (type==d::LogicalType::DOUBLE || type==d::LogicalType::FLOAT)) ||
                (value->kind==ExpressionKind::DateLiteral && type==d::LogicalType::DATE),"Catalyst ingress typed literal domain");
            return c::NodeFactory<c::Literal>::make(access,d::Value(value->name).DefaultCastAs(type));
        }
        if (value->kind==ExpressionKind::Add || value->kind==ExpressionKind::Subtract ||
                value->kind==ExpressionKind::Multiply || value->kind==ExpressionKind::Divide) {
            require(value->children.size()==2,"Catalyst ingress binary arithmetic arity");
            if (offset_descriptor(value)) return column_offset(value,visible);
            auto left=scalar(value->children[0],visible),right=scalar(value->children[1],visible);
            CatalystExpressionCompiler compiler(connection_,c::AttributeSeq(visible));
            if (left->data_type()==d::LogicalType::DATE &&
                    (value->kind==ExpressionKind::Add || value->kind==ExpressionKind::Subtract)) {
                require(right->data_type()==d::LogicalType::INTEGER || right->data_type()==d::LogicalType::SMALLINT ||
                    right->data_type()==d::LogicalType::TINYINT,"Catalyst ingress DATE arithmetic requires a prepared day count");
                if (right->data_type()!=d::LogicalType::INTEGER)
                    right=compiler.bind_cast(c::NodeFactory<c::Cast>::make(access,right,d::LogicalType::INTEGER));
                if (value->kind==ExpressionKind::Add) return c::NodeFactory<c::DateAdd>::make(access,left,right);
                return c::NodeFactory<c::DateSub>::make(access,left,right);
            }
            execution::PlanningBorrow<const c::BinaryArithmetic> raw;
            if (value->kind==ExpressionKind::Add) raw=c::NodeFactory<c::Add>::make(access,left,right);
            else if (value->kind==ExpressionKind::Subtract) raw=c::NodeFactory<c::Subtract>::make(access,left,right);
            else if (value->kind==ExpressionKind::Multiply) raw=c::NodeFactory<c::Multiply>::make(access,left,right);
            else {
                const auto result=decode_duckdb_type(value->type);
                const bool integral=result==d::LogicalType::TINYINT || result==d::LogicalType::SMALLINT ||
                    result==d::LogicalType::INTEGER || result==d::LogicalType::BIGINT;
                require(integral || result==d::LogicalType::DOUBLE,"Catalyst ingress Divide requires a qualified integral or DOUBLE result");
                const auto target=integral?d::LogicalType::BIGINT:d::LogicalType::DOUBLE;
                for (auto *operand : {&left,&right}) {
                    const auto type=(*operand)->data_type();
                    require(integral?(type==d::LogicalType::TINYINT || type==d::LogicalType::SMALLINT ||
                        type==d::LogicalType::INTEGER || type==d::LogicalType::BIGINT):type.IsNumeric(),
                        "Catalyst ingress Divide operand domain is not qualified");
                    if (!type.EqualsIncludingCollation(target))
                        *operand=compiler.bind_cast(c::NodeFactory<c::Cast>::make(access,*operand,target));
                }
                raw=integral?execution::PlanningBorrow<const c::BinaryArithmetic>(c::NodeFactory<c::IntegralDivide>::make(access,left,right)):
                    execution::PlanningBorrow<const c::BinaryArithmetic>(c::NodeFactory<c::Divide>::make(access,left,right));
                auto bound=bind_native_binary_arithmetic(connection_,raw);
                if (integral && result!=target)
                    return compiler.bind_cast(c::NodeFactory<c::Cast>::make(access,bound,result));
                return bound;
            }
            return bind_native_binary_arithmetic(connection_,raw);
        }
        if (value->kind==ExpressionKind::Null) { require(value->children.empty(),"Catalyst ingress NULL arity");return c::NodeFactory<c::Literal>::make(access, d::Value(decode_duckdb_type(value->type))); }
        if (value->kind==ExpressionKind::BooleanLiteral) { require(value->children.empty() && (value->integer==0 || value->integer==1) && decode_duckdb_type(value->type)==d::LogicalType::BOOLEAN,"Catalyst ingress BOOLEAN literal contract");return c::NodeFactory<c::Literal>::make(access, d::Value::BOOLEAN(value->integer!=0)); }
        if (value->kind==ExpressionKind::TextLiteral) { require(value->children.empty() && decode_duckdb_type(value->type)==d::LogicalType::VARCHAR,"Catalyst ingress text literal contract");return c::NodeFactory<c::Literal>::make(access, d::Value(value->name)); }
        if (value->kind==ExpressionKind::And || value->kind==ExpressionKind::Or) {
            require(value->children.size()>=2,"Catalyst ingress boolean arity");
            // The bound PG representation is n-ary; permanent Spark nodes
            // remain binary. Charge the additional nodes, keep leaf order,
            // and reuse the source helper rather than building a deep spine.
            consume_entries(value->children.size()-2);
            c::Expression::Children operands;
            operands.reserve(value->children.size());
            for (const auto &child:value->children) {
                auto operand=scalar(child,visible);
                require(operand->data_type()==d::LogicalType::BOOLEAN,"Catalyst ingress boolean operands");
                operands.push_back(std::move(operand));
            }
            return build_balanced_predicate(std::move(operands),
                [&](const c::Expression::Ptr &left,const c::Expression::Ptr &right)->c::Expression::Ptr {
                    if (value->kind==ExpressionKind::And) return c::NodeFactory<c::And>::make(access,left,right);
                    return c::NodeFactory<c::Or>::make(access,left,right);
                });
        }
        if(value->kind==ExpressionKind::Coalesce) {
            require(!value->children.empty(),"Catalyst ingress COALESCE requires at least one operand");
            c::Expression::Children children;
            for(const auto &child:value->children)children.push_back(scalar(child,visible));
            auto result=c::NodeFactory<c::Coalesce>::make(access,children);
            require(!result->check_input_data_types().is_failure(),"Catalyst ingress COALESCE requires PG-aligned branch types");
            return result;
        }
        if(value->kind==ExpressionKind::Case) {
            require(value->children.size()>=3 && value->children.size()%2==1,"Catalyst ingress CASE branch layout");
            c::CaseWhen::Branches branches;
            for(size_t i=0;i+1<value->children.size();i+=2)
                branches.emplace_back(scalar(value->children[i],visible),scalar(value->children[i+1],visible));
            auto result=c::NodeFactory<c::CaseWhen>::make(access,branches,scalar(value->children.back(),visible));
            require(!result->check_input_data_types().is_failure(),"Catalyst ingress CASE requires BOOLEAN tests and PG-aligned branch types");
            return result;
        }
        if (value->kind==ExpressionKind::Scalar && value->name=="abs") {
            require(value->children.size()==1,"Catalyst ingress ABS arity");
            return bind_native_unary_arithmetic(connection_,c::NodeFactory<c::Abs>::make(access,scalar(value->children[0],visible)));
        }
        if (value->kind==ExpressionKind::Scalar && value->name=="not") {
            require(value->children.size()==1,"Catalyst ingress NOT arity");
            auto child=scalar(value->children[0],visible);
            require(child->data_type()==d::LogicalType::BOOLEAN,"Catalyst ingress NOT operand");
            return c::NodeFactory<c::Not>::make(access,child);
        }
        if (value->kind==ExpressionKind::Scalar && value->name=="distinct_from") {
            require(value->children.size()==2,"Catalyst ingress DISTINCT FROM arity");
            consume_entries(1); // One bound description becomes Not(EqualNullSafe).
            auto left=scalar(value->children[0],visible);
            auto right=scalar(value->children[1],visible);
            coerce_comparison_inputs(left,right,d::ExpressionType::COMPARE_NOT_DISTINCT_FROM,visible);
            auto equality=CatalystExpressionCompiler(connection_,c::AttributeSeq(visible)).bind_equality(
                c::NodeFactory<c::EqualNullSafe>::make(access,left,right));
            return c::NodeFactory<c::Not>::make(access,equality);
        }
        if (value->kind==ExpressionKind::IsNull || value->kind==ExpressionKind::IsNotNull) { require(value->children.size()==1,"Catalyst ingress null predicate arity");auto child=scalar(value->children[0],visible);if(value->kind==ExpressionKind::IsNull)return c::NodeFactory<c::IsNull>::make(access, child);return c::NodeFactory<c::IsNotNull>::make(access, child); }
        if (value->kind==ExpressionKind::Compare) {
            require(value->children.size()==2,"Catalyst ingress comparison arity");
            auto left=scalar(value->children[0],visible),right=scalar(value->children[1],visible);
            d::ExpressionType operation;
            if (value->name=="=" || value->name=="<>") operation=d::ExpressionType::COMPARE_EQUAL;
            else if (value->name=="<") operation=d::ExpressionType::COMPARE_LESSTHAN;
            else if (value->name=="<=") operation=d::ExpressionType::COMPARE_LESSTHANOREQUALTO;
            else if (value->name==">") operation=d::ExpressionType::COMPARE_GREATERTHAN;
            else if (value->name==">=") operation=d::ExpressionType::COMPARE_GREATERTHANOREQUALTO;
            else throw std::invalid_argument("Catalyst ingress comparison operator is not yet supported");
            coerce_comparison_inputs(left,right,operation,visible);
            execution::PlanningBorrow<const c::BinaryComparison> result;
            if(value->name=="=" || value->name=="<>") result=c::NodeFactory<c::EqualTo>::make(access, left,right);
            else if(value->name=="<") result=c::NodeFactory<c::LessThan>::make(access, left,right);
            else if(value->name=="<=") result=c::NodeFactory<c::LessThanOrEqual>::make(access, left,right);
            else if(value->name==">") result=c::NodeFactory<c::GreaterThan>::make(access, left,right);
            else if(value->name==">=") result=c::NodeFactory<c::GreaterThanOrEqual>::make(access, left,right);
            else throw std::invalid_argument("Catalyst ingress comparison operator is not yet supported");
            if (value->name=="<>") consume_entries(1);
            auto bound=CatalystExpressionCompiler(connection_,c::AttributeSeq(visible)).bind_comparison(result);
            if (value->name=="<>") return c::NodeFactory<c::Not>::make(access,bound);
            return bound;
        }
        throw std::invalid_argument("Catalyst ingress scalar family is not yet supported");
    }
    struct OuterScope { const Builder *builder; uint32_t block; c::LogicalPlan::Attributes visible; };
    std::vector<OuterScope> outer_;
    c::LogicalPlan::Attributes quantified_output_;
    const NativeQuery *query_=nullptr;
    uint32_t block_id_=0;
    d::Connection &connection_;
    const NativeQueryTable::ReadBuilder read_builder_;
    size_t &expanded_entries_; // Stack-local translation budget; never stored in the planning graph.
    BoundValues &bound_values_; // Query-construction stack only; no materialization or output authority.
    const execution::PlanningBorrow<const NativeInlineTableEvaluator> inline_values_; // Same owner frame only.
    std::map<std::pair<uint32_t,uint32_t>,c::AttributePtr> attributes_;
    // Construction-only binding of admitted group descriptors to Aggregate
    // output identities; not a query-result cache or runtime state.
    std::vector<std::pair<Expression,c::AttributePtr>> group_outputs_;
    c::LogicalPlan::Attributes aggregate_slots_;
    c::AttributePtr grouping_slot_;
    c::LogicalPlan::Attributes window_slots_;
    std::set<size_t> used_aggregate_slots_;
};
}
NativeQueryTable::GCArgs NativeQueryTable::prepare(c::PlanningOwnerAccess &access, BoundRelation relation, ReadBuilder read_builder) {
    auto native_relation = c::qualify_native(std::move(relation));
    auto builder = c::FieldCodec<ReadBuilder>::store(access, read_builder);
    return {Fields(std::make_tuple(std::move(native_relation), std::move(builder)))};
}
NativeQueryTable::NativeQueryTable(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : c::Table(access), c::SupportsRead(), fields_(std::move(args.fields)) {
    static_assert(std::is_nothrow_move_constructible_v<Fields>);
}
std::set<c::TableCapability> NativeQueryTable::capabilities() const {
    if (read_builder()) return {c::TableCapability::BATCH_READ};
    return {};
}
execution::PlanningBorrow<const c::ScanBuilder> NativeQueryTable::new_scan_builder(const c::CaseInsensitiveStringMap &options) const {
    auto provider = read_builder();
    if (!provider) throw c::UnsupportedScanPath("NativeQueryTable read provider unavailable");
    auto builder = provider(relation(), options);
    if (!builder) throw c::UnsupportedScanPath("NativeQueryTable read provider returned null ScanBuilder");
    return builder;
}
std::vector<c::Column::Ptr> NativeQueryTable::columns() const {
    auto access = execution::CurrentAccess::get();
    std::vector<c::Column::Ptr> columns;
    for (const auto &column : relation().definition.schema)
        columns.push_back(c::Column::create(access, column.name, c::AnnotatedType(decode_duckdb_type(column.type)), column.nullable));
    return columns;
}
c::PlanSchema NativeQueryTable::schema() const { return c::CatalogV2Util::v2_columns_to_struct_type(columns()); }
c::LogicalPlan::Ptr build_catalyst_query(d::Connection &connection, const NativeQuery &query,
        NativeQueryTable::ReadBuilder read_builder) {
    size_t expanded_entries=0;
    BoundValues values;
    return Builder(connection, std::move(read_builder),expanded_entries,values).build(query);
}
c::LogicalPlan::Ptr build_catalyst_query(NativePlanningConnection connection, const NativeQuery &query,
        NativeQueryTable::ReadBuilder read_builder) {
    require(bool(connection),"Catalyst bound ingress requires its controlled native Connection");
    auto access=execution::CurrentAccess::get();
    auto values=c::NodeFactory<NativeInlineTableEvaluator>::make(access,connection);
    size_t expanded_entries=0;
    BoundValues templates;
    return Builder(*connection.get(),std::move(read_builder),expanded_entries,templates,values).build(query);
}
c::LogicalPlan::Ptr lower_native_count_grouping_sets(const c::LogicalPlan::Ptr &plan) {
    require(bool(plan), "null native grouping sets plan");
    std::unordered_set<const c::LogicalPlan *> adapted;
    return plan->transform_up([&](const c::LogicalPlan::Ptr &node) -> std::optional<c::LogicalPlan::Ptr> {
        const auto children = node->children();
        const bool upper = std::any_of(children.begin(),children.end(),[&](const auto &child) {return adapted.count(&*child);});
        if (upper) {
            require(children.size() == 1 && (c::CurrentAccess::get().cast<const c::Project>(node) ||
                c::CurrentAccess::get().cast<const c::Filter>(node)),
                "native grouping sets consumers require Project/Filter");
            const auto visible = children[0]->output();
            auto rewritten = node->map_expressions([&](const c::Expression::Ptr &expression) {
                return expression->transform_down([&](const c::Expression::Ptr &value) -> std::optional<c::Expression::Ptr> {
                    const auto attribute = c::CurrentAccess::get().cast<const c::AttributeReference>(value);
                    if (!attribute) return {};
                    const auto found = std::find_if(visible.begin(),visible.end(),[&](const auto &input) {return input->expr_id() == attribute->expr_id();});
                    if (found == visible.end() || (*found)->nullable() == attribute->nullable()) return {};
                    return attribute->with_nullability((*found)->nullable());
                });
            });
            adapted.insert(&*rewritten);return rewritten;
        }
        const auto aggregate = c::CurrentAccess::get().cast<const c::Aggregate>(node);
        if (!aggregate || aggregate->grouping_expressions().size() != 1) return {};
        const auto grouping = aggregate->grouping_expressions()[0];
        const auto sets = c::CurrentAccess::get().cast<const c::BaseGroupingSets>(grouping);
        if (!sets) return {};
        const auto raw = sets->grouping_sets();
        if (const auto explicit_sets = c::CurrentAccess::get().cast<const c::GroupingSets>(grouping)) {
            require(explicit_sets->user_given_group_by_exprs().empty() && !explicit_sets->legacy_appended_user_group_by(),
                "native grouping sets excludes appended user grouping expressions");
            require(raw.size() == 2 && raw[0].size() == 1 && raw[1].empty(),
                "native grouping sets requires exactly ((key), ())");
        } else {
            require((c::CurrentAccess::get().cast<const c::Rollup>(grouping) ||
                c::CurrentAccess::get().cast<const c::Cube>(grouping)) && raw.size() == 1 && raw[0].size() == 1,
                "native ROLLUP/CUBE requires one grouping unit with one column");
        }
        // Bound the raw domain before Cube expands its power set. The original
        // Spark node owns expansion; this adapter only admits the single-key case.
        const auto selected = sets->selected_group_by_exprs();
        require(selected.size() == 2 && selected[0].size() == 1 && selected[1].empty(),
            "native grouping analytics requires exactly ((key), ()) after expansion");
        const auto key = c::CurrentAccess::get().cast<const c::AttributeReference>(selected[0][0]);
        require(key && key->resolved() && key->deterministic(), "native grouping sets requires one bound grouping column");
        auto seed = aggregate->child();
        while (c::CurrentAccess::get().cast<const c::Project>(seed) || c::CurrentAccess::get().cast<const c::Filter>(seed) ||
                c::CurrentAccess::get().cast<const c::SubqueryAlias>(seed)) {
            for (const auto &expression : seed->expressions())
                require(expression && expression->deterministic(), "native grouping sets requires deterministic input");
            require(seed->children().size() == 1, "native grouping sets seed arity");
            seed = seed->children()[0];
        }
        require(c::CurrentAccess::get().cast<const c::DataSourceV2Relation>(seed) ||
            c::CurrentAccess::get().cast<const c::DataSourceV2ScanRelation>(seed),
            "native grouping sets requires its actual fixed-source input");
        auto access = c::CurrentAccess::get();
        c::Aggregate::AggregateList grouped, total;
        size_t counts = 0;
        for (const auto &named : aggregate->aggregate_expressions()) {
            const auto alias = access.cast<const c::Alias>(named);
            const c::Expression::Ptr value = alias ? alias->child() : c::Expression::Ptr(named);
            const auto count = access.cast<const c::AggregateExpression>(value);
            c::Expression::Ptr left, right;
            if (count) {
                require(count->mode() == c::AggregateMode::Complete && !count->is_distinct() && !count->filter() &&
                    native_count_role(*count->aggregate_function()) != NativeCountRole::None,
                    "native grouping sets supports ordinary bound COUNT only");
                const auto arguments = count->aggregate_function()->children();
                require(arguments.empty() || (arguments.size() == 1 && access.cast<const c::AttributeReference>(arguments[0])),
                    "native grouping sets COUNT requires a column argument");
                ++counts;left = value;right = value;
            } else if (const auto flag = access.cast<const c::Grouping>(value)) {
                require(flag->child()->semantic_equals(*key) && flag->data_type() == d::LogicalType::BIGINT,
                    "native GROUPING requires the actual single grouping column and BIGINT result");
                left = c::NodeFactory<c::Literal>::make(access,d::Value::BIGINT(0));
                right = c::NodeFactory<c::Literal>::make(access,d::Value::BIGINT(1));
            } else if (const auto id = access.cast<const c::GroupingID>(value)) {
                const auto arguments = id->group_by_exprs();
                require(arguments.empty() || (arguments.size() == 1 && arguments[0]->semantic_equals(*key)),
                    "native grouping_id differs from the grouping column");
                require(id->data_type() == d::LogicalType::BIGINT, "native grouping_id requires BIGINT");
                left = c::NodeFactory<c::Literal>::make(access,d::Value::BIGINT(0));
                right = c::NodeFactory<c::Literal>::make(access,d::Value::BIGINT(1));
            } else {
                require(value->semantic_equals(*key), "native grouping sets output requires key, grouping_id or COUNT");
                left = key;right = c::NodeFactory<c::Literal>::make(access,d::Value(key->data_type()));
            }
            grouped.push_back(c::NodeFactory<c::Alias>::make(access,left,named->name(),named->expr_id(),named->qualifier(),std::optional<c::Metadata>(named->metadata())));
            total.push_back(c::NodeFactory<c::Alias>::make(access,right,named->name(),named->expr_id(),named->qualifier(),std::optional<c::Metadata>(named->metadata())));
        }
        require(counts > 0, "native grouping sets requires COUNT results");
        const auto local = c::NodeFactory<c::Aggregate>::make(access,c::LogicalPlan::Expressions{key},grouped,aggregate->child());
        const auto global = c::NodeFactory<c::Aggregate>::make(access,c::LogicalPlan::Expressions{},total,aggregate->child());
        const auto united = c::NodeFactory<c::Union>::make(access,std::vector<c::LogicalPlan::Ptr>{local,global});
        adapted.insert(&*united);return united;
    });
}
}
