#include <duckdb/main/connection.hpp>
#include <unordered_set>
#include "lemo/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include <algorithm>
#include "lemo/catalyst/expressions/grouping.hpp"
#include "lemo/native_planning/catalyst_query.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_inline_table.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/native_planning/catalyst_ranking_window.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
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
        return build_block(query,query.native_root);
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
        size_t local_entries=1+block.output_schema.size()*3+block.joins.size();
        for (const auto &input:block.inputs) local_entries+=input.schema.size()+1;
        consume_entries(local_entries);
        require(!block.materialized,"Catalyst ingress materialized query block requires its shared execution owner");
        require(block.distinct_on.empty() && block.subqueries.empty() && !block.project_set && !block.with_ties,
            "Catalyst ingress relational shape is not yet supported");
        if (block.kind!=NativeQueryKind::Select) return build_set(query,block);
        // parent records lexical ownership, not permission to capture fields.
        // This builder only resolves this block's explicit bound input IDs;
        // outer/subquery markers retain their explicit unsupported path.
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
            } else if (input.kind!=NativeQueryInputKind::Existing) {
                throw std::invalid_argument("Catalyst ingress generator input requires its own lowering");
            } else if (input.query) {
                require(!input.source && input.query<id,"Catalyst ingress derived input must precede its owner");
                // No name lookup or parent-scope reuse: the child allocates its
                // own scan/output/aggregate identities, including repeated refs.
                Builder nested(connection_,read_builder_,expanded_entries_,bound_values_,inline_values_);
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
                require(output[i]->data_type().EqualsIncludingCollation(decode_duckdb_type(input.schema[i].type)),
                    "Catalyst ingress derived input type disagrees with its bound schema");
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
        const bool fixed_scalar_input=block.inputs.size()==1 && !block.aggregation && block.windows.empty() &&
            (block.joins.empty() || (block.joins.size()==1 && block.join_root==1 &&
             block.joins[0].source==1 && !block.joins[0].condition));
        if (block.filter) { auto filter=scalar(block.filter,root->output(),fixed_scalar_input);require(filter->data_type()==d::LogicalType::BOOLEAN,"Catalyst ingress filter is not BOOLEAN");root=c::NodeFactory<c::Filter>::make(access, filter,root); }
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
            const bool offset=projection.expression && (projection.expression->kind==ExpressionKind::Add ||
                projection.expression->kind==ExpressionKind::Subtract);
            if(offset) require(fixed_scalar_input,
                "Catalyst ingress arithmetic Project requires one nonaggregate fixed input");
            auto value=offset?column_offset(projection.expression,root->output()):scalar(projection.expression,root->output());
            require(value->data_type().EqualsIncludingCollation(decode_duckdb_type(block.output_schema[i].type)),"Catalyst ingress expression type disagrees with PG output");
            require(projection.name==block.output_schema[i].name,"Catalyst ingress output name mismatch");
            projections.push_back(c::NodeFactory<c::Alias>::make(access, value,projection.name));
        }
        auto project=c::NodeFactory<c::Project>::make(access, std::move(projections),root);
        auto result=terminal(block,std::move(project),fixed_scalar_input);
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
        // Reuse the native evaluator and immutable collection used by the
        // translated inline-table mechanism; do not parse VALUES SQL or send
        // business source rows through a new evaluator or Task codec.
        auto table=c::NodeFactory<c::ResolvedInlineTable>::make(access,std::move(rows),output);
        auto data=inline_values_->evaluate(*table);
        require(data && data->row_count()==input.rows.size(),"Catalyst bound VALUES changed its row bag");
        const auto native=native_local_relation_data(*data);
        if (std::any_of(output.begin(),output.end(),[](const auto &field) { return !field->nullable(); }))
            native->for_each_chunk([&](const d::DataChunk &batch) {
                for (size_t col=0;col<output.size();++col) if (!output[col]->nullable())
                    for (d::idx_t row=0;row<batch.size();++row)
                        require(!batch.GetValue(col,row).IsNull(),"Catalyst bound VALUES contradicts a nonnullable PG column");
            });
        auto local=c::NodeFactory<c::LocalRelation>::make(access,std::move(output),data);
        bound_values_.emplace(&input,local);
        return local;
    }
    c::LogicalPlan::Ptr check_block_output(const NativeQueryBlock &block,const c::LogicalPlan::Ptr &plan) const {
        require(bool(plan),"Catalyst ingress query block produced no LP");
        const auto output=plan->output();
        require(output.size()==block.output_schema.size(),"Catalyst ingress query block output arity");
        for (size_t i=0;i<output.size();++i)
            require(output[i]->data_type().EqualsIncludingCollation(decode_duckdb_type(block.output_schema[i].type)) &&
                output[i]->name()==block.output_schema[i].name,
                "Catalyst ingress query block output disagrees with its PG declaration");
        return plan;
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
            if (!value->data_type().EqualsIncludingCollation(target))
                value=CatalystExpressionCompiler(connection_,c::AttributeSeq(output)).bind_cast(
                    c::NodeFactory<c::Cast>::make(access,value,target));
            projected.push_back(c::NodeFactory<c::Alias>::make(access,value,block.output_schema[i].name));
        }
        return c::NodeFactory<c::Project>::make(access,std::move(projected),std::move(child));
    }
    c::LogicalPlan::Ptr build_set(const NativeQuery &query,const NativeQueryBlock &block) {
        auto access=execution::CurrentAccess::get();
        Builder left_builder(connection_,read_builder_,expanded_entries_,bound_values_,inline_values_),right_builder(connection_,read_builder_,expanded_entries_,bound_values_,inline_values_);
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
        return check_block_output(block,terminal(block,std::move(project),true));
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
    c::LogicalPlan::Ptr terminal(const NativeQueryBlock &block,execution::PlanningBorrow<const c::Project> project,
            bool allow_column_offsets) {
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
            bool missing=false;
            for(const auto &key:block.order) {
                require(bool(key.expression),"Catalyst ingress ORDER BY requires an expression");
                const bool arithmetic=key.expression->kind==ExpressionKind::Add || key.expression->kind==ExpressionKind::Subtract;
                const auto &descriptor=key.expression;
                if (arithmetic) require(allow_column_offsets,
                    "Catalyst ingress arithmetic ORDER BY requires its qualified bound input");
                const auto expression=arithmetic?column_offset(descriptor,input):scalar(descriptor,input);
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
                    require(arithmetic || bool(access.cast<const c::AttributeReference>(expression)),
                        "Catalyst ingress hidden ORDER BY requires an actual bound attribute or qualified arithmetic");
                    if(arithmetic) {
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
            require(group && group->kind==ExpressionKind::Column && group->children.empty(),
                "Catalyst ingress Aggregate grouping key requires an actual attribute");
            auto attribute=access.cast<const c::AttributeReference>(scalar(group,input));
            require(bool(attribute), "Catalyst ingress Aggregate grouping key requires an actual attribute");
            groups.push_back(attribute);
            // Repeated bound grouping entries retain their order in the grouping
            // tuple, but expose the same input identity only once to consumers.
            if (std::none_of(outputs.begin(),outputs.end(),[&](const auto &output) {
                    return output->expr_id()==attribute->expr_id();
                })) outputs.push_back(attribute);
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
            require(function->data_type().EqualsIncludingCollation(decode_duckdb_type(call.type)),
                "Catalyst ingress Aggregate result type disagrees with PG descriptor");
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
    c::Expression::Ptr scalar(const Expression &value,const c::LogicalPlan::Attributes &visible,bool predicate_offsets=false) {
        auto result=scalar_value(value,visible,predicate_offsets);
        require(result->data_type().EqualsIncludingCollation(decode_duckdb_type(value->type)),"Catalyst ingress scalar type disagrees with PG descriptor");
        return result;
    }
    c::Expression::Ptr scalar_value(const Expression &value,const c::LogicalPlan::Attributes &visible,bool predicate_offsets) {
        consume_entries(1);
        auto access = execution::CurrentAccess::get();
        require(bool(value),"Catalyst ingress missing expression");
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
                require(attribute->data_type().EqualsIncludingCollation(decode_duckdb_type(value->type)),"Catalyst ingress column type mismatch");return attribute;
            }
            throw std::invalid_argument("Catalyst ingress column escapes its input scope");
        }
        if (value->kind == ExpressionKind::Cast) {
            require(value->children.size() == 1, "Catalyst ingress Cast requires one argument");
            auto child = scalar(value->children[0],visible,predicate_offsets);
            return CatalystExpressionCompiler(connection_,c::AttributeSeq(visible)).bind_cast(
                c::NodeFactory<c::Cast>::make(access,std::move(child),decode_duckdb_type(value->type)));
        }
        if (value->kind==ExpressionKind::Integer) {
            require(value->children.empty(),"Catalyst ingress integer arity");auto type=decode_duckdb_type(value->type);require(type.IsIntegral(),"Catalyst ingress integer type is not integral");return c::NodeFactory<c::Literal>::make(access, d::Value::BIGINT(value->integer).DefaultCastAs(type));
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
                auto operand=scalar(child,visible,predicate_offsets);
                require(operand->data_type()==d::LogicalType::BOOLEAN,"Catalyst ingress boolean operands");
                operands.push_back(std::move(operand));
            }
            return build_balanced_predicate(std::move(operands),
                [&](const c::Expression::Ptr &left,const c::Expression::Ptr &right)->c::Expression::Ptr {
                    if (value->kind==ExpressionKind::And) return c::NodeFactory<c::And>::make(access,left,right);
                    return c::NodeFactory<c::Or>::make(access,left,right);
                });
        }
        if (value->kind==ExpressionKind::Scalar && value->name=="not") {
            require(value->children.size()==1,"Catalyst ingress NOT arity");
            auto child=scalar(value->children[0],visible,predicate_offsets);
            require(child->data_type()==d::LogicalType::BOOLEAN,"Catalyst ingress NOT operand");
            return c::NodeFactory<c::Not>::make(access,child);
        }
        if (value->kind==ExpressionKind::Scalar && value->name=="distinct_from") {
            require(value->children.size()==2,"Catalyst ingress DISTINCT FROM arity");
            consume_entries(1); // One bound description becomes Not(EqualNullSafe).
            auto left=scalar(value->children[0],visible,predicate_offsets);
            auto right=scalar(value->children[1],visible,predicate_offsets);
            auto equality=CatalystExpressionCompiler(connection_,c::AttributeSeq(visible)).bind_equality(
                c::NodeFactory<c::EqualNullSafe>::make(access,left,right));
            return c::NodeFactory<c::Not>::make(access,equality);
        }
        if (value->kind==ExpressionKind::IsNull || value->kind==ExpressionKind::IsNotNull) { require(value->children.size()==1,"Catalyst ingress null predicate arity");auto child=scalar(value->children[0],visible);if(value->kind==ExpressionKind::IsNull)return c::NodeFactory<c::IsNull>::make(access, child);return c::NodeFactory<c::IsNotNull>::make(access, child); }
        if (value->kind==ExpressionKind::Compare) {
            require(value->children.size()==2,"Catalyst ingress comparison arity");
            const auto offset=[](const Expression &child) {
                return child && (child->kind==ExpressionKind::Add || child->kind==ExpressionKind::Subtract);
            };
            const bool arithmetic=predicate_offsets && (offset(value->children[0]) || offset(value->children[1]));
            const auto operand=[&](const Expression &child) {
                return predicate_offsets && offset(child)?column_offset(child,visible):scalar(child,visible);
            };
            auto left=operand(value->children[0]),right=operand(value->children[1]);
            if(arithmetic) {
                // PG int8/int4 comparisons retain the declared literal domain.
                // Validate it first, then widen only INTEGER literals, including
                // typed NULL. No generic column Cast or algebraic rearrangement.
                const auto widen=[&](c::Expression::Ptr input)->c::Expression::Ptr {
                    const auto literal=access.cast<const c::Literal>(input);
                    if(literal && literal->data_type()==d::LogicalType::INTEGER && !literal->type_annotations())
                        return c::NodeFactory<c::Literal>::make(access,literal->value().DefaultCastAs(d::LogicalType::BIGINT));
                    return input;
                };
                left=widen(left);right=widen(right);
                require(left->data_type()==d::LogicalType::BIGINT && right->data_type()==d::LogicalType::BIGINT &&
                    !left->type_annotations() && !right->type_annotations(),
                    "Catalyst ingress arithmetic predicate requires BIGINT operands");
            }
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
    d::Connection &connection_;
    const NativeQueryTable::ReadBuilder read_builder_;
    size_t &expanded_entries_; // Stack-local translation budget; never stored in the planning graph.
    BoundValues &bound_values_; // Query-construction stack only; no materialization or output authority.
    const execution::PlanningBorrow<const NativeInlineTableEvaluator> inline_values_; // Same owner frame only.
    std::map<std::pair<uint32_t,uint32_t>,c::AttributePtr> attributes_;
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
