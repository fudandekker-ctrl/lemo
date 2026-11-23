#include "cspark/native_planning/catalyst_query.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/catalyst_aggregate.hpp"
#include "cspark/native_planning/catalyst_ranking_window.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/boolean_expressions.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/duckdb/types.hpp"
#include "cspark/catalyst/catalog/catalog_v2_util.hpp"
#include <map>
#include <limits>
#include <set>
namespace cspark {
namespace c=catalyst;
namespace d=duckdb;
namespace {
void require(bool value,const char *message) { if (!value) throw std::invalid_argument(message); }
class Builder {
public:
    Builder(d::Connection &connection, NativeQueryTable::ReadBuilder read_builder)
        : connection_(connection), read_builder_(std::move(read_builder)) {}
    c::LogicalPlan::Ptr build(const NativeQuery &query) {
        validate_native_query(query);
        require(!query.native_analysis_only,"Catalyst ingress rejects analysis-only metadata templates");
        require(query.native_blocks.size()==1 && query.native_root==1,"Catalyst ingress query blocks are not yet supported");
        const auto &block=query.native_blocks[0];
        require(block.kind==NativeQueryKind::Select && !block.having && block.grouping_sets.empty() && !block.distinct && block.distinct_on.empty() && block.subqueries.empty() && !block.project_set && !block.with_ties && !block.materialized && block.parent==0,
            "Catalyst ingress relational shape is not yet supported");
        require(block.aggregation || (block.groups.empty() && block.aggregates.empty()),
            "Catalyst ingress aggregate descriptors require an Aggregate scope");
        if (!block.windows.empty()) {
            require(!block.aggregation && block.inputs.size()==1 && block.order.empty() && !block.has_slice &&
                !block.limit && !block.offset &&
                (block.joins.empty() || (block.joins.size()==1 && block.join_root==1 &&
                 block.joins[0].source==1 && !block.joins[0].condition)),
                "Catalyst ingress Window requires one fixed nonaggregate input without terminal clauses");
        }
        if (block.aggregation) {
            require(block.inputs.size()==1 && block.groups.size()<=1 && !block.aggregates.empty() &&
                (block.joins.empty() || (block.joins.size()==1 && block.join_root==1 && block.joins[0].source==1 && !block.joins[0].condition)),
                "Catalyst ingress Aggregate requires one fixed input and global or single grouping key");
        }
        const auto *relations=bound_relations(query);require(relations,"Catalyst ingress fixed relations are missing");
        std::map<uint32_t,const BoundRelation *> definitions;
        for (const auto &relation:*relations) require(definitions.emplace(relation.id,&relation).second,"Catalyst ingress duplicate relation ID");
        std::map<uint32_t,c::LogicalPlan::Ptr> inputs;
        uint32_t occurrence=0;
        for (const auto &input:block.inputs) {
            ++occurrence;
            require(input.kind==NativeQueryInputKind::Existing && input.query==0 && !input.generator && input.rows.empty(),"Catalyst ingress non-fixed input is not yet supported");
            const auto found=definitions.find(input.source);require(found!=definitions.end(),"Catalyst ingress fixed source ID is missing");
            const auto &relation=*found->second;require(input.schema==relation.definition.schema,"Catalyst ingress input schema disagrees with fixed source");
            auto table=std::make_shared<NativeQueryTable>(relation, read_builder_);
            auto scan=c::DataSourceV2Relation::create(table);
            c::LogicalPlan::Ptr plan=std::make_shared<c::SubqueryAlias>(input.alias,scan);
            const auto output=plan->output();require(output.size()==input.schema.size(),"Catalyst ingress scan output size");
            for (size_t i=0;i<output.size();++i) require(attributes_.emplace(std::make_pair(occurrence,input.schema[i].id),output[i]).second,"Catalyst ingress duplicate source occurrence");
            require(inputs.emplace(occurrence,std::move(plan)).second,"Catalyst ingress duplicate input occurrence");
        }
        c::LogicalPlan::Ptr root;
        if (block.joins.empty()) {
            require(inputs.size()<=1,"Catalyst ingress multiple inputs require an explicit join tree");
            root=inputs.empty()?std::make_shared<c::OneRowRelation>():inputs.begin()->second;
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
                    require(kind,"Catalyst ingress unknown join kind");nodes[id]=std::make_shared<c::Join>(left,right,c::JoinType::parse(kind),std::move(condition));
                }
            }
            require(nodes.count(block.join_root) && used.at(block.join_root).size()==inputs.size(),"Catalyst ingress join root does not cover all inputs");root=nodes.at(block.join_root);
        }
        if (block.filter) { auto filter=scalar(block.filter,root->output());require(filter->data_type()==d::LogicalType::BOOLEAN,"Catalyst ingress filter is not BOOLEAN");root=std::make_shared<c::Filter>(filter,root); }
        if (block.aggregation) root=aggregate(block,root);
        if (!block.windows.empty()) root=window(block,root);
        std::vector<std::shared_ptr<const c::NamedExpression>> projections;
        require(block.projections.size()==block.output_schema.size(),"Catalyst ingress output arity mismatch");
        for (size_t i=0;i<block.projections.size();++i) {
            const auto &projection=block.projections[i];
            if (block.aggregation) require(projection.expression && (projection.expression->kind==ExpressionKind::Column ||
                (projection.expression->kind==ExpressionKind::Scalar && projection.expression->name=="__cspark_native_aggregate")),
                "Catalyst ingress Aggregate output requires a group attribute or aggregate slot");
            auto value=scalar(projection.expression,root->output());
            require(value->data_type().EqualsIncludingCollation(decode_duckdb_type(block.output_schema[i].type)),"Catalyst ingress expression type disagrees with PG output");
            require(projection.name==block.output_schema[i].name,"Catalyst ingress output name mismatch");
            projections.push_back(std::make_shared<c::Alias>(value,projection.name));
        }
        if (block.aggregation) require(!used_aggregate_slots_.empty(),
            "Catalyst ingress Aggregate output requires a referenced COUNT slot");
        auto project=std::make_shared<c::Project>(std::move(projections),root);
        return terminal(block,std::move(project));
    }
private:
    c::LogicalPlan::Ptr terminal(const NativeQueryBlock &block,std::shared_ptr<const c::Project> project) {
        if(block.order.empty() && !block.has_slice)return project;
        require(block.inputs.size()==1 && !block.aggregation &&
            (block.joins.empty() || (block.joins.size()==1 && block.join_root==1 &&
             block.joins[0].source==1 && !block.joins[0].condition)),
            "Catalyst ingress terminal clauses require one nonaggregate fixed input");
        require(block.has_slice && block.limit && *block.limit>0,
            "Catalyst ingress terminal clauses require a positive LIMIT");
        const auto maximum=uint64_t(std::numeric_limits<int32_t>::max());
        require(*block.limit<=maximum && block.offset<=maximum-*block.limit,
            "Catalyst ingress terminal LIMIT plus OFFSET exceeds INTEGER bounds");
        c::LogicalPlan::Ptr result=project;
        if(!block.order.empty()) {
            const auto input=project->child()->output();const auto output=project->output();
            CatalystExpressionCompiler compiler(connection_,c::AttributeSeq(output));
            c::SortOrder::Ordering order;
            for(const auto &key:block.order) {
                require(key.expression && key.expression->kind==ExpressionKind::Column && key.expression->children.empty(),
                    "Catalyst ingress ORDER BY requires an actual direct projected attribute");
                const auto source=std::dynamic_pointer_cast<const c::AttributeReference>(scalar(key.expression,input));
                require(bool(source),"Catalyst ingress ORDER BY source is not an actual attribute");
                c::AttributePtr selected;
                for(size_t i=0;i<project->project_list().size();++i) {
                    const auto alias=std::dynamic_pointer_cast<const c::Alias>(project->project_list()[i]);
                    const auto reference=alias?std::dynamic_pointer_cast<const c::AttributeReference>(alias->child()):nullptr;
                    if(reference && reference->expr_id()==source->expr_id()) { selected=output[i];break; }
                }
                require(bool(selected),"Catalyst ingress hidden ORDER BY attributes are not yet supported");
                // PG has already resolved its source occurrence/column ID. Resolve
                // that actual value to Project output, never an alias label/slot.
                order.push_back(compiler.bind_order(std::make_shared<c::SortOrder>(selected,
                    key.descending?c::SortDirection::descending():c::SortDirection::ascending(),
                    key.nulls_first?c::NullOrdering::nulls_first():c::NullOrdering::nulls_last())));
            }
            result=std::make_shared<c::Sort>(std::move(order),true,result);
        }
        // Spark AstBuilder.withQueryResultClauses: query Project, global Sort,
        // Offset, then Limit.apply (GlobalLimit(LocalLimit(...))). The original
        // strategy owns upper=limit+offset and its fallback threshold.
        if(block.offset)result=std::make_shared<c::Offset>(std::make_shared<c::Literal>(
            d::Value::INTEGER(int32_t(block.offset))),result);
        return c::Limit::apply(std::make_shared<c::Literal>(d::Value::INTEGER(int32_t(*block.limit))),result);
    }
    c::LogicalPlan::Ptr window(const NativeQueryBlock &block,const c::LogicalPlan::Ptr &child) {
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
                auto attribute=std::dynamic_pointer_cast<const c::AttributeReference>(scalar(key,input));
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
                auto attribute=std::dynamic_pointer_cast<const c::AttributeReference>(scalar(key.expression,input));
                require(bool(attribute),"Catalyst ingress Window ORDER has no actual input attribute");
                orders.push_back(compiler.bind_order(std::make_shared<c::SortOrder>(attribute,
                    key.descending?c::SortDirection::descending():c::SortDirection::ascending(),
                    key.nulls_first?c::NullOrdering::nulls_first():c::NullOrdering::nulls_last())));
                internal_order.push_back(attribute);
            }
            if (outputs.empty()) common_order=orders;
            require(common_order.size()==orders.size(),"Catalyst ingress Window requires one common ORDER specification");
            for (size_t i=0;i<orders.size();++i)
                require(common_order[i]->fast_equals(*orders[i]),"Catalyst ingress Window requires one common ORDER specification");
            std::shared_ptr<const c::RankingWindowFunction> raw;
            if (call.function=="row_number") raw=std::make_shared<c::RowNumber>();
            else if (call.function=="rank") raw=std::make_shared<c::Rank>(internal_order);
            else if (call.function=="dense_rank") raw=std::make_shared<c::DenseRank>(internal_order);
            else throw std::invalid_argument("Catalyst ingress Window requires a canonical native ranking instruction");
            auto function=bind_native_ranking_window(connection_,raw);
            require(function->data_type()==d::LogicalType::BIGINT &&
                function->data_type().EqualsIncludingCollation(decode_duckdb_type(call.type)),
                "Catalyst ingress Window result type disagrees with PG descriptor");
            // PG 17.4 ranking prosupport functions normalize this equivalent
            // ROWS/RANGE subset to ROWS UP/CURRENT ROW. Construct the complete
            // native-bound expression before the application's Before proof;
            // the ordinary Analyzer still owns analysis of the returned LP.
            auto frame=std::make_shared<c::SpecifiedWindowFrame>(c::RowFrame,
                std::make_shared<c::UnboundedPreceding>(),std::make_shared<c::CurrentRow>());
            auto spec=std::make_shared<c::WindowSpecDefinition>(partitions,orders,frame);
            auto expression=std::make_shared<c::WindowExpression>(function,spec);
            auto alias=std::make_shared<c::Alias>(expression,"__native_window_"+std::to_string(window_slots_.size()+1));
            window_slots_.push_back(alias->to_attribute());outputs.push_back(std::move(alias));
        }
        // Keep the complete actual child (including hidden ORDER columns).
        // Only the final public Project may drop or rename these positions.
        return std::make_shared<c::Window>(std::move(outputs),std::move(common_partitions),std::move(common_order),child);
    }
    c::LogicalPlan::Ptr aggregate(const NativeQueryBlock &block,const c::LogicalPlan::Ptr &child) {
        const auto input=child->output();
        c::LogicalPlan::Expressions groups;
        c::Aggregate::AggregateList outputs;
        for (const auto &group:block.groups) {
            require(group && group->kind==ExpressionKind::Column && group->children.empty(),
                "Catalyst ingress Aggregate grouping key requires an actual attribute");
            auto attribute=std::dynamic_pointer_cast<const c::AttributeReference>(scalar(group,input));
            require(attribute && (attribute->data_type()==d::LogicalType::BIGINT || attribute->data_type()==d::LogicalType::INTEGER),
                "Catalyst ingress Aggregate grouping key requires INTEGER or BIGINT");
            groups.push_back(attribute);outputs.push_back(attribute);
        }
        // PG has already admitted the function OID/namespace. The wire carries
        // canonical builtin instructions, not an independently verifiable OID.
        // These native adapters additionally qualify the fixed kernel identity.
        for (const auto &call:block.aggregates) {
            require(!call.distinct && !call.filter,"Catalyst ingress Aggregate DISTINCT/FILTER is not yet supported");
            std::shared_ptr<const c::NativeAggregateFunction> function;
            if (call.function=="count") {
                require(call.arguments.size()==1 && call.arguments[0] && call.arguments[0]->kind==ExpressionKind::Column &&
                    call.arguments[0]->children.empty(),"Catalyst ingress COUNT requires one actual attribute argument");
                auto argument=std::dynamic_pointer_cast<const c::AttributeReference>(scalar(call.arguments[0],input));
                require(bool(argument),"Catalyst ingress COUNT requires an actual attribute argument");
                function=bind_native_count(connection_,argument);
            } else {
                require(call.function=="count_star" && call.arguments.empty(),
                    "Catalyst ingress Aggregate requires a canonical fixed COUNT instruction");
                function=bind_native_count_star(connection_);
            }
            require(function->data_type().EqualsIncludingCollation(decode_duckdb_type(call.type)),
                "Catalyst ingress Aggregate result type disagrees with PG descriptor");
            auto alias=std::make_shared<c::Alias>(function->to_aggregate_expression(),
                "__native_aggregate_"+std::to_string(aggregate_slots_.size()+1));
            aggregate_slots_.push_back(alias->to_attribute());
            outputs.push_back(std::move(alias));
        }
        return std::make_shared<c::Aggregate>(std::move(groups),std::move(outputs),child);
    }
    c::Expression::Ptr scalar(const Expression &value,const c::LogicalPlan::Attributes &visible) {
        auto result=scalar_value(value,visible);
        require(result->data_type().EqualsIncludingCollation(decode_duckdb_type(value->type)),"Catalyst ingress scalar type disagrees with PG descriptor");
        return result;
    }
    c::Expression::Ptr scalar_value(const Expression &value,const c::LogicalPlan::Attributes &visible) {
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
        if (value->kind==ExpressionKind::Integer) {
            require(value->children.empty(),"Catalyst ingress integer arity");auto type=decode_duckdb_type(value->type);require(type.IsIntegral(),"Catalyst ingress integer type is not integral");return std::make_shared<c::Literal>(d::Value::BIGINT(value->integer).DefaultCastAs(type));
        }
        if (value->kind==ExpressionKind::Null) { require(value->children.empty(),"Catalyst ingress NULL arity");return std::make_shared<c::Literal>(d::Value(decode_duckdb_type(value->type))); }
        if (value->kind==ExpressionKind::BooleanLiteral) { require(value->children.empty() && (value->integer==0 || value->integer==1) && decode_duckdb_type(value->type)==d::LogicalType::BOOLEAN,"Catalyst ingress BOOLEAN literal contract");return std::make_shared<c::Literal>(d::Value::BOOLEAN(value->integer!=0)); }
        if (value->kind==ExpressionKind::TextLiteral) { require(value->children.empty() && decode_duckdb_type(value->type)==d::LogicalType::VARCHAR,"Catalyst ingress text literal contract");return std::make_shared<c::Literal>(d::Value(value->name)); }
        if (value->kind==ExpressionKind::And || value->kind==ExpressionKind::Or) {
            require(value->children.size()==2,"Catalyst ingress boolean arity");auto left=scalar(value->children[0],visible),right=scalar(value->children[1],visible);require(left->data_type()==d::LogicalType::BOOLEAN && right->data_type()==d::LogicalType::BOOLEAN,"Catalyst ingress boolean operands");
            if (value->kind==ExpressionKind::And) return std::make_shared<c::And>(left,right);return std::make_shared<c::Or>(left,right);
        }
        if (value->kind==ExpressionKind::IsNull || value->kind==ExpressionKind::IsNotNull) { require(value->children.size()==1,"Catalyst ingress null predicate arity");auto child=scalar(value->children[0],visible);if(value->kind==ExpressionKind::IsNull)return std::make_shared<c::IsNull>(child);return std::make_shared<c::IsNotNull>(child); }
        if (value->kind==ExpressionKind::Compare) {
            require(value->children.size()==2,"Catalyst ingress comparison arity");auto left=scalar(value->children[0],visible),right=scalar(value->children[1],visible);std::shared_ptr<const c::BinaryComparison> result;
            if(value->name=="=") result=std::make_shared<c::EqualTo>(left,right);
            else if(value->name=="<") result=std::make_shared<c::LessThan>(left,right);
            else if(value->name=="<=") result=std::make_shared<c::LessThanOrEqual>(left,right);
            else if(value->name==">") result=std::make_shared<c::GreaterThan>(left,right);
            else if(value->name==">=") result=std::make_shared<c::GreaterThanOrEqual>(left,right);
            else throw std::invalid_argument("Catalyst ingress comparison operator is not yet supported");
            return CatalystExpressionCompiler(connection_,c::AttributeSeq(visible)).bind_comparison(result);
        }
        throw std::invalid_argument("Catalyst ingress scalar family is not yet supported");
    }
    d::Connection &connection_;
    const NativeQueryTable::ReadBuilder read_builder_;
    std::map<std::pair<uint32_t,uint32_t>,c::AttributePtr> attributes_;
    c::LogicalPlan::Attributes aggregate_slots_;
    c::LogicalPlan::Attributes window_slots_;
    std::set<size_t> used_aggregate_slots_;
};
}
NativeQueryTable::NativeQueryTable(BoundRelation relation, ReadBuilder read_builder)
    : relation_(std::move(relation)), read_builder_(std::move(read_builder)) {
    validate_schema(relation_.definition.schema);
}
std::set<c::TableCapability> NativeQueryTable::capabilities() const {
    if (read_builder_) return {c::TableCapability::BATCH_READ};
    return {};
}
std::unique_ptr<c::ScanBuilder> NativeQueryTable::new_scan_builder(const c::CaseInsensitiveStringMap &options) const {
    if (!read_builder_) throw c::UnsupportedScanPath("NativeQueryTable read provider unavailable");
    auto builder = read_builder_(relation_, options);
    if (!builder) throw c::UnsupportedScanPath("NativeQueryTable read provider returned null ScanBuilder");
    return builder;
}
std::vector<c::Column::Ptr> NativeQueryTable::columns() const {
    std::vector<c::Column::Ptr> columns;
    for (const auto &column:relation_.definition.schema) columns.push_back(c::Column::create(column.name,c::AnnotatedType(decode_duckdb_type(column.type)),column.nullable));
    return columns;
}
c::PlanSchema NativeQueryTable::schema() const { return c::CatalogV2Util::v2_columns_to_struct_type(columns()); }
c::LogicalPlan::Ptr build_catalyst_query(d::Connection &connection, const NativeQuery &query,
        NativeQueryTable::ReadBuilder read_builder) {
    return Builder(connection, std::move(read_builder)).build(query);
}
}
