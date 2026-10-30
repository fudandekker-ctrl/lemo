#include "../../legacy_planning_api.hpp"
#include "subquery_lowering.hpp"
#include "semantic_demand.hpp"
#include "domain_lowering.hpp"
#include "mark_lowering.hpp"
#include "cspark/plan/bound_subquery.hpp"
#include "cspark/master/planning_error.hpp"
#include <algorithm>
#include <map>
#include <set>
#include <stdexcept>

namespace cspark {
namespace {
void require(bool ok, const char *message) {
    if (!ok) throw std::invalid_argument(std::string("scalar lowering: ") + message);
}
Expression column(const ColumnField &f, uint32_t side = 0) {
    return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,f.type,f.nullable,side,f.id,{},f.name,0,{}});
}
bool contains_marker(const Expression &e) {
    if (is_bound_marker(e)) return true;
    for (const auto &child : e->children) if (contains_marker(child)) return true;
    return false;
}
class Lowering {
    BoundPlan result_;
    std::map<uint32_t, LocalPlanNode> original_;
    uint64_t next_ = 1, next_field_ = 1;
    std::set<uint32_t> used_independent_;
    ScopedDomainContext domains_;
    std::map<uint32_t,SubqueryPrefixProof> prefixes_;
    std::set<uint32_t> *lookup_joins_;
    std::set<uint32_t> lowered_roots_,active_roots_;
    std::set<uint32_t> *passthrough_joins_;
    LocalPlan &graph() { return result_.graph->operators; }
    uint32_t append(LocalPlanNode n) {
        for(const auto &existing:graph().nodes){next_=std::max(next_,uint64_t(existing.id)+1);for(const auto &f:existing.schema)next_field_=std::max(next_field_,uint64_t(f.id)+1);}
        require(graph().nodes.size() < 10000 && next_ <= UINT32_MAX, "node budget");
        n.id = static_cast<uint32_t>(next_++); graph().nodes.push_back(std::move(n)); return graph().nodes.back().id;
    }
    const LocalPlanNode &at(uint32_t id) const {
        const auto &nodes = result_.graph->operators.nodes;
        auto found = std::find_if(nodes.begin(),nodes.end(),[&](const auto &n){return n.id==id;});
        require(found!=nodes.end(),"missing node"); return *found;
    }
    bool demand_safe_aggregate(const LocalAggregate &aggregate) {
        if(aggregate.kind==LocalAggregateKind::Count || aggregate.kind==LocalAggregateKind::CountStar ||
           aggregate.kind==LocalAggregateKind::Min || aggregate.kind==LocalAggregateKind::Max)return true;
        if(aggregate.kind!=LocalAggregateKind::Average || !aggregate.argument)return false;
        const auto &type=(*aggregate.argument)->type;
        // DuckDB 2.0.0 BindDecimalAvg uses a HUGEINT sum for INT32/INT64
        // decimals. Even UINT64_MAX inputs of magnitude < 10^18 fit in it.
        // INT16 decimals use an INT64 sum; wider decimals can overflow HUGEINT.
        // Argument expressions and the input relation are checked separately.
        return type.kind==TypeKind::Decimal && type.precision>=5 && type.precision<=18;
    }
    bool fallible_subgraph(uint32_t root,std::set<uint32_t> &seen){
        if(!seen.insert(root).second)return false;
        const auto found=std::find_if(graph().nodes.begin(),graph().nodes.end(),[&](const auto &n){return n.id==root;});require(found!=graph().nodes.end(),"EXISTS input root");
        const auto &node=*found;
        if(node.kind==LocalNodeKind::IntegerSeries && !integer_series_cardinality(node))return true;
        if(node.kind==LocalNodeKind::ScalarSubquery || node.frame_initialization_only || (node.rows_frame && (node.rows_frame->start_expression || node.rows_frame->end_expression)) || (node.range_frame && (node.range_frame->start_calendar || node.range_frame->end_calendar)))return true;
        if(node.predicate && expression_requires_acceptance(*node.predicate))return true;
        for(const auto &value:node.expressions)if(expression_requires_acceptance(value))return true;
        for(const auto &key:node.sort_keys)if(expression_requires_acceptance(key.expression))return true;
        for(const auto &aggregate:node.aggregates){
            if(!demand_safe_aggregate(aggregate))return true;
            if(aggregate.argument && expression_requires_acceptance(*aggregate.argument))return true;
            for(const auto &arg:aggregate.arguments)if(expression_requires_acceptance(arg))return true;
        }
        for(const auto &w:node.window_offsets)for(const auto &arg:{w.value,w.offset,w.default_value})if(expression_requires_acceptance(arg))return true;
        for(const auto &w:node.window_values){
            if(expression_requires_acceptance(w.value))return true;
            if(w.index && ((*w.index)->kind!=ExpressionKind::Integer || (*w.index)->integer<=0))return true;
        }
        for(auto child:node.children)if(fallible_subgraph(child,seen))return true;
        return false;
    }
    bool at_most_one(uint32_t root,unsigned depth=0) {
        if(depth>=64)return false;
        const auto found=std::find_if(graph().nodes.begin(),graph().nodes.end(),[&](const auto &n){return n.id==root;});
        require(found!=graph().nodes.end(),"parameter cardinality node");const auto &n=*found;
        if(n.kind==LocalNodeKind::Empty || n.kind==LocalNodeKind::ScalarSubquery)return true;
        if(n.kind==LocalNodeKind::IntegerSeries){const auto count=integer_series_cardinality(n);return count && *count<=1;}
        if(n.kind==LocalNodeKind::Values)return n.expressions.size()==n.schema.size() && (n.children.empty() || (n.children.size()==1 && at_most_one(n.children[0],depth+1)));
        if(n.kind==LocalNodeKind::Aggregate && n.expressions.empty())return true;
        if(n.kind==LocalNodeKind::Limit && n.limit && *n.limit<=1)return true;
        if(n.kind==LocalNodeKind::NestedLoopJoin && n.children.size()==2)return at_most_one(n.children[0],depth+1) && at_most_one(n.children[1],depth+1);
        if(n.kind==LocalNodeKind::LeftMarkJoin && n.children.size()==2)return at_most_one(n.children[0],depth+1);
        if((n.kind==LocalNodeKind::Project || n.kind==LocalNodeKind::Filter || n.kind==LocalNodeKind::Sort || n.kind==LocalNodeKind::Limit) && n.children.size()==1)return at_most_one(n.children[0],depth+1);
        return false;
    }
    bool demand_safe_relation(uint32_t root,std::set<uint32_t> &seen) {
        if(!seen.insert(root).second)return true;
        const auto found=std::find_if(graph().nodes.begin(),graph().nodes.end(),[&](const auto &n){return n.id==root;});require(found!=graph().nodes.end(),"parameter safety node");const auto &n=*found;
        switch(n.kind){
        case LocalNodeKind::IntegerSeries:if(!integer_series_cardinality(n))return false;break;
        case LocalNodeKind::Input:case LocalNodeKind::Empty:case LocalNodeKind::Values:case LocalNodeKind::Project:case LocalNodeKind::Filter:case LocalNodeKind::Sort:case LocalNodeKind::Limit:case LocalNodeKind::NestedLoopJoin:case LocalNodeKind::LeftMarkJoin:case LocalNodeKind::InnerJoin:case LocalNodeKind::LeftJoin:case LocalNodeKind::RightJoin:case LocalNodeKind::FullJoin:
        case LocalNodeKind::LeftSemiJoin:case LocalNodeKind::LeftAntiJoin:case LocalNodeKind::RightAntiJoin:case LocalNodeKind::UnionAll:case LocalNodeKind::Intersect:case LocalNodeKind::IntersectAll:case LocalNodeKind::Except:case LocalNodeKind::ExceptAll:break;
        case LocalNodeKind::ScalarSubquery:if(n.children.size()!=1 || !at_most_one(n.children[0]))return false;break;
        case LocalNodeKind::Aggregate:case LocalNodeKind::GroupingSets:
            for(const auto &aggregate:n.aggregates)if(!demand_safe_aggregate(aggregate))return false;
            break;
        default:return false;
        }
        if(n.predicate && expression_requires_acceptance(*n.predicate))return false;
        for(const auto &e:n.expressions)if(expression_requires_acceptance(e))return false;
        for(const auto &key:n.sort_keys)if(expression_requires_acceptance(key.expression))return false;
        for(const auto &a:n.aggregates){if(a.argument && expression_requires_acceptance(*a.argument))return false;for(const auto &e:a.arguments)if(expression_requires_acceptance(e))return false;}
        for(auto child:n.children)if(!demand_safe_relation(child,seen))return false;
        return true;
    }
    Expression independent(const BoundScalarSubquery &query,uint32_t &outer,bool conditional) {
        auto root=query.root;
        std::set<uint32_t> errors;
        const bool fallible=fallible_subgraph(root,errors);
        if(query.kind==BoundSubqueryKind::Exists && conditional && fallible)
            throw PlanningCapabilityError("conditional fallible EXISTS requires demand-sensitive subquery execution");
        std::set<uint32_t> safe;
        const bool deferred=query.kind==BoundSubqueryKind::Scalar && !at_most_one(root) && demand_safe_relation(root,safe);
        if(query.kind==BoundSubqueryKind::Scalar && !deferred && conditional && fallible)
            throw PlanningCapabilityError("conditional fallible scalar producer requires deferred relation execution");
        if(!used_independent_.insert(query.id).second){
            std::map<uint32_t,uint32_t> copies;
            const std::set<uint32_t> shared(result_.graph->shared_roots.begin(),result_.graph->shared_roots.end());
            std::function<uint32_t(uint32_t)> clone=[&](uint32_t id){
                if(shared.count(id))return id;
                if(copies.count(id))return copies.at(id);
                auto node=at(id);for(auto &child:node.children)child=clone(child);
                const auto copy=append(std::move(node));if(passthrough_joins_ && passthrough_joins_->count(id))passthrough_joins_->insert(copy);copies.emplace(id,copy);return copy;
            };
            root=clone(root);
        }
        if(query.kind==BoundSubqueryKind::Exists || deferred){
            LocalPlanNode cap;cap.kind=LocalNodeKind::Limit;cap.children={root};cap.schema=at(root).schema;
            cap.limit=query.kind==BoundSubqueryKind::Exists?1:2;root=append(std::move(cap));
            LocalPlanNode group;group.kind=LocalNodeKind::Aggregate;group.children={root};
            if(deferred){group.schema={{1,"__scalar_value",at(root).schema[0].type,true},{2,"__scalar_rows",{},false}};
                group.aggregates={{LocalAggregateKind::Min,column(at(root).schema[0])},{LocalAggregateKind::CountStar,{}}};}
            else {group.schema={{1,"__exists_count",{},false}};group.aggregates={{LocalAggregateKind::CountStar,{}}};}
            root=append(std::move(group));
            if(query.kind==BoundSubqueryKind::Exists){
                LocalPlanNode value;value.kind=LocalNodeKind::Project;value.children={root};
                value.schema={{1,"__exists",{TypeKind::Boolean},false}};
                value.expressions={comparison_expression(">",column(at(root).schema[0]),integer_expression(0))};root=append(std::move(value));
            }
        }else {
            LocalPlanNode scalar;scalar.kind=LocalNodeKind::ScalarSubquery;scalar.children={root};scalar.schema=at(root).schema;
            scalar.schema[0].nullable=true;root=append(std::move(scalar));
        }
        const auto left=at(outer).schema,right=at(root).schema;
        require(left.size()+right.size()<=10000,"independent subquery output width");
        LocalPlanNode join;join.kind=LocalNodeKind::NestedLoopJoin;join.children={outer,root};join.schema=left;
        std::set<std::string> names;
        for(const auto &f:left){next_field_=std::max(next_field_,uint64_t(f.id)+1);names.insert(f.name);join.expressions.push_back(column(f));}
        std::vector<ColumnField> attached;
        for(const auto &f:right){require(next_field_<=UINT32_MAX,"independent field identity budget");auto output=f;output.id=uint32_t(next_field_++);
            output.name="__independent_"+std::to_string(next_)+"_"+std::to_string(output.id);while(names.count(output.name))output.name+="_";
            names.insert(output.name);join.schema.push_back(output);join.expressions.push_back(column(f,1));attached.push_back(output);}
        outer=append(std::move(join));
        if(passthrough_joins_)passthrough_joins_->insert(outer);
        return deferred?scalar_expression("__cspark_scalar_value",{column(attached[0]),column(attached[1])}):column(attached[0]);
    }
    bool producer(const Expression &e) const {
        return is_bound_marker(e) && (e->name=="__cspark_bound_subquery" || e->name=="__cspark_bound_exists" || e->name=="__cspark_bound_mark" || e->name=="__cspark_bound_mark_true");
    }
    const BoundScalarSubquery &scope(uint32_t id) const {
        const auto &scopes=result_.graph->subqueries;auto found=std::find_if(scopes.begin(),scopes.end(),[&](const auto &q){return q.id==id;});require(found!=scopes.end(),"unknown subquery producer");return *found;
    }
    bool grouped_expression_total(const Expression &e,unsigned depth=0) const {
        if(!e || depth>=64)return false;
        if(is_bound_marker(e))return true;
        for(const auto &child:e->children)if(!grouped_expression_total(child,depth+1))return false;
        if(e->kind==ExpressionKind::Cast && e->children.size()==1){
            const auto &value=e->children[0];const auto source=value->type.kind,target=e->type.kind;
            if(value->kind==ExpressionKind::Null)return true;
            // PG binding adoption may introduce an integer-to-DOUBLE compare
            // coercion. It can round, but cannot throw for any signed integer.
            if(target==TypeKind::Double && (source==TypeKind::SmallInt || source==TypeKind::Integer || source==TypeKind::BigInt || source==TypeKind::Decimal || source==TypeKind::Float))return true;
            if(value->kind==ExpressionKind::Integer){
                if(target==TypeKind::SmallInt && value->integer>=INT16_MIN && value->integer<=INT16_MAX)return true;
                if(target==TypeKind::Integer && value->integer>=INT32_MIN && value->integer<=INT32_MAX)return true;
                if(target==TypeKind::BigInt)return true;
            }
        }
        if(e->kind==ExpressionKind::Add && e->type.kind==TypeKind::Decimal && e->type.scale==0 && e->type.precision>=20 && e->children.size()==2){
            bool exact=true;for(const auto &child:e->children){
                if(child->kind!=ExpressionKind::Cast || child->type.kind!=TypeKind::Decimal || child->children.size()!=1){exact=false;break;}
                const auto kind=child->children[0]->type.kind;exact&=kind==TypeKind::SmallInt || kind==TypeKind::Integer || kind==TypeKind::BigInt;
            }if(exact)return true;
        }
        // Ask the common predicate about this operation only; this local
        // proof has already checked every child using the grouped contract.
        auto operation=*e;operation.children.clear();for(const auto &child:e->children){auto operand=*child;operand.kind=ExpressionKind::Column;operand.children.clear();operation.children.push_back(std::make_shared<const BoundExpression>(std::move(operand)));}
        return !expression_requires_acceptance(std::make_shared<const BoundExpression>(std::move(operation)));
    }
    void check_grouped_correlation(const BoundScalarSubquery &query,const Expression &marker) {
        if(query.kind!=BoundSubqueryKind::Scalar || query.parameters.empty())return;
        uint32_t root=query.root;bool grouped=false;
        for(unsigned depth=0;depth<64;++depth){const auto &node=at(root);
            if(node.kind==LocalNodeKind::GroupingSets)
                throw PlanningCapabilityError("correlated scalar grouping sets require a grouped demand contract");
            if(node.kind==LocalNodeKind::Aggregate){
                // Unique also lowers to Aggregate. Only a captured PG Agg
                // with aggregate states carries the grouped-aggregate RHS
                // contract. PG can itself implement DISTINCT as a no-state
                // Agg, which retains ordinary scalar relation semantics.
                const bool pg_aggregate=std::any_of(result_.graph->aggregate_demands.begin(),result_.graph->aggregate_demands.end(),[&](const auto &d){return d.node==node.id;});
                grouped=pg_aggregate && !node.aggregates.empty() && !node.expressions.empty();break;
            }
            if(node.children.size()!=1 || (node.kind!=LocalNodeKind::Project && node.kind!=LocalNodeKind::Filter && node.kind!=LocalNodeKind::Sort && node.kind!=LocalNodeKind::Limit))break;
            root=node.children[0];
        }
        if(!grouped)return;
        // Preserve the former grouped-RHS totality admission boundary. Global
        // aggregate and general nonaggregate domains have separate contracts.
        // Nested producer markers carry their own explicitly deferred errors.
        std::function<Expression(const Expression &)> ordinary=[&](const Expression &e)->Expression {
            if(is_bound_marker(e))return null_expression(e->type);
            auto value=*e;value.children.clear();for(const auto &child:e->children)value.children.push_back(ordinary(child));
            return std::make_shared<const BoundExpression>(std::move(value));
        };
        for(size_t i=2;i<marker->children.size();++i)if(!grouped_expression_total(ordinary(marker->children[i])))
            throw PlanningCapabilityError("grouped scalar correlation requires total outer binding operands");
        std::set<uint32_t> seen;std::function<void(uint32_t)> visit=[&](uint32_t id){
            if(!seen.insert(id).second)return;const auto node=at(id);
            const auto check=[&](const Expression &e){if(!grouped_expression_total(ordinary(e)))
                throw PlanningCapabilityError("grouped scalar producer requires total expressions");};
            if(node.predicate)check(*node.predicate);for(const auto &e:node.expressions)check(e);for(const auto &key:node.sort_keys)check(key.expression);
            for(const auto &aggregate:node.aggregates){
                if(aggregate.kind!=LocalAggregateKind::Count && aggregate.kind!=LocalAggregateKind::CountStar && aggregate.kind!=LocalAggregateKind::Min && aggregate.kind!=LocalAggregateKind::Max)
                    throw PlanningCapabilityError("grouped scalar producer requires total aggregate states");
                if(aggregate.argument)check(*aggregate.argument);for(const auto &arg:aggregate.arguments)check(arg);
            }
            for(auto child:node.children)visit(child);
        };visit(query.root);
    }
    void check_exists_correlation(const BoundScalarSubquery &query) {
        if(query.kind!=BoundSubqueryKind::Exists || query.parameters.empty())return;
        // This admission rule came from comparison/Boolean EXISTS lowering.
        // Aggregate EXISTS has its own established demand/error handling.
        auto root=query.root;
        for(unsigned depth=0;depth<64;++depth){const auto &node=at(root);
            if(node.kind==LocalNodeKind::Aggregate || node.kind==LocalNodeKind::GroupingSets)return;
            if(node.children.size()!=1 || (node.kind!=LocalNodeKind::Project && node.kind!=LocalNodeKind::Filter && node.kind!=LocalNodeKind::Sort && node.kind!=LocalNodeKind::Limit))break;
            root=node.children[0];
        }
        std::function<bool(const Expression &)> captured=[&](const Expression &e){
            if(is_bound_marker(e) && e->name=="__cspark_bound_parameter")return true;
            for(const auto &child:e->children)if(captured(child))return true;
            return false;
        };
        std::function<Expression(const Expression &)> ordinary=[&](const Expression &e)->Expression {
            if(is_bound_marker(e))return null_expression(e->type);
            auto value=*e;value.children.clear();
            for(const auto &child:e->children)value.children.push_back(ordinary(child));
            return std::make_shared<const BoundExpression>(std::move(value));
        };
        std::function<unsigned(const Expression &)> branches=[&](const Expression &e){
            if(!captured(e) || (e->kind!=ExpressionKind::And && e->kind!=ExpressionKind::Or))return 1u;
            unsigned count=e->kind==ExpressionKind::And?1:0;
            for(const auto &child:e->children){const auto part=branches(child);
                count=e->kind==ExpressionKind::And?count*part:count+part;
                if(count>64)throw PlanningCapabilityError("correlated EXISTS Boolean expansion exceeds 64 branches or depth");
            }
            return count;
        };
        std::set<uint32_t> seen;std::function<void(uint32_t)> visit=[&](uint32_t id){
            if(!seen.insert(id).second)return;const auto node=at(id);
            if(node.predicate && captured(*node.predicate)){
                branches(*node.predicate);
                if(expression_requires_acceptance(ordinary(*node.predicate)))
                    throw PlanningCapabilityError("correlated EXISTS requires total correlation operands");
            }
            for(auto child:node.children)visit(child);
        };visit(query.root);
    }
    Expression lower_expression(const Expression &expression,uint32_t &outer,bool conditional=false) {
        if(producer(expression)){
            auto value=*expression;
            // Bind captures in the caller before entering the producer's own
            // lexical scope. Mark output placeholders remain template-local.
            const size_t begin=value.name=="__cspark_bound_mark" || value.name=="__cspark_bound_mark_true"?2:2;
            for(size_t i=begin;i<value.children.size();++i)value.children[i]=lower_expression(value.children[i],outer,conditional);
            auto marker=std::make_shared<const BoundExpression>(std::move(value));const auto query=scope(uint32_t(marker->children[1]->integer));
            if(query.parameters.empty()){
                lower_root(query.root);
                if(query.kind==BoundSubqueryKind::Any || query.kind==BoundSubqueryKind::All || query.kind==BoundSubqueryKind::TrueOnly){
                    LocalPlanNode consumer;consumer.kind=LocalNodeKind::Project;consumer.children={outer};consumer.schema=at(outer).schema;
                    auto result=lower_bound_mark_subquery(result_,query,marker,consumer,used_independent_);outer=consumer.children[0];return result;
                }
                return independent(query,outer,conditional);
            }
            std::set<uint32_t> prepared;std::function<void(uint32_t)> global=[&](uint32_t root){
                if(!prepared.insert(root).second)return;
                const bool shared=std::find(result_.graph->shared_roots.begin(),result_.graph->shared_roots.end(),root)!=result_.graph->shared_roots.end();
                const auto defining=std::find_if(result_.graph->shared_scopes.begin(),result_.graph->shared_scopes.end(),[&](const auto &s){return s.root==root;});
                const bool scoped=defining!=result_.graph->shared_scopes.end() && !scope(defining->scope).parameters.empty();
                if(shared && !scoped){lower_root(root);return;}
                for(auto child:at(root).children)global(child);
            };global(query.root);
            check_grouped_correlation(query,marker);
            check_exists_correlation(query);
            return lower_domain_subquery(*result_.graph,query,marker,outer,
                [&](const Expression &e,uint32_t &input){return lower_expression(e,input,false);},&domains_);
        }
        if(is_bound_marker(expression))return expression;
        auto result=*expression;result.children.clear();
        for(size_t i=0;i<expression->children.size();++i)result.children.push_back(lower_expression(expression->children[i],outer,
            conditional || ((expression->kind==ExpressionKind::Case || expression->kind==ExpressionKind::Coalesce || expression->kind==ExpressionKind::And || expression->kind==ExpressionKind::Or) && i>0)));
        return std::make_shared<const BoundExpression>(std::move(result));
    }
    void visit_metadata(uint32_t id,const std::function<void(Expression &)> &visit) {
        for(auto &slice:result_.graph->slices)if(slice.node==id){if(slice.limit)visit(*slice.limit);if(slice.offset)visit(*slice.offset);}
        for(auto &set:result_.graph->project_sets)if(set.node==id){visit(set.start);visit(set.end);visit(set.step);}
        for(auto &value:result_.graph->aggregate_passthroughs)if(value.node==id)visit(value.expression);
        for(auto &filter:result_.graph->aggregate_filters)if(filter.node==id)visit(filter.predicate);
    }
    uint32_t seed() {
        for(const auto &node:graph().nodes)for(const auto &f:node.schema)next_field_=std::max(next_field_,uint64_t(f.id)+1);
        require(next_field_<=UINT32_MAX,"seed field budget");LocalPlanNode node;node.kind=LocalNodeKind::Values;node.schema={{uint32_t(next_field_++),"__subquery_seed",{},false}};node.expressions={integer_expression(1)};return append(std::move(node));
    }
    bool deferred_check(const Expression &e) const {
        if(e->kind==ExpressionKind::Scalar && (e->name=="__cspark_scalar_value" || e->name=="__cspark_slice_bounds" || e->name=="__cspark_deferred_error"))return true;
        for(const auto &child:e->children)if(deferred_check(child))return true;return false;
    }
    Expression without_deferred_check(const Expression &e) const {
        if(e->kind==ExpressionKind::Scalar && (e->name=="__cspark_scalar_value" || e->name=="__cspark_slice_bounds" || e->name=="__cspark_deferred_error"))return null_expression(e->type);
        auto value=*e;value.children.clear();for(const auto &child:e->children)value.children.push_back(without_deferred_check(child));return std::make_shared<const BoundExpression>(std::move(value));
    }
    void lower_root(uint32_t id) {
        if(lowered_roots_.count(id))return;require(active_roots_.insert(id).second,"cyclic semantic producer");auto node=at(id);
        for(auto child:node.children)lower_root(child);
        bool changed=false,values_guarded=false;
        if(node.kind==LocalNodeKind::Values){std::function<bool(const Expression &)> guarded=[&](const Expression &e){if(producer(e) || deferred_check(e))return true;for(const auto &child:e->children)if(guarded(child))return true;return false;};for(const auto &e:node.expressions)values_guarded|=guarded(e);}
        const auto lower=[&](Expression &expression){
            std::function<void(const Expression &)> dependencies=[&](const Expression &e){if(producer(e)){const auto &q=scope(uint32_t(e->children[1]->integer));if(q.parameters.empty())lower_root(q.root);}for(const auto &child:e->children)dependencies(child);};dependencies(expression);
            std::function<bool(const Expression &)> contains=[&](const Expression &e){if(producer(e))return true;for(const auto &child:e->children)if(contains(child))return true;return false;};
            if(!contains(expression))return;
            if(node.kind==LocalNodeKind::Values){
                std::function<void(const Expression &)> check_values=[&](const Expression &e){
                    if(producer(e)){const auto &query=scope(uint32_t(e->children[1]->integer));if(query.parameters.empty()){
                        std::set<uint32_t> checked;if(!demand_safe_relation(query.root,checked))throw PlanningCapabilityError("VALUES cell subquery requires demand-safe producer or deferred parameter execution");
                    }}for(const auto &child:e->children)check_values(child);
                };check_values(expression);
            }
            if(node.children.empty()){require(node.kind==LocalNodeKind::Values,"zero-input subquery consumer");node.children={seed()};}
            // A single input is the evaluation domain for an ordinary
            // projection/filter/aggregate. Join predicates retain the side of
            // their captured operand when only one input supplies it.
            std::set<uint32_t> sides;std::function<void(const Expression &)> fields=[&](const Expression &e){if(e->kind==ExpressionKind::Column)sides.insert(e->relation_id);if(e->name=="__cspark_bound_mark_output")return;for(const auto &child:e->children)fields(child);};fields(expression);
            uint32_t side=node.children.size()==1 || sides.empty()?0:*sides.begin();require(side<node.children.size() && (node.children.size()==1 || sides.size()<=1),"subquery consumer spans join inputs");
            std::function<Expression(const Expression &,uint32_t)> rebind=[&](const Expression &e,uint32_t target)->Expression{auto value=*e;if(e->kind==ExpressionKind::Column){require(e->relation_id==side,"consumer side binding");value.relation_id=target;}value.children.clear();for(const auto &child:e->children)value.children.push_back(rebind(child,target));return std::make_shared<const BoundExpression>(std::move(value));};
            auto value=node.children.size()>1?rebind(expression,0):expression;value=lower_expression(value,node.children[side]);
            // Rebind only the resulting expression: attached fields are now
            // ordinary fields of this input, including scalar/mark results.
            if(side){std::function<Expression(const Expression &)> output=[&](const Expression &e)->Expression{auto v=*e;if(v.kind==ExpressionKind::Column)v.relation_id=side;v.children.clear();for(const auto &child:e->children)v.children.push_back(output(child));return std::make_shared<const BoundExpression>(std::move(v));};value=output(value);}
            expression=value;changed=true;
        };
        if(values_guarded && node.children.empty()){node.children={seed()};changed=true;}
        visit_bound_expressions(node,lower);visit_metadata(id,lower);
        if(values_guarded){
            require(node.children.size()==1 && at_most_one(node.children[0]),"VALUES parameter input must have at most one row");
            std::set<uint32_t> checked;if(!demand_safe_relation(node.children[0],checked))throw PlanningCapabilityError("VALUES cell subquery requires demand-safe producer or deferred parameter execution");
            for(const auto &e:node.expressions)if(expression_requires_acceptance(without_deferred_check(e)))throw PlanningCapabilityError("VALUES cell expression requires deferred parameter execution");
        }
        if(changed && prefixes_.count(id)){
            const auto &proof=prefixes_.at(id);auto input=node.children[0];
            for(unsigned depth=0;input!=proof.input && depth<128;++depth){const auto &join=at(input);
                const bool lookup=domains_.lookup_joins.count(input),independent=passthrough_joins_ && passthrough_joins_->count(input),mark=join.kind==LocalNodeKind::LeftMarkJoin;
                require((lookup || independent || mark) && join.children.size()==2,"finite consumer lost one-row lookup proof");input=join.children[0];
            }
            require(input==proof.input,"finite consumer prefix identity");
            LocalPlanNode restore;restore.kind=LocalNodeKind::Sort;restore.children=node.children;restore.schema=at(node.children[0]).schema;restore.sort_keys={{column(proof.ordinal),false,false}};
            const auto restored=append(std::move(restore));result_.graph->blocking_demands.push_back({restored,false});node.children={restored};
        }
        if(changed && (node.kind==LocalNodeKind::Filter || node.kind==LocalNodeKind::Sort || node.kind==LocalNodeKind::Limit || node.kind==LocalNodeKind::LocalTopK || is_window_node(node.kind) || node.kind==LocalNodeKind::LeftMarkJoin)){
            const auto output=node.schema;
            if(is_window_node(node.kind) || node.kind==LocalNodeKind::LeftMarkJoin){const auto prefix=original_.at(original_.at(id).children[0]).schema.size();node.schema=at(node.children[0]).schema;node.schema.insert(node.schema.end(),output.begin()+prefix,output.end());}
            else node.schema=at(node.children[0]).schema;
            const auto extended=append(node);
            for(auto &slice:result_.graph->slices)if(slice.node==id)slice.node=extended;
            for(auto &proof:result_.graph->blocking_demands)if(proof.node==id)proof.node=extended;
            node=LocalPlanNode{};node.id=id;node.kind=LocalNodeKind::Project;node.children={extended};node.schema=output;for(const auto &f:output)node.expressions.push_back(column(f));
        }
        if(changed){auto found=std::find_if(graph().nodes.begin(),graph().nodes.end(),[&](const auto &n){return n.id==id;});*found=std::move(node);}
        active_roots_.erase(id);lowered_roots_.insert(id);
    }
public:
    explicit Lowering(const BoundPlan &p,std::set<uint32_t> *proofs=nullptr,const std::map<uint32_t,SubqueryPrefixProof> &prefixes={},std::set<uint32_t> *lookups=nullptr):result_(p),prefixes_(prefixes),lookup_joins_(lookups),passthrough_joins_(proofs){
        for(const auto &n:graph().nodes){original_.emplace(n.id,n);next_=std::max(next_,uint64_t(n.id)+1);for(const auto &f:n.schema)next_field_=std::max(next_field_,uint64_t(f.id)+1);}
    }
    BoundPlan run() {
        lower_root(graph().outputs[0].node);
        std::set<uint32_t> seen;
        graph().outputs.resize(1);result_.graph->subqueries.clear();result_.graph->shared_scopes.clear();
        graph().version=std::max<uint32_t>(graph().version,58);
        // Drop the original parameterized RHS and its private ports. Reused
        // source nodes remain reachable through the generated grouped relation.
        seen.clear();std::function<void(uint32_t)> retain=[&](uint32_t id){if(!seen.insert(id).second)return;for(auto child:at(id).children)retain(child);};
        retain(graph().outputs[0].node);
        auto &shared=result_.graph->shared_roots;shared.erase(std::remove_if(shared.begin(),shared.end(),[&](auto root){return !seen.count(root);}),shared.end());
        const auto obsolete=[&](const auto &value){return !seen.count(value.node);};
        auto &slices=result_.graph->slices;slices.erase(std::remove_if(slices.begin(),slices.end(),obsolete),slices.end());
        auto &demands=result_.graph->aggregate_demands;demands.erase(std::remove_if(demands.begin(),demands.end(),obsolete),demands.end());
        auto &blocking=result_.graph->blocking_demands;blocking.erase(std::remove_if(blocking.begin(),blocking.end(),obsolete),blocking.end());
        const bool metadata=!slices.empty() || !demands.empty() || !blocking.empty() || !result_.graph->project_sets.empty() || !result_.graph->aggregate_passthroughs.empty() || !result_.graph->aggregate_filters.empty() || !result_.graph->empty_aggregates.empty();
        result_.format_version=metadata?7:shared.empty()?4:5;
        auto &nodes=graph().nodes;nodes.erase(std::remove_if(nodes.begin(),nodes.end(),[&](const auto &n){return !seen.count(n.id);}),nodes.end());
        std::set<uint32_t> ports;
        for(auto &n:nodes){if(n.kind==LocalNodeKind::Input)ports.insert(n.input_port);visit_bound_expressions(n,[](Expression &e){require(!contains_marker(e),"unresolved semantic expression");});}
        auto &inputs=graph().inputs;inputs.erase(std::remove_if(inputs.begin(),inputs.end(),[&](const auto &i){return !ports.count(i.id);}),inputs.end());
        auto &sources=result_.graph->sources;sources.erase(std::remove_if(sources.begin(),sources.end(),[&](const auto &r){return !ports.count(r.id);}),sources.end());
        if(lookup_joins_)for(auto id:domains_.lookup_joins)if(seen.count(id))lookup_joins_->insert(id);
        validate_bound_plan(result_);return result_;
    }
};
} // namespace
SubqueryLoweringResult lower_bound_subqueries_with_demand(const BoundPlan &plan) {
    validate_bound_plan(plan);
    SubqueryLoweringResult result{plan,{},{}};
    if(plan.graph && !plan.graph->subqueries.empty()){auto pending=lower_pending_subquery_demand(plan);result.plan=Lowering(pending.plan,&result.passthrough_joins,pending.consumers,&result.lookup_joins).run();}
    return result;
}
BoundPlan lower_bound_subqueries(const BoundPlan &plan) {
    return lower_bound_subqueries_with_demand(plan).plan;
}
} // namespace cspark
