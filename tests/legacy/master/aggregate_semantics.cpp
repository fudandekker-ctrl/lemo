#include "../../legacy_planning_api.hpp"
#include "aggregate_semantics.hpp"
#include "cspark/master/planning_error.hpp"
#include <algorithm>
#include <map>
#include <functional>
#include <set>
#include <stdexcept>

namespace cspark {
namespace {
void require(bool ok, const char *message) {
    if (!ok) throw std::invalid_argument(std::string("aggregate semantics: ") + message);
}
Expression column(const ColumnField &field) {
    return std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Column, field.type, field.nullable, 0, field.id, {}, field.name, 0, {}});
}
bool same_expression(const Expression &a, const Expression &b) {
    if (!a || !b) return !a && !b;
    if (a->kind != b->kind || a->type != b->type || a->nullable != b->nullable ||
        a->relation_id != b->relation_id || a->column_id != b->column_id || a->qualifier != b->qualifier ||
        a->name != b->name || a->integer != b->integer || a->children.size() != b->children.size()) return false;
    for (size_t i = 0; i < a->children.size(); ++i)
        if (!same_expression(a->children[i], b->children[i])) return false;
    return true;
}
bool same_plan_expression(const PlanExpression &a,const PlanExpression &b){
    if(a.kind!=b.kind || a.type!=b.type || a.field_id!=b.field_id || a.value!=b.value || a.children.size()!=b.children.size())return false;
    for(size_t i=0;i<a.children.size();++i)if(!same_plan_expression(a.children[i],b.children[i]))return false;
    return true;
}
BoundPlan lower_legacy_aggregate_calls(const BoundPlan &plan){
    auto result=plan;
    for(auto &node:result.nodes){
        if(node.kind!=BoundNodeKind::AggregateSet)continue;
        std::vector<PlanAggregate> unique;std::map<uint32_t,uint32_t> fields;
        for(const auto &call:node.aggregates){
            auto found=std::find_if(unique.begin(),unique.end(),[&](const auto &a){return a.function==call.function && bool(a.argument)==bool(call.argument) && (!a.argument || same_plan_expression(*a.argument,*call.argument));});
            if(found==unique.end()){auto value=call;value.field.id=uint32_t(unique.size()+(node.group?2:1));fields.emplace(call.field.id,value.field.id);unique.push_back(std::move(value));}
            else fields.emplace(call.field.id,found->field.id);
        }
        std::function<void(PlanExpression &)> rewrite=[&](PlanExpression &e){if(e.kind==BoundExprKind::Column && fields.count(e.field_id))e.field_id=fields.at(e.field_id);for(auto &child:e.children)rewrite(child);};
        for(auto &output:node.outputs)rewrite(output.expression);
        if(node.having)rewrite(*node.having);
        node.aggregates=std::move(unique);
    }
    validate_bound_plan(result);return result;
}

bool same_aggregate(const LocalAggregate &a, const LocalAggregate &b) {
    if (a.kind != b.kind || a.distinct != b.distinct || bool(a.argument) != bool(b.argument) ||
        a.arguments.size() != b.arguments.size()) return false;
    if (a.argument && !same_expression(*a.argument, *b.argument)) return false;
    for (size_t i = 0; i < a.arguments.size(); ++i)
        if (!same_expression(a.arguments[i], b.arguments[i])) return false;
    return true;
}
}
BoundPlan lower_bound_aggregate_semantics(const BoundPlan &plan) {
    validate_bound_plan(plan);
    // Legacy saved LocalPlans retain their original native AVG contract. v7
    // represents adopted SQL aggregate calls; it has not selected their states.
    if (!plan.graph) return lower_legacy_aggregate_calls(plan);
    if (plan.format_version != 7) return plan;
    auto result = plan;
    auto &graph = result.graph->operators;
    // Explicit groups may carry PG-proven dependent columns as additional
    // keys. A global aggregate must keep its one-row empty-input semantics:
    // query-constant targets are evaluated by a Project after the aggregate.
    std::map<uint32_t,std::vector<BoundAggregatePassthrough>> dependent;
    for(const auto &value:result.graph->aggregate_passthroughs)dependent[value.node].push_back(value);
    uint64_t dependent_next=1,dependent_field=1;
    for(const auto &n:graph.nodes){dependent_next=std::max(dependent_next,uint64_t(n.id)+1);for(const auto &f:n.schema)dependent_field=std::max(dependent_field,uint64_t(f.id)+1);}
    auto at=[&](uint32_t id)->const LocalPlanNode &{auto found=std::find_if(graph.nodes.begin(),graph.nodes.end(),[&](const auto &n){return n.id==id;});require(found!=graph.nodes.end(),"dependent input identity");return *found;};
    std::function<Expression(const Expression &,uint32_t,unsigned)> constant=[&](const Expression &e,uint32_t input,unsigned depth)->Expression{
        require(depth<64,"dependent constant depth");
        if(e->kind==ExpressionKind::Column){
            require(e->relation_id==0,"dependent constant input");const auto &node=at(input);
            auto field=std::find_if(node.schema.begin(),node.schema.end(),[&](const auto &f){return f.id==e->column_id;});require(field!=node.schema.end(),"dependent constant field");const auto index=size_t(field-node.schema.begin());
            if(node.kind==LocalNodeKind::Project && node.children.size()==1)return constant(node.expressions.at(index),node.children[0],depth+1);
            if((node.kind==LocalNodeKind::Filter || node.kind==LocalNodeKind::Sort || node.kind==LocalNodeKind::Limit) && node.children.size()==1)return constant(e,node.children[0],depth+1);
            if(node.kind==LocalNodeKind::Values && node.children.empty()){
                const auto value=node.expressions.at(index);for(size_t row=index;row<node.expressions.size();row+=node.schema.size())require(same_expression(value,node.expressions[row]),"global dependent target varies across rows");
                return constant(value,0,depth+1);
            }
            throw PlanningCapabilityError("global aggregate dependent target requires a query-constant operand");
        }
        auto value=*e;value.children.clear();for(const auto &child:e->children)value.children.push_back(constant(child,input,depth+1));return std::make_shared<const BoundExpression>(std::move(value));
    };
    for(const auto &entry:dependent){const auto id=entry.first;const auto &values=entry.second;
        auto original=at(id);require(original.kind==LocalNodeKind::Aggregate,"group-determined output owner");
        if(!values.front().global || !original.expressions.empty()){
            auto owner=std::find_if(graph.nodes.begin(),graph.nodes.end(),[&](const auto &n){return n.id==id;});for(const auto &v:values)owner->expressions.push_back(v.expression);continue;
        }
        require(original.children.size()==1 && dependent_next<=UINT32_MAX && graph.nodes.size()<10000,"global dependent aggregate budget");
        auto actual=original;actual.id=uint32_t(dependent_next++);std::map<uint32_t,Expression> outputs;
        for(const auto &v:values)outputs.emplace(v.field.id,constant(v.expression,original.children[0],0));
        actual.schema.erase(std::remove_if(actual.schema.begin(),actual.schema.end(),[&](const auto &f){return outputs.count(f.id);}),actual.schema.end());
        const bool synthetic=actual.aggregates.empty();
        if(synthetic){require(dependent_field<=UINT32_MAX,"global aggregate field budget");actual.schema.push_back({uint32_t(dependent_field++),"__global_presence",{},false});actual.aggregates.push_back({LocalAggregateKind::CountStar,{}});}
        for(const auto &f:actual.schema)outputs.emplace(f.id,column(f));
        for(auto &v:result.graph->aggregate_filters)if(v.node==id)v.node=actual.id;
        for(auto &v:result.graph->aggregate_demands)if(v.node==id){v.node=actual.id;if(synthetic)v.transitions={0};}
        for(auto &v:result.graph->blocking_demands)if(v.node==id)v.node=actual.id;
        LocalPlanNode project;project.id=id;project.kind=LocalNodeKind::Project;project.children={actual.id};project.schema=original.schema;for(const auto &f:project.schema)project.expressions.push_back(outputs.at(f.id));
        graph.nodes.push_back(std::move(actual));auto owner=std::find_if(graph.nodes.begin(),graph.nodes.end(),[&](const auto &n){return n.id==id;});*owner=std::move(project);
    }
    result.graph->aggregate_passthroughs.clear();
    for(const auto &filter:result.graph->aggregate_filters){
        auto owner=std::find_if(graph.nodes.begin(),graph.nodes.end(),[&](const auto &n){return n.id==filter.node;});
        require(owner!=graph.nodes.end() && filter.index<owner->aggregates.size(),"FILTER aggregate identity");
        auto &call=owner->aggregates[filter.index];
        if(call.kind==LocalAggregateKind::CountStar){call.kind=LocalAggregateKind::Count;call.argument=integer_expression(1);}
        auto filtered=[&](const Expression &e){return case_expression({filter.predicate,e,null_expression(e->type)});};
        if(call.argument)call.argument=filtered(*call.argument);
        for(auto &e:call.arguments)e=filtered(e);
    }
    result.graph->aggregate_filters.clear();
    for(const auto &empty:result.graph->empty_aggregates){
        auto owner=std::find_if(graph.nodes.begin(),graph.nodes.end(),[&](const auto &n){return n.id==empty.node;});
        require(owner!=graph.nodes.end() && owner->aggregates.empty() && owner->expressions.empty(),"zero-width global aggregate");
        owner->aggregates.push_back({LocalAggregateKind::CountStar,{}});
        auto demand=std::find_if(result.graph->aggregate_demands.begin(),result.graph->aggregate_demands.end(),[&](const auto &d){return d.node==empty.node;});
        if(demand!=result.graph->aggregate_demands.end())demand->transitions={0};
    }
    result.graph->empty_aggregates.clear();
    uint64_t next_node = 1, next_field = 1;
    for (const auto &node : graph.nodes) {
        next_node = std::max(next_node, uint64_t(node.id) + 1);
        for (const auto &field : node.schema) next_field = std::max(next_field, uint64_t(field.id) + 1);
    }
    std::vector<uint32_t> owners;
    for (const auto &node : graph.nodes)
        if (node.kind == LocalNodeKind::Aggregate || node.kind == LocalNodeKind::GroupingSets) owners.push_back(node.id);
    for (auto id : owners) {
        auto found = std::find_if(graph.nodes.begin(), graph.nodes.end(), [&](const auto &node) { return node.id == id; });
        auto original = *found;
        auto aggregate = original;
        auto demand=std::find_if(result.graph->aggregate_demands.begin(),result.graph->aggregate_demands.end(),[&](const auto &d){return d.node==id;});
        std::vector<uint32_t> original_transitions(original.aggregates.size(),0),transitions;
        if(demand!=result.graph->aggregate_demands.end()){require(demand->transitions.size()==original.aggregates.size(),"transition dimensions");original_transitions=demand->transitions;}
        const auto groups = original.expressions.size();
        aggregate.schema.resize(groups);
        aggregate.aggregates.clear();
        std::map<uint32_t, Expression> outputs;
        for (size_t i = 0; i < groups; ++i) outputs.emplace(original.schema[i].id, column(original.schema[i]));
        std::set<std::string> names;
        for (const auto &field : original.schema) names.insert(field.name);
        auto fresh_field = [&](DataType type, bool nullable) {
            require(next_field <= UINT32_MAX, "field identity budget");
            const auto fresh = uint32_t(next_field++);
            auto name = "__aggregate_state_" + std::to_string(fresh);
            while (!names.insert(name).second) name += "_";
            return ColumnField{fresh, std::move(name), type, nullable};
        };
        auto state = [&](LocalAggregate call, std::optional<ColumnField> preferred,uint32_t transition) {
            for (size_t i = 0; i < aggregate.aggregates.size(); ++i)
                if (same_aggregate(aggregate.aggregates[i], call)) {
                    transitions[i]=transitions[i] && transition?std::min(transitions[i],transition):0;
                    return aggregate.schema[groups + i];
                }
            const bool count = call.kind == LocalAggregateKind::Count || call.kind == LocalAggregateKind::CountStar;
            auto type = count ? DataType{} : call.kind == LocalAggregateKind::Sum ? sum_type((*call.argument)->type) :
                (call.kind == LocalAggregateKind::Average || is_statistical_aggregate(call.kind) || is_pair_statistical_aggregate(call.kind)) ? DataType{TypeKind::Double} : (*call.argument)->type;
            auto field = preferred ? *preferred : fresh_field(type, !count);
            aggregate.schema.push_back(field);
            aggregate.aggregates.push_back(std::move(call));transitions.push_back(transition);
            return field;
        };
        // Register explicit calls first so AVG shares their adopted SUM/COUNT
        // states even when the SQL output order places AVG before those calls.
        for (size_t i = 0; i < original.aggregates.size(); ++i) {
            const auto &call = original.aggregates[i];
            const auto &field = original.schema[groups + i];
            const bool decomposed_average = call.kind == LocalAggregateKind::Average && call.argument &&
                (*call.argument)->type.kind != TypeKind::Decimal;
            if (!decomposed_average) outputs.emplace(field.id, column(state(call, field,original_transitions[i])));
        }
        bool changed = aggregate.aggregates.size() != original.aggregates.size();
        for (size_t i = 0; i < original.aggregates.size(); ++i) {
            const auto &call = original.aggregates[i];
            if (call.kind != LocalAggregateKind::Average || !call.argument || (*call.argument)->type.kind == TypeKind::Decimal) continue;
            changed = true;
            const auto sum = state({LocalAggregateKind::Sum, call.argument, call.distinct}, {},original_transitions[i]);
            const auto count = state({LocalAggregateKind::Count, call.argument, call.distinct}, {},original_transitions[i]);
            auto value = case_expression({comparison_expression("=", column(count), integer_expression(0)),
                null_expression({TypeKind::Double}), arithmetic_expression(ExpressionKind::Divide, column(sum), column(count))});
            outputs.emplace(original.schema[groups + i].id, std::move(value));
        }
        // GROUPING() outputs follow aggregate states; their ordinal mapping and
        // the original repeated grouping sets stay unchanged.
        for (size_t i = groups + original.aggregates.size(); i < original.schema.size(); ++i) {
            aggregate.schema.push_back(original.schema[i]);
            outputs.emplace(original.schema[i].id, column(original.schema[i]));
        }
        if (!changed) continue;
        require(graph.nodes.size() < 10000 && next_node <= UINT32_MAX, "node budget");
        aggregate.id = uint32_t(next_node++);
        const auto aggregate_id = aggregate.id;
        for(auto &blocking:result.graph->blocking_demands)if(blocking.node==id)blocking.node=aggregate_id;
        if(demand!=result.graph->aggregate_demands.end()){demand->node=aggregate_id;demand->transitions=transitions;}
        graph.nodes.push_back(std::move(aggregate));
        LocalPlanNode project; project.id = id; project.kind = LocalNodeKind::Project;
        project.children = {aggregate_id}; project.schema = original.schema;
        for (const auto &field : original.schema) project.expressions.push_back(outputs.at(field.id));
        found = std::find_if(graph.nodes.begin(), graph.nodes.end(), [&](const auto &node) { return node.id == id; });
        *found = std::move(project);
    }
    validate_bound_plan(result);
    return result;
}
} // namespace cspark
