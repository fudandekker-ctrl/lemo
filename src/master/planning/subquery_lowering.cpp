#include "subquery_lowering.hpp"
#include "cspark/plan/bound_subquery.hpp"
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
Expression replace(const Expression &e, const std::map<uint32_t, Expression> &fields) {
    if (e->kind == ExpressionKind::Column) {
        require(e->relation_id == 0 && fields.count(e->column_id), "RHS field binding");
        return fields.at(e->column_id);
    }
    auto value = *e; value.children.clear();
    for (const auto &child : e->children) value.children.push_back(replace(child, fields));
    return std::make_shared<const BoundExpression>(std::move(value));
}
bool parameter(const Expression &e) { return is_bound_marker(e) && e->name == "__cspark_bound_parameter"; }
bool contains_marker(const Expression &e) {
    if (is_bound_marker(e)) return true;
    for (const auto &child : e->children) if (contains_marker(child)) return true;
    return false;
}
class Lowering {
    BoundPlan result_;
    std::map<uint32_t, LocalPlanNode> original_;
    uint64_t next_ = 1;
    LocalPlan &graph() { return result_.graph->operators; }
    uint32_t append(LocalPlanNode n) {
        require(graph().nodes.size() < 10000 && next_ <= UINT32_MAX, "node budget");
        n.id = static_cast<uint32_t>(next_++); graph().nodes.push_back(std::move(n)); return graph().nodes.back().id;
    }
    const LocalPlanNode &at(uint32_t id) const {
        const auto &nodes = result_.graph->operators.nodes;
        auto found = std::find_if(nodes.begin(),nodes.end(),[&](const auto &n){return n.id==id;});
        require(found!=nodes.end(),"missing node"); return *found;
    }
    struct Candidate {
        uint32_t root;
        std::map<uint32_t, Expression> fields;
        std::vector<std::pair<uint32_t, Expression>> keys;
        std::optional<LocalAggregateKind> aggregate;
        Expression aggregate_input;
        bool aggregate_distinct=false;
        std::vector<std::pair<uint32_t,uint32_t>> outer_equalities;
    };
    Candidate candidate(uint32_t id) {
        const auto n = original_.at(id);
        if (n.kind == LocalNodeKind::Input) {
            Candidate c{id,{}, {}, {}, {}, false, {}};
            for (const auto &f : n.schema) c.fields.emplace(f.id,column(f));
            return c;
        }
        require(n.children.size()==1 && (n.kind==LocalNodeKind::Project || n.kind==LocalNodeKind::Filter || is_bound_scalar_aggregate(n)),"RHS requires pure unary relation");
        auto c = candidate(n.children[0]);
        if(n.kind==LocalNodeKind::Aggregate) {
            require(!c.aggregate,"nested scalar aggregate");
            const auto &a=n.aggregates[0];
            auto value=a.kind==LocalAggregateKind::CountStar?integer_expression(1):replace(*a.argument,c.fields);
            require(!contains_marker(value) && !expression_requires_acceptance(value),"non-total scalar aggregate input");
            c.aggregate=a.kind;c.aggregate_input=value;c.aggregate_distinct=a.distinct;
            // Keep post-aggregate aliases typed as the aggregate result, not
            // its operand (COUNT(DATE), for example, returns BIGINT).
            c.fields={{n.schema[0].id,(a.kind==LocalAggregateKind::CountStar || a.kind==LocalAggregateKind::Count)?integer_expression(0):null_expression(n.schema[0].type)}};
            return c;
        }
        if (n.kind == LocalNodeKind::Project) {
            std::map<uint32_t,Expression> fields;
            for (size_t i=0;i<n.schema.size();++i) {
                require(!c.aggregate || n.expressions[i]->kind==ExpressionKind::Column,"scalar aggregate output requires direct alias");
                auto e=replace(n.expressions[i],c.fields);
                require(!contains_marker(e) && !expression_requires_acceptance(e),"non-total scalar candidate");
                fields.emplace(n.schema[i].id,std::move(e));
            }
            c.fields=std::move(fields); return c;
        }
        require(!c.aggregate,"post-aggregate scalar filter");
        auto predicate=replace(*n.predicate,c.fields);
        std::vector<Expression> local;
        std::function<void(const Expression &)> split=[&](const Expression &e) {
            if(e->kind==ExpressionKind::And){for(const auto &child:e->children)split(child);return;}
            if(!contains_marker(e)){require(!expression_requires_acceptance(e),"non-total RHS filter");local.push_back(e);return;}
            require(e->kind==ExpressionKind::Compare && e->name=="=" && e->children.size()==2,"correlation requires strict equality");
            auto a=e->children[0],b=e->children[1];
            if(parameter(a) && parameter(b)) {
                c.outer_equalities.emplace_back(uint32_t(a->children[1]->integer),uint32_t(b->children[1]->integer));return;
            }
            if(parameter(a))std::swap(a,b);
            require(parameter(b) && !contains_marker(a) && !expression_requires_acceptance(a),"correlation operand");
            c.keys.emplace_back(uint32_t(b->children[1]->integer),a);
        };
        split(predicate);
        if(!local.empty()){
            LocalPlanNode filter;filter.kind=LocalNodeKind::Filter;filter.children={c.root};filter.schema=at(c.root).schema;
            filter.predicate=local.size()==1?local[0]:boolean_expression(ExpressionKind::And,local);c.root=append(std::move(filter));
        }
        return c;
    }
    Expression scalar(const Expression &e, uint32_t &outer) {
        const auto id=uint32_t(e->children[1]->integer);
        auto q=std::find_if(result_.graph->subqueries.begin(),result_.graph->subqueries.end(),[&](const auto &q){return q.id==id;});
        require(q!=result_.graph->subqueries.end(),"unknown scalar");
        auto c=candidate(q->root);require(!c.keys.empty(),"no equality bindings");
        const auto output=original_.at(q->root).schema[0].id;
        LocalPlanNode project;project.kind=LocalNodeKind::Project;project.children={c.root};
        const auto value=c.aggregate?c.aggregate_input:c.fields.at(output);
        project.schema.push_back({1,"__candidate",value->type,value->nullable});project.expressions.push_back(value);
        for(size_t i=0;i<c.keys.size();++i){const auto &key=c.keys[i].second;
            project.schema.push_back({uint32_t(i+2),"__key"+std::to_string(i),key->type,key->nullable});project.expressions.push_back(key);}
        const auto projected=append(std::move(project));const auto projected_schema=at(projected).schema;
        LocalPlanNode group;group.kind=LocalNodeKind::Aggregate;group.children={projected};
        for(size_t i=0;i<c.keys.size();++i){auto f=projected_schema[i+1];f.id=uint32_t(i+1);group.schema.push_back(f);group.expressions.push_back(column(projected_schema[i+1]));}
        const auto value_id=uint32_t(c.keys.size()+1),count_id=value_id+1;
        const bool count_star=c.aggregate==LocalAggregateKind::CountStar;
        const bool count_value=count_star || c.aggregate==LocalAggregateKind::Count;
        group.schema.push_back({value_id,"__candidate",original_.at(q->root).schema[0].type,!count_value});group.schema.push_back({count_id,"__rows",{},false});
        group.aggregates={{c.aggregate.value_or(LocalAggregateKind::Min),count_star?std::optional<Expression>{}:std::optional<Expression>{column(projected_schema[0])},c.aggregate_distinct},{LocalAggregateKind::CountStar,{}}};
        const auto grouped=append(std::move(group));const auto right=at(grouped).schema,left=at(outer).schema;
        LocalPlanNode join;join.kind=LocalNodeKind::LeftJoin;join.children={outer,grouped};join.schema=left;
        uint32_t field=0;for(const auto &f:left){field=std::max(field,f.id);join.expressions.push_back(column(f));}
        require(field<=UINT32_MAX-2,"output field identity exhausted");
        std::set<std::string> names;for(const auto &f:left)names.insert(f.name);
        const auto private_name=[&](const std::string &prefix){auto name=prefix;uint32_t i=0;while(names.count(name))name=prefix+"_"+std::to_string(++i);names.insert(name);return name;};
        std::vector<Expression> predicates;
        const auto binding=[&](uint32_t position) {
            require(position>0 && position+2<=e->children.size(),"binding outside scope");
            const auto value=e->children[position+1];
            require(!contains_marker(value) && !expression_requires_acceptance(value),"non-total outer binding");return value;
        };
        for(size_t i=0;i<c.keys.size();++i)predicates.push_back(comparison_expression("=",binding(c.keys[i].first),column(right[i],1)));
        // PG may derive an equality between two input parameters from two
        // bindings of the same local key. It still gates the scalar input bag.
        for(const auto &[a,b]:c.outer_equalities)predicates.push_back(comparison_expression("=",binding(a),binding(b)));
        join.predicate=predicates.size()==1?predicates[0]:boolean_expression(ExpressionKind::And,predicates);
        auto f=right[c.keys.size()];f.id=++field;f.name=private_name("__scalar_value_"+std::to_string(next_));f.nullable=true;
        auto extended_value=right[c.keys.size()];extended_value.nullable=true;
        join.schema.push_back(f);join.expressions.push_back(column(extended_value,1));const auto result_field=f;
        f=right.back();f.id=++field;f.name=private_name("__scalar_rows_"+std::to_string(next_));f.nullable=true;
        join.schema.push_back(f);auto extended_count=right.back();extended_count.nullable=true;join.expressions.push_back(column(extended_count,1));const auto count_field=f;
        outer=append(std::move(join));
        if(c.aggregate) {
            // A global aggregate has one output even on empty input. Missing
            // grouped COUNT restores zero; MIN/MAX already have NULL defaults.
            if(count_value)return case_expression({null_test_expression(column(count_field),false),integer_expression(0),column(result_field)});
            return column(result_field);
        }
        auto count=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Coalesce,{},false,0,0,{}, {},0,{column(count_field),integer_expression(0)}});
        return scalar_expression("__cspark_scalar_value",{column(result_field),count});
    }
    bool has_deferred_check(const Expression &e) {
        if(e->kind==ExpressionKind::Scalar && (e->name=="__cspark_scalar_value" || e->name=="__cspark_slice_bounds" || e->name=="__cspark_deferred_error"))return true;
        for(const auto &child:e->children)if(has_deferred_check(child))return true;return false;
    }
    void limit_scalar_projections() {
        // The cardinality guard belongs to the requested output rows. A global
        // prefix before its Project also protects partitioned source chunks;
        // limiting only the final native result would evaluate too many rows.
        graph().nodes.reserve(graph().nodes.size()*2);
        std::map<uint32_t,LocalPlanNode *> nodes;std::map<uint32_t,unsigned> consumers;
        std::vector<uint32_t> limits;
        for(auto &node:graph().nodes){nodes.emplace(node.id,&node);for(auto child:node.children)++consumers[child];
            if(node.kind==LocalNodeKind::Limit && node.limit && *node.limit)limits.push_back(node.id);}
        const std::set<uint32_t> shared(result_.graph->shared_roots.begin(),result_.graph->shared_roots.end());
        for(const auto &output:graph().outputs)++consumers[output.node];for(auto id:shared)++consumers[id];
        for(auto limit_id:limits){const auto &limit=*nodes.at(limit_id);auto current=limit.children[0];LocalPlanNode *project=nullptr;bool sorted_above=false;
            for(unsigned depth=0;depth<64;++depth){auto &node=*nodes.at(current);
                if(shared.count(current) || consumers[current]!=1)break;
                if(node.kind==LocalNodeKind::Sort && node.children.size()==1){sorted_above=true;current=node.children[0];continue;}
                if(node.kind==LocalNodeKind::Project && node.children.size()==1){
                    for(const auto &value:node.expressions)if(has_deferred_check(value)){project=&node;break;}
                    current=node.children[0];continue;
                }
                if(node.kind==LocalNodeKind::Filter && node.children.size()==1){
                    require(!node.predicate || !has_deferred_check(*node.predicate),"finite scalar-subquery predicate requires demand-sensitive filtering");
                    // A Filter above a scalar Project needs a row mask, not
                    // the unfiltered prefix. Keep that unresolved shape fenced.
                    {std::set<uint32_t> seen;
                        std::function<bool(uint32_t)> guarded=[&](uint32_t id){if(!seen.insert(id).second || shared.count(id))return false;const auto &n=*nodes.at(id);
                            for(const auto &value:n.expressions)if(has_deferred_check(value))return true;
                            for(auto child:n.children)if(guarded(child))return true;return false;};
                        require(!guarded(node.children[0]),"finite filtered scalar projection requires a consumer row mask");
                    }
                }
                // A Sort/aggregate/window/Join below the projection retains
                // its own complete domain. A Sort above it must still evaluate
                // all projected keys/values, so never move across that boundary.
                break;
            }
            if(!project)continue;
            // A sorted prefix must precede the demand-check projection.
            // Recover that position only with a proof for the fields/errors.
            if(sorted_above && nodes.at(project->children[0])->kind!=LocalNodeKind::Sort){
                // Internal demand checks may be placed below a key-only Sort
                // by PG. Commute only that exclusive, predicate-free Project;
                // other failures and guarded sort keys retain their full domain.
                if(project->predicate)continue;
                std::function<bool(const Expression &)> deferred_only=[&](const Expression &e){
                    for(const auto &child:e->children)if(!deferred_only(child))return false;
                    if(e->kind==ExpressionKind::Scalar && (e->name=="__cspark_scalar_value" || e->name=="__cspark_slice_bounds" || e->name=="__cspark_deferred_error"))return true;
                    auto probe=*e;probe.children.clear();for(const auto &child:e->children)probe.children.push_back(null_expression(child->type));
                    return !expression_requires_acceptance(std::make_shared<const BoundExpression>(std::move(probe)));
                };
                bool safe=true;for(const auto &value:project->expressions)safe&=deferred_only(value);if(!safe)continue;
                LocalPlanNode *sort=nullptr;for(auto &candidate:graph().nodes)if(candidate.kind==LocalNodeKind::Sort && candidate.children.size()==1 && candidate.children[0]==project->id && consumers[candidate.id]==1 && !shared.count(candidate.id)){sort=&candidate;break;}
                if(!sort)continue;
                std::function<Expression(const Expression &)> remap=[&](const Expression &e)->Expression{
                    if(e->kind==ExpressionKind::Column){
                        if(e->relation_id!=0){safe=false;return e;}
                        for(size_t i=0;i<project->schema.size();++i)if(project->schema[i].id==e->column_id)return project->expressions.at(i);
                        safe=false;return e;
                    }
                    auto value=*e;value.children.clear();for(const auto &child:e->children)value.children.push_back(remap(child));return std::make_shared<const BoundExpression>(std::move(value));
                };
                auto order=sort->sort_keys;for(auto &key:order){key.expression=remap(key.expression);safe&=!expression_requires_acceptance(key.expression);}if(!safe)continue;
                const auto source=project->children[0],sort_id=sort->id,project_id=project->id;
                for(auto &node:graph().nodes)for(auto &child:node.children)if(child==sort_id)child=project_id;
                sort->children={source};sort->schema=nodes.at(source)->schema;sort->sort_keys=std::move(order);project->children={sort_id};
            }
            require(*limit.limit<=uint64_t(INT64_MAX)-limit.offset,"scalar projection prefix exceeds native signed row count");
            LocalPlanNode cap;cap.kind=LocalNodeKind::Limit;cap.children=project->children;cap.schema=nodes.at(cap.children[0])->schema;cap.limit=*limit.limit+limit.offset;
            auto prefix=append(std::move(cap));project->children={prefix};nodes.emplace(prefix,&graph().nodes.back());consumers[prefix]=1;
        }
    }
public:
    explicit Lowering(const BoundPlan &p):result_(p){
        for(const auto &n:graph().nodes){original_.emplace(n.id,n);next_=std::max(next_,uint64_t(n.id)+1);}
    }
    BoundPlan run() {
        // Only main-relation nodes are consumers. RHS plans remain separate
        // semantic scopes until a consumer is lowered.
        std::set<uint32_t> seen;std::vector<uint32_t> order;
        std::function<void(uint32_t)> walk=[&](uint32_t id){if(!seen.insert(id).second)return;for(auto c:original_.at(id).children)walk(c);order.push_back(id);};
        walk(graph().outputs[0].node);
        for(auto id:order){auto n=original_.at(id);bool changed=false;
            std::function<Expression(const Expression &)> lower=[&](const Expression &e)->Expression {
                if(is_bound_marker(e)){
                    require(e->name=="__cspark_bound_subquery" && n.children.size()==1,"unsupported consumer");
                    changed=true;return scalar(e,n.children[0]);
                }
                auto v=*e;v.children.clear();for(const auto &child:e->children)v.children.push_back(lower(child));
                return std::make_shared<const BoundExpression>(std::move(v));
            };
            visit_bound_expressions(n,[&](Expression &e){e=lower(e);});
            if(changed && n.kind==LocalNodeKind::Filter){
                const auto output=n.schema;
                n.schema=at(n.children[0]).schema;
                const auto filtered=append(n);
                n.kind=LocalNodeKind::Project;n.children={filtered};n.schema=output;n.predicate.reset();n.expressions.clear();
                for(const auto &f:output)n.expressions.push_back(column(f));
            }
            if(changed){auto found=std::find_if(graph().nodes.begin(),graph().nodes.end(),[&](const auto &v){return v.id==id;});*found=std::move(n);}
        }
        graph().outputs.resize(1);result_.graph->subqueries.clear();result_.format_version=result_.graph->shared_roots.empty()?4:5;
        graph().version=std::max<uint32_t>(graph().version,58);
        // Drop the original parameterized RHS and its private ports. Reused
        // source nodes remain reachable through the generated grouped relation.
        seen.clear();std::function<void(uint32_t)> retain=[&](uint32_t id){if(!seen.insert(id).second)return;for(auto child:at(id).children)retain(child);};
        retain(graph().outputs[0].node);for(auto root:result_.graph->shared_roots)retain(root);
        auto &nodes=graph().nodes;nodes.erase(std::remove_if(nodes.begin(),nodes.end(),[&](const auto &n){return !seen.count(n.id);}),nodes.end());
        std::set<uint32_t> ports;
        for(auto &n:nodes){if(n.kind==LocalNodeKind::Input)ports.insert(n.input_port);visit_bound_expressions(n,[](Expression &e){require(!contains_marker(e),"unresolved semantic expression");});}
        auto &inputs=graph().inputs;inputs.erase(std::remove_if(inputs.begin(),inputs.end(),[&](const auto &i){return !ports.count(i.id);}),inputs.end());
        auto &sources=result_.graph->sources;sources.erase(std::remove_if(sources.begin(),sources.end(),[&](const auto &r){return !ports.count(r.id);}),sources.end());
        limit_scalar_projections();
        validate_bound_plan(result_);return result_;
    }
};
} // namespace
BoundPlan lower_bound_subqueries(const BoundPlan &plan) {
    validate_bound_plan(plan);
    if(!plan.graph || plan.graph->subqueries.empty())return plan;
    return Lowering(plan).run();
}
} // namespace cspark
