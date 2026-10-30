#include "../../legacy_planning_api.hpp"
#include "semantic_demand.hpp"
#include "cspark/plan/bound_subquery.hpp"
#include "cspark/master/planning_error.hpp"
#include <algorithm>
#include <functional>
#include <map>
#include <set>
#include <stdexcept>

namespace cspark {
namespace {
void require(bool ok, const char *message) {
    if (!ok) throw std::invalid_argument(std::string("semantic demand: ") + message);
}
void supported(bool ok, const char *message) {
    if (!ok) throw PlanningCapabilityError(std::string("semantic demand: ") + message);
}
class SemanticDemandLowering {
    BoundPlan plan_;
    uint64_t next_ = 1;
    std::set<uint32_t> deferred_values_;
    std::set<uint32_t> passthrough_joins_;
    LocalPlan &graph() { return plan_.graph->operators; }
    uint32_t append(LocalPlanNode node) {
        require(graph().nodes.size() < 10000 && next_ <= UINT32_MAX, "node budget");
        node.id = static_cast<uint32_t>(next_++);
        graph().nodes.push_back(std::move(node));
        return graph().nodes.back().id;
    }
    bool has_deferred_check(const Expression &e) {
        if(e->kind==ExpressionKind::Scalar && (e->name=="__cspark_scalar_value" || e->name=="__cspark_slice_bounds" || e->name=="__cspark_deferred_error"))return true;
        for(const auto &child:e->children)if(has_deferred_check(child))return true;return false;
    }
    void limit_deferred_values() {
        // At most one empty-input filter per existing LIMIT. Keep node references
        // stable while appending those ordinary relational nodes.
        graph().nodes.reserve(graph().nodes.size()*2);
        std::vector<uint32_t> limits;
        std::map<uint32_t,LocalPlanNode *> nodes;std::map<uint32_t,unsigned> consumers;
        for(const auto &node:graph().nodes)if(node.kind==LocalNodeKind::Limit && node.limit)limits.push_back(node.id);
        for(auto &node:graph().nodes){nodes.emplace(node.id,&node);for(auto child:node.children)++consumers[child];}
        const std::set<uint32_t> shared(plan_.graph->shared_roots.begin(),plan_.graph->shared_roots.end());
        for(const auto &output:graph().outputs)++consumers[output.node];for(auto id:shared)++consumers[id];
        std::function<bool(uint32_t,std::set<uint32_t> &)> contains=[&](uint32_t id,std::set<uint32_t> &seen){
            if(shared.count(id) || !seen.insert(id).second)return false;
            if(deferred_values_.count(id))return true;for(auto child:nodes.at(id)->children)if(contains(child,seen))return true;return false;
        };
        for(auto limit_id:limits){
            const auto &limit=*nodes.at(limit_id);
            auto id=limit.children[0];bool found=false,complete=false;
            while(!shared.count(id) && consumers[id]==1){auto &node=*nodes.at(id);
                if(deferred_values_.count(id)){
                    if(*limit.limit==0){
                        require(node.children.size()==1,"deferred scalar VALUES input");
                        LocalPlanNode empty;empty.kind=LocalNodeKind::Filter;empty.children=node.children;
                        empty.schema=nodes.at(node.children[0])->schema;empty.predicate=comparison_expression("=",integer_expression(0),integer_expression(1));
                        auto filtered=append(std::move(empty));node.children={filtered};
                        nodes.emplace(filtered,&graph().nodes.back());deferred_values_.erase(id);found=true;break;
                    }
                    const auto count=*limit.limit>UINT64_MAX-limit.offset?UINT64_MAX:*limit.limit+limit.offset;const auto rows=node.expressions.size()/node.schema.size();
                    if(!complete && count<rows)node.expressions.resize(size_t(count)*node.schema.size());
                    bool remaining=false;for(const auto &e:node.expressions)remaining|=has_deferred_check(e);
                    if(!remaining)deferred_values_.erase(id);found=true;break;
                }
                if(passthrough_joins_.count(id)){id=node.children[0];continue;}
                if(node.children.size()!=1)break;
                if(node.kind==LocalNodeKind::Sort)complete=true;
                else if(node.kind!=LocalNodeKind::Project)break;
                id=node.children[0];
            }
            if(!found){std::set<uint32_t> seen;supported(!contains(limit.children[0],seen),"deferred scalar VALUES requires a complete, sorted or simple prefix consumer");}
        }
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
        const std::set<uint32_t> shared(plan_.graph->shared_roots.begin(),plan_.graph->shared_roots.end());
        for(const auto &output:graph().outputs)++consumers[output.node];for(auto id:shared)++consumers[id];
        for(auto limit_id:limits){const auto &limit=*nodes.at(limit_id);auto current=limit.children[0];LocalPlanNode *project=nullptr;bool sorted_above=false;
            for(unsigned depth=0;depth<64;++depth){auto &node=*nodes.at(current);
                if(shared.count(current) || consumers[current]!=1)break;
                if(passthrough_joins_.count(current)){current=node.children[0];continue;}
                if(node.kind==LocalNodeKind::Sort && node.children.size()==1){sorted_above=true;current=node.children[0];continue;}
                if(node.kind==LocalNodeKind::Project && node.children.size()==1){
                    for(const auto &value:node.expressions)if(has_deferred_check(value)){project=&node;break;}
                    current=node.children[0];continue;
                }
                if(node.kind==LocalNodeKind::Filter && node.children.size()==1){
                    const auto series_initialization=[&]{
                        if(!node.predicate || graph().version<70)return false;const auto &e=*node.predicate;
                        return e->kind==ExpressionKind::Scalar && e->name=="__cspark_deferred_error" && e->children.size()==2 &&
                            e->children[0]->kind==ExpressionKind::BooleanLiteral && e->children[0]->integer==1 &&
                            e->children[1]->kind==ExpressionKind::Integer && e->children[1]->integer==int64_t(DeferredErrorCode::SeriesZeroStep);
                    };
                    // This exact master-generated initializer already checks
                    // the first demanded seed. It is a boundary, not a scalar
                    // predicate that needs a new finite row-selection mask.
                    if(series_initialization())break;
                    supported(!node.predicate || !has_deferred_check(*node.predicate),"finite scalar-subquery predicate requires demand-sensitive filtering");
                    // A Filter above a scalar Project needs a row mask, not
                    // the unfiltered prefix. Keep that unresolved shape fenced.
                    {std::set<uint32_t> seen;
                        std::function<bool(uint32_t)> guarded=[&](uint32_t id){if(!seen.insert(id).second || shared.count(id))return false;const auto &n=*nodes.at(id);
                            for(const auto &value:n.expressions)if(has_deferred_check(value))return true;
                            for(auto child:n.children)if(guarded(child))return true;return false;};
                        supported(!guarded(node.children[0]),"finite filtered scalar projection requires a consumer row mask");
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
    void validate_window_consumers() {
        // A filtered/partitioned finite consumer needs a wider demand mask than
        // the task-private, partition-free prefix lowering can currently prove.
        // Reject that unresolved shape instead of exposing eager parameter errors.
        std::map<uint32_t,const LocalPlanNode *> nodes;for(const auto &node:graph().nodes)nodes.emplace(node.id,&node);
        std::map<uint32_t,unsigned> prefix_consumers;
        for(const auto &node:graph().nodes)for(auto child:node.children)++prefix_consumers[child];
        for(auto id:plan_.graph->shared_roots)prefix_consumers[id]+=2;
        auto window_prefix_safe=[&](const LocalPlanNode &limit){
            std::vector<Expression> predicates;std::vector<LocalSortKey> orders;bool ordered=false,filtered=false;
            auto current=nodes.at(limit.children[0]);
            for(unsigned depth=0;depth<64;++depth){
                if(prefix_consumers[current->id]!=1)return false;
                if(is_window_node(current->kind)){
                    if((!filtered && current->expressions.empty()) || *limit.limit>uint64_t(INT64_MAX) || limit.offset>uint64_t(INT64_MAX)-*limit.limit)return false;
                    if(!ordered)for(const auto &key:current->expressions)if(key->kind!=ExpressionKind::Column)return false;
                    if(ordered){const auto partitions=current->expressions.size();if(orders.size()!=partitions+current->sort_keys.size())return false;
                        for(size_t i=0;i<partitions;++i){const auto &a=orders[i];const auto &b=current->expressions[i];
                            if(a.descending || a.nulls_first || a.expression->kind!=ExpressionKind::Column || b->kind!=ExpressionKind::Column || a.expression->column_id!=b->column_id)return false;
                        }
                        for(size_t i=0;i<current->sort_keys.size();++i){const auto &a=orders[partitions+i],&b=current->sort_keys[i];
                            if(a.descending!=b.descending || a.nulls_first!=b.nulls_first || a.expression->kind!=ExpressionKind::Column || b.expression->kind!=ExpressionKind::Column || a.expression->column_id!=b.expression->column_id)return false;
                        }
                    }
                    const auto &schema=current->schema;
                    const auto &raw_schema=nodes.at(current->children[0])->schema;
                    bool output_filter=false;
                    std::function<void(const Expression &)> dependency=[&](const Expression &value){if(value->kind==ExpressionKind::Column && std::none_of(raw_schema.begin(),raw_schema.end(),[&](const auto &field){return field.id==value->column_id;}))output_filter=true;for(const auto &child:value->children)dependency(child);};
                    for(const auto &predicate:predicates)dependency(predicate);
                    std::function<bool(const Expression &)> raw=[&](const Expression &value){if(value->kind==ExpressionKind::Column)return std::any_of(schema.begin(),schema.end(),[&](const auto &field){return field.id==value->column_id;});for(const auto &child:value->children)if(!raw(child))return false;return true;};
                    for(const auto &predicate:predicates)if(expression_requires_acceptance(predicate) || !raw(predicate))return false;
                    if(output_filter)graph().version=std::max<uint32_t>(graph().version,69);
                    return true;
                }
                if(passthrough_joins_.count(current->id)){current=nodes.at(current->children[0]);continue;}
                if(current->children.size()!=1)return false;
                if(current->kind==LocalNodeKind::Filter){if(!current->predicate)return false;predicates.push_back(*current->predicate);filtered=true;}
                else if(current->kind==LocalNodeKind::Sort){if(!ordered){orders=current->sort_keys;ordered=true;}}
                else if(current->kind==LocalNodeKind::Project){
                    std::function<Expression(const Expression &)> inline_fields=[&](const Expression &value)->Expression{
                        if(value->kind==ExpressionKind::Column){for(size_t i=0;i<current->schema.size();++i)if(current->schema[i].id==value->column_id)return current->expressions.at(i);return value;}
                        auto copy=*value;copy.children.clear();for(const auto &child:value->children)copy.children.push_back(inline_fields(child));return std::make_shared<const BoundExpression>(std::move(copy));};
                    for(auto &predicate:predicates)predicate=inline_fields(predicate);for(auto &order:orders)order.expression=inline_fields(order.expression);
                }else return false;
                current=nodes.at(current->children[0]);
            }
            return false;
        };
        for(const auto &limit:graph().nodes)if(limit.kind==LocalNodeKind::Limit && limit.limit && *limit.limit){
            auto calendar=nodes.at(limit.children[0]);
            for(unsigned depth=0;depth<64;++depth){
                supported(!calendar->range_frame || (!calendar->range_frame->start_calendar && !calendar->range_frame->end_calendar),"calendar RANGE finite consumer requires demand-sensitive frame evaluation");
                if(passthrough_joins_.count(calendar->id)){calendar=nodes.at(calendar->children[0]);continue;}
                if(calendar->children.size()!=1 || (!is_window_node(calendar->kind) && calendar->kind!=LocalNodeKind::Project && calendar->kind!=LocalNodeKind::Filter && calendar->kind!=LocalNodeKind::Sort))break;
                calendar=nodes.at(calendar->children[0]);
            }
            auto current=nodes.at(limit.children[0]);bool filtered=false;
            for(unsigned depth=0;depth<64;++depth){
                if(is_window_node(current->kind)){
                    bool fallible=false;
                    for(const auto &w:current->window_values)if(w.kind==LocalValueWindowKind::Ntile){
                        auto value=w.value;while(value->kind==ExpressionKind::Cast)value=value->children[0];
                        const bool safe=value->kind==ExpressionKind::Null || (value->kind==ExpressionKind::Integer && value->integer>0 && value->integer<=INT32_MAX);
                        fallible|=!safe;
                    }
                    supported(!fallible || (!filtered && current->expressions.empty()) || window_prefix_safe(limit),"filtered or partitioned NTILE LIMIT requires demand-sensitive window consumers");
                    bool deferred_value=false;
                    for(const auto &w:current->window_offsets)for(const auto &argument:{w.value,w.offset,w.default_value})deferred_value|=expression_requires_acceptance(argument);
                    for(const auto &w:current->window_values)if(w.kind!=LocalValueWindowKind::Ntile){
                        deferred_value|=expression_requires_acceptance(w.value);
                        if(w.index)deferred_value|=expression_requires_acceptance(*w.index);
                        if(w.kind==LocalValueWindowKind::Nth && w.index){
                            auto index=*w.index;
                            if(index->kind==ExpressionKind::Cast && index->children.size()==1 && index->children[0]->kind==ExpressionKind::Integer && index->children[0]->integer>0 && index->children[0]->integer<=INT32_MAX)index=index->children[0];
                            deferred_value|=!(index->kind==ExpressionKind::Null || (index->kind==ExpressionKind::Integer && index->integer>0));
                        }
                    }
                    supported(!deferred_value || (!filtered && current->expressions.empty()) || window_prefix_safe(limit),"filtered deferred window LIMIT requires a demand-preserving consumer boundary");
                    bool aggregate_fallible=false;
                    for(const auto &a:current->aggregates){
                        if(a.argument)aggregate_fallible|=expression_requires_acceptance(*a.argument);
                        for(const auto &argument:a.arguments)aggregate_fallible|=expression_requires_acceptance(argument);
                    }
                    supported(!aggregate_fallible || (!filtered && current->expressions.empty()) || window_prefix_safe(limit),"filtered or partitioned aggregate LIMIT requires demand-sensitive window consumers");break;
                }
                if(passthrough_joins_.count(current->id)){current=nodes.at(current->children[0]);continue;}
                if(current->children.size()!=1 || (current->kind!=LocalNodeKind::Project && current->kind!=LocalNodeKind::Sort && current->kind!=LocalNodeKind::Filter))break;
                filtered|=current->kind==LocalNodeKind::Filter;current=nodes.at(current->children[0]);
            }
        }
    }
public:
    explicit SemanticDemandLowering(const BoundPlan &plan,const std::set<uint32_t> &proofs) : plan_(plan),passthrough_joins_(proofs) {
        std::map<uint32_t,const LocalPlanNode *> nodes;
        for(const auto &node:graph().nodes)nodes.emplace(node.id,&node);
        std::function<bool(uint32_t,unsigned)> one_row=[&](uint32_t id,unsigned depth){
            if(depth>=128 || !nodes.count(id))return false;
            const auto &n=*nodes.at(id);
            if(n.kind==LocalNodeKind::ScalarSubquery)return true;
            if(n.kind==LocalNodeKind::Aggregate && n.expressions.empty())return true;
            if((n.kind==LocalNodeKind::Project || n.kind==LocalNodeKind::Sort) && n.children.size()==1)return one_row(n.children[0],depth+1);
            return false;
        };
        for(auto id:passthrough_joins_){
            require(nodes.count(id),"missing independent-join proof owner");const auto &n=*nodes.at(id);
            require(n.kind==LocalNodeKind::NestedLoopJoin && n.children.size()==2 && one_row(n.children[1],0),"invalid one-row join proof");
        }
        for (const auto &node : graph().nodes) {
            next_ = std::max(next_, uint64_t(node.id) + 1);
            if (node.kind == LocalNodeKind::Values && !node.children.empty()) {
                for (const auto &e : node.expressions) {
                    if (has_deferred_check(e)) { deferred_values_.insert(node.id); break; }
                }
            }
        }
    }
    BoundPlan run(bool raw_admission) {
        // These are PG raw-plan admission limits, not restrictions on historical
        // executable typed graphs. Preserve the caller's origin across lowering.
        if(raw_admission)validate_window_consumers();
        limit_deferred_values();
        limit_scalar_projections();
        validate_bound_plan(plan_);
        return plan_;
    }
};
} // namespace
PendingSubqueryDemand lower_pending_subquery_demand(const BoundPlan &plan) {
    PendingSubqueryDemand result{plan,{}};
    if(!plan.graph || plan.graph->subqueries.empty())return result;
    auto &graph=result.plan.graph->operators;std::map<uint32_t,LocalPlanNode> nodes;std::map<uint32_t,unsigned> uses;
    uint64_t next=1,field=1;for(const auto &node:graph.nodes){nodes.emplace(node.id,node);next=std::max(next,uint64_t(node.id)+1);for(const auto &f:node.schema)field=std::max(field,uint64_t(f.id)+1);for(auto child:node.children)++uses[child];}
    for(const auto &output:graph.outputs)++uses[output.node];
    const std::set<uint32_t> shared(result.plan.graph->shared_roots.begin(),result.plan.graph->shared_roots.end());for(auto root:shared)++uses[root];
    std::set<uint32_t> parameterized;
    std::function<void(uint32_t)> protect=[&](uint32_t id){if(!parameterized.insert(id).second)return;for(auto child:nodes.at(id).children)protect(child);};
    for(const auto &query:result.plan.graph->subqueries)if(!query.parameters.empty())protect(query.root);
    std::function<bool(const Expression &)> pending=[&](const Expression &e){
        if(e->kind==ExpressionKind::Scalar && (e->name=="__cspark_bound_subquery" || e->name=="__cspark_bound_exists" || e->name=="__cspark_bound_mark" || e->name=="__cspark_bound_mark_true"))return true;
        for(const auto &child:e->children)if(pending(child))return true;return false;
    };
    for(const auto &entry:nodes){const auto &limit=entry.second;
        if(parameterized.count(limit.id) || limit.kind!=LocalNodeKind::Limit || !limit.limit || !*limit.limit || limit.children.size()!=1)continue;
        uint32_t current=limit.children[0],consumer=0;
        for(unsigned depth=0;depth<64;++depth){const auto &node=nodes.at(current);
            if(shared.count(current) || uses[current]!=1 || node.kind!=LocalNodeKind::Project || node.children.size()!=1)break;
            if(std::any_of(node.expressions.begin(),node.expressions.end(),pending))consumer=current;
            current=node.children[0];
        }
        if(!consumer || result.consumers.count(consumer))continue;
        require(*limit.limit<=uint64_t(INT64_MAX)-limit.offset,"scalar prefix exceeds signed row count");
        require(next<=UINT32_MAX-1 && field<=UINT32_MAX && graph.nodes.size()<=9998,"finite subquery prefix budget");
        const auto source=nodes.at(consumer).children[0];
        LocalPlanNode cap;cap.id=uint32_t(next++);cap.kind=LocalNodeKind::Limit;cap.children={source};cap.schema=nodes.at(source).schema;cap.limit=*limit.limit+limit.offset;
        LocalPlanNode ordinal;ordinal.id=uint32_t(next++);ordinal.kind=LocalNodeKind::WindowRowNumber;ordinal.children={cap.id};ordinal.schema=cap.schema;
        ColumnField position{uint32_t(field++),"__finite_subquery_ordinal_"+std::to_string(consumer),{},false};ordinal.schema.push_back(position);
        const auto input=ordinal.id;graph.nodes.push_back(std::move(cap));graph.nodes.push_back(std::move(ordinal));
        auto owner=std::find_if(graph.nodes.begin(),graph.nodes.end(),[&](const auto &node){return node.id==consumer;});owner->children={input};
        result.consumers.emplace(consumer,SubqueryPrefixProof{input,position});graph.version=std::max<uint32_t>(graph.version,11);
    }
    return result;
}
BoundPlan lower_semantic_demand(const BoundPlan &plan,const std::set<uint32_t> &proofs,std::optional<bool> raw_admission) {
    validate_bound_plan(plan);
    if (!plan.graph) return plan;
    return SemanticDemandLowering(plan,proofs).run(raw_admission.value_or(plan.format_version==7));
}
} // namespace cspark
