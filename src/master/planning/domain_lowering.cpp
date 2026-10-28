#include "domain_lowering.hpp"
#include "cspark/plan/bound_subquery.hpp"
#include "scoped_errors.hpp"
#include <algorithm>
#include <map>
#include <set>
#include <stdexcept>

namespace cspark {
namespace {
void require(bool value,const char *message) {
    if(!value)throw std::invalid_argument(std::string("parameter domain: ")+message);
}
Expression col(const ColumnField &field,uint32_t side=0) {
    return std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Column,field.type,field.nullable,side,field.id,{},field.name,0,{}});
}
Expression coalesce(Expression a,Expression b) {
    const auto type=a->type;const auto nullable=a->nullable && b->nullable;
    return std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Coalesce,type,nullable,0,0,{},{},0,{std::move(a),std::move(b)}});
}
Expression conjunction(const std::vector<Expression> &values) {
    require(!values.empty(),"empty conjunction");
    return values.size()==1?values[0]:boolean_expression(ExpressionKind::And,values);
}
Expression null_equal(Expression a,Expression b) {
    // SQL domain equality treats NULL captures as one parameter value.
    return boolean_expression(ExpressionKind::Or,{
        coalesce(comparison_expression("=",a,b),comparison_expression("=",integer_expression(0),integer_expression(1))),
        boolean_expression(ExpressionKind::And,{null_test_expression(a,false),null_test_expression(b,false)})});
}
class DomainLowering {
    BoundOperatorGraph &bound_;
    DomainNestedLowerer nested_;
    ScopedDomainContext &context_;uint32_t scope_=0;
    std::map<uint32_t,LocalPlanNode> original_;
    uint64_t next_=1,field_=1;uint32_t domain_=0;
    Schema keys_;
    std::vector<Expression> slice_errors_;
    struct Barrier {uint32_t owner;DomainRelation summary;Expression demand;};
    std::vector<Barrier> barriers_;
    using Relation=DomainRelation;
    std::map<uint32_t,Relation> lowered_;
    const LocalPlanNode &at(uint32_t id) const {
        auto found=std::find_if(bound_.operators.nodes.begin(),bound_.operators.nodes.end(),[&](const auto &n){return n.id==id;});
        require(found!=bound_.operators.nodes.end(),"missing node");return *found;
    }
    uint32_t append(LocalPlanNode node) {
        for(const auto &existing:bound_.operators.nodes)next_=std::max(next_,uint64_t(existing.id)+1);
        require(bound_.operators.nodes.size()<10000 && next_<=UINT32_MAX,"operator budget");
        node.id=uint32_t(next_++);bound_.operators.nodes.push_back(std::move(node));return bound_.operators.nodes.back().id;
    }
    ColumnField field(const DataType &type,bool nullable,const char *name="domain") {
        for(const auto &node:bound_.operators.nodes)for(const auto &existing:node.schema)field_=std::max(field_,uint64_t(existing.id)+1);
        require(field_<=UINT32_MAX,"field budget");const auto id=uint32_t(field_++);
        return {id,std::string("__")+name+"_"+std::to_string(id),type,nullable};
    }
    Expression rewrite(const Expression &e,const std::vector<Relation> &children) {
        if(is_bound_marker(e) && e->name=="__cspark_bound_parameter") {
            require(e->children.size()==2,"parameter shape");const auto index=e->children[1]->integer;
            require(!children.empty() && index>0 && size_t(index)<=children[0].keys.size(),"capture binding");
            return col(children[0].keys[index-1]);
        }
        auto value=*e;value.children.clear();
        for(const auto &child:e->children)value.children.push_back(rewrite(child,children));
        return std::make_shared<const BoundExpression>(std::move(value));
    }
    void expressions(LocalPlanNode &node,const std::vector<Relation> &children) {
        visit_bound_expressions(node,[&](Expression &e){e=rewrite(e,children);});
        if(nested_ && node.children.size()==1)visit_bound_expressions(node,[&](Expression &e){e=nested_(e,node.children[0]);});
    }
    Relation cross(uint32_t root) {
        const auto left=at(root).schema,right=at(domain_).schema;
        LocalPlanNode join;join.kind=LocalNodeKind::NestedLoopJoin;join.children={root,domain_};join.schema=left;
        for(const auto &f:left)join.expressions.push_back(col(f));Schema keys;
        for(const auto &f:right){auto output=field(f.type,f.nullable);keys.push_back(output);join.schema.push_back(output);join.expressions.push_back(col(f,1));}
        return {append(std::move(join)),std::move(keys)};
    }
    Expression inherited_error(const std::vector<Relation> &children) {
        Expression error=integer_expression(0);for(const auto &child:children)if(child.error)error=first_scoped_error(error,col(*child.error));return error;
    }
    bool error_free(const Expression &error) {return error->kind==ExpressionKind::Integer && error->integer==0;}
    Relation error_projection(LocalPlanNode node,const Schema &keys,Expression error) {
        std::optional<ColumnField> state;
        if(!error_free(error)){state=field({},false,"error");node.schema.push_back(*state);node.expressions.push_back(error);bound_.operators.version=std::max<uint32_t>(bound_.operators.version,68);}
        for(const auto &key:keys){node.schema.push_back(key);node.expressions.push_back(col(key));}
        return {append(std::move(node)),keys,state};
    }
    Relation project_keys(LocalPlanNode node,const Schema &keys) {
        for(const auto &f:keys){node.schema.push_back(f);node.expressions.push_back(col(f));}
        return {append(std::move(node)),keys};
    }
    // Aggregate the first failing input row, preserving the error category in
    // the low three bits. DECIMAL(38,0) covers every BIGINT row ordinal * 8.
    std::optional<ColumnField> aggregate_error(LocalPlanNode &node,const Schema &keys,Expression error) {
        if(error_free(error))return {};
        LocalPlanNode rank;rank.kind=LocalNodeKind::WindowRowNumber;rank.children=node.children;rank.schema=at(node.children[0]).schema;
        for(const auto &key:keys)rank.expressions.push_back(col(key));
        auto ordinal=field({},false,"error_row");rank.schema.push_back(ordinal);node.children={append(std::move(rank))};
        auto encoded=arithmetic_expression(ExpressionKind::Add,
            arithmetic_expression(ExpressionKind::Multiply,cast_expression(col(ordinal),{TypeKind::Decimal,38,0}),cast_expression(integer_expression(8),{TypeKind::Decimal,38,0})),
            cast_expression(error,{TypeKind::Decimal,38,0}));
        auto selected=case_expression({comparison_expression(">",error,integer_expression(0)),encoded,null_expression(encoded->type)});
        auto state=field(encoded->type,true,"first_error");node.schema.push_back(state);node.aggregates.push_back({LocalAggregateKind::Min,selected});
        bound_.operators.version=std::max<uint32_t>(bound_.operators.version,68);return state;
    }
    Expression decode_error(const ColumnField &encoded,uint32_t side=0) {
        return coalesce(cast_expression(scalar_expression("mod",{col(encoded,side),cast_expression(integer_expression(8),{TypeKind::Decimal,38,0})}),{}),integer_expression(0));
    }
    Relation aggregate(LocalPlanNode node,const Relation &child) {
        const auto old=node.schema;const auto groups=node.expressions.size();const bool grouping_sets=node.kind==LocalNodeKind::GroupingSets;
        expressions(node,{child});auto error=inherited_error({child});
        for(auto &expression:node.expressions){auto lifted=lift_scoped_errors(expression);expression=lifted.value;error=first_scoped_error(error,lifted.error);}
        std::vector<size_t> aggregate_order;for(size_t i=0;i<node.aggregates.size();++i)aggregate_order.push_back(i);
        const auto demand=std::find_if(bound_.aggregate_demands.begin(),bound_.aggregate_demands.end(),[&](const auto &d){return d.node==node.id;});
        if(demand!=bound_.aggregate_demands.end()){
            require(demand->transitions.size()==node.aggregates.size(),"aggregate transition arity");
            std::stable_sort(aggregate_order.begin(),aggregate_order.end(),[&](auto a,auto b){return demand->transitions[a]<demand->transitions[b];});
        }
        for(auto index:aggregate_order){auto &aggregate=node.aggregates[index];
            if(aggregate.argument){auto lifted=lift_scoped_errors(*aggregate.argument);aggregate.argument=lifted.value;error=first_scoped_error(error,lifted.error);}
            for(auto &argument:aggregate.arguments){auto lifted=lift_scoped_errors(argument);argument=lifted.value;error=first_scoped_error(error,lifted.error);}
        }
        Schema outputs;std::vector<Expression> grouping=node.expressions;
        for(size_t i=0;i<groups;++i)outputs.push_back(old[i]);
        Schema keys;
        for(const auto &key:child.keys){auto output=field(key.type,key.nullable);keys.push_back(output);outputs.push_back(output);grouping.push_back(col(key));}
        outputs.insert(outputs.end(),old.begin()+groups,old.end());node.schema=outputs;node.expressions=std::move(grouping);
        if(node.kind==LocalNodeKind::GroupingSets){
            for(auto &set:node.grouping_sets)for(size_t i=0;i<keys.size();++i)set.push_back(uint32_t(groups+i));
        }
        const auto blocking=std::find_if(bound_.blocking_demands.begin(),bound_.blocking_demands.end(),[&](const auto &d){return d.node==node.id;});
        if(blocking!=bound_.blocking_demands.end() && blocking->complete && !error_free(error)){
            LocalPlanNode projection;projection.kind=LocalNodeKind::Project;projection.children=node.children;projection.schema=at(node.children[0]).schema;
            for(const auto &f:projection.schema)projection.expressions.push_back(col(f));auto state=field({},false,"aggregate_input_error");projection.schema.push_back(state);projection.expressions.push_back(error);
            auto producer=Relation{append(std::move(projection)),child.keys,state};auto summary=summarize_materialized(producer);
            barriers_.push_back({scope_,summary,comparison_expression("=",integer_expression(1),integer_expression(1))});node.children={producer.root};
        }
        const auto error_state=aggregate_error(node,child.keys,error);auto grouped=append(std::move(node));
        if(groups || grouping_sets){
            if(!error_state)return {grouped,keys};
            LocalPlanNode project;project.kind=LocalNodeKind::Project;project.children={grouped};
            for(const auto &f:old){project.schema.push_back(f);project.expressions.push_back(col(f));}
            return error_projection(std::move(project),keys,decode_error(*error_state));
        }
        // Grouping by captures loses the single empty global-aggregate row.
        // Restore every domain and use COUNT's zero default only for absent groups.
        const auto right=at(grouped).schema,left=at(domain_).schema;
        LocalPlanNode join;join.kind=LocalNodeKind::LeftJoin;join.children={domain_,grouped};std::vector<Expression> predicates;
        for(size_t i=0;i<keys.size();++i)predicates.push_back(null_equal(col(left[i]),col(keys[i],1)));
        join.predicate=conjunction(predicates);Schema returned;
        const auto &aggregates=at(grouped).aggregates;
        for(size_t i=0;i<old.size();++i){auto f=old[i];auto input=right[keys.size()+i];input.nullable=true;
            Expression value=col(input,1);
            if(aggregates[i].kind==LocalAggregateKind::Count || aggregates[i].kind==LocalAggregateKind::CountStar)value=coalesce(value,integer_expression(0));
            f.nullable=value->nullable;join.schema.push_back(f);join.expressions.push_back(value);
        }
        std::optional<ColumnField> restored_error;
        if(error_state){auto state=*error_state;state.nullable=true;restored_error=field({},false,"error");join.schema.push_back(*restored_error);join.expressions.push_back(decode_error(state,1));}
        for(const auto &key:left){auto output=field(key.type,key.nullable);returned.push_back(output);join.schema.push_back(output);join.expressions.push_back(col(key));}
        return {append(std::move(join)),returned,restored_error};
    }
    Relation lower(uint32_t id) {
        const auto found=lowered_.find(id);if(found!=lowered_.end())return found->second;
        const bool shared=std::find(bound_.shared_roots.begin(),bound_.shared_roots.end(),id)!=bound_.shared_roots.end();
        const auto scope=std::find_if(bound_.shared_scopes.begin(),bound_.shared_scopes.end(),[&](const auto &s){return s.root==id;});
        // A global materialized CTE remains one complete producer. Cross its
        // output with this domain; never reevaluate its definition per scope.
        const bool independent_owner=scope!=bound_.shared_scopes.end() && std::any_of(bound_.subqueries.begin(),bound_.subqueries.end(),[&](const auto &q){return q.id==scope->scope && q.parameters.empty();});
        Relation result;
        if(shared && (scope==bound_.shared_scopes.end() || independent_owner))result=cross(id);
        else if(shared && scope->scope!=scope_)result=ancestor_shared(id,scope->scope);
        else result=lower_node(id);
        for(size_t i=0;i<result.keys.size();++i)context_.lineage[result.keys[i].id]=context_.lineage.at(keys_[i].id);
        lowered_.emplace(id,result);
        if(shared && scope!=bound_.shared_scopes.end() && scope->scope==scope_)bound_.shared_roots.push_back(result.root);
        return result;
    }
    Relation summarize_materialized(const Relation &producer) {
        require(producer.error.has_value(),"materialized error state");
        LocalPlanNode group;group.kind=LocalNodeKind::Aggregate;group.children={producer.root};Schema keys;
        for(const auto &key:producer.keys){auto output=field(key.type,key.nullable);keys.push_back(output);group.schema.push_back(output);group.expressions.push_back(col(key));}
        const auto state=aggregate_error(group,producer.keys,col(*producer.error));
        auto root=append(std::move(group));bound_.shared_roots.push_back(root);return {root,keys,state};
    }
    Relation ancestor_shared(uint32_t id,uint32_t owner) {
        const auto defining=context_.scopes.find(owner);require(defining!=context_.scopes.end(),"ancestor CTE domain owner");
        const auto identity=std::make_pair(id,defining->second.domain);auto cached=context_.shared.find(identity);
        if(cached==context_.shared.end())cached=context_.shared.emplace(identity,defining->second.instantiate(id)).first;
        const auto producer=cached->second;
        if(producer.error){auto barrier=context_.barriers.find(identity);
            if(barrier==context_.barriers.end())barrier=context_.barriers.emplace(identity,defining->second.summarize(producer)).first;
            barriers_.push_back({owner,barrier->second,comparison_expression("=",integer_expression(1),integer_expression(1))});
        }
        LocalPlanNode join;join.kind=LocalNodeKind::InnerJoin;join.children={producer.root,domain_};std::vector<Expression> predicates;
        for(size_t i=0;i<producer.keys.size();++i){
            auto binding=std::find_if(keys_.begin(),keys_.end(),[&](const auto &key){const auto &lineage=context_.lineage.at(key.id);auto value=lineage.find(owner);return value!=lineage.end() && value->second==i;});
            require(binding!=keys_.end(),"ancestor CTE domain identity capture");predicates.push_back(null_equal(col(producer.keys[i]),col(*binding,1)));
        }
        join.predicate=conjunction(predicates);join.schema=original_.at(id).schema;
        for(const auto &f:join.schema)join.expressions.push_back(col(f));
        std::optional<ColumnField> error;
        if(producer.error){error=field({},false,"cte_error");join.schema.push_back(*error);join.expressions.push_back(col(*producer.error));}
        Schema keys;for(const auto &key:keys_){auto output=field(key.type,key.nullable);keys.push_back(output);join.schema.push_back(output);join.expressions.push_back(col(key,1));}
        return {append(std::move(join)),keys,error};
    }
    Relation lower_node(uint32_t id) {
        auto node=original_.at(id);std::vector<Relation> children;const auto barrier_begin=barriers_.size();
        for(auto child:node.children)children.push_back(lower(child));
        for(size_t i=0;i<children.size();++i)node.children[i]=children[i].root;
        if(node.kind==LocalNodeKind::Values){
            Relation input=children.empty()?Relation{domain_,keys_}:children[0];node.children={input.root};expressions(node,{input});
            const auto width=node.schema.size(),rows=node.expressions.size()/width;std::vector<Expression> values;
            std::vector<Expression> errors;bool deferred=input.error.has_value();
            for(size_t row=0;row<rows;++row){auto error=inherited_error({input});
                for(size_t column=0;column<width;++column){auto lifted=lift_scoped_errors(node.expressions[row*width+column]);values.push_back(lifted.value);error=first_scoped_error(error,lifted.error);deferred|=lifted.deferred;}
                errors.push_back(error);
            }
            std::optional<ColumnField> state;if(deferred)state=field({},false,"values_error");
            node.expressions.clear();
            for(size_t row=0;row<rows;++row){node.expressions.insert(node.expressions.end(),values.begin()+row*width,values.begin()+(row+1)*width);
                for(const auto &key:input.keys)node.expressions.push_back(col(key));if(state)node.expressions.push_back(errors[row]);}
            node.schema.insert(node.schema.end(),input.keys.begin(),input.keys.end());if(state)node.schema.push_back(*state);
            return {append(std::move(node)),input.keys,state};
        }
        if(children.empty())return cross(id);
        if(node.kind==LocalNodeKind::Aggregate || node.kind==LocalNodeKind::GroupingSets)return aggregate(std::move(node),children[0]);
        if(node.kind==LocalNodeKind::Project){
            const auto blocking=std::find_if(bound_.blocking_demands.begin(),bound_.blocking_demands.end(),[&](const auto &d){return d.node==id;});
            if(blocking!=bound_.blocking_demands.end() && blocking->complete && children[0].error){auto summary=summarize_materialized(children[0]);barriers_.push_back({scope_,summary,comparison_expression("=",integer_expression(1),integer_expression(1))});}
            expressions(node,children);auto error=inherited_error(children);
            for(auto &expression:node.expressions){auto lifted=lift_scoped_errors(expression);expression=lifted.value;error=first_scoped_error(error,lifted.error);}
            return error_projection(std::move(node),children[0].keys,error);
        }
        if(node.kind==LocalNodeKind::Filter){
            expressions(node,children);auto error=inherited_error(children);auto lifted=lift_scoped_errors(*node.predicate);error=first_scoped_error(error,lifted.error);node.predicate=lifted.value;
            node.schema=at(node.children[0]).schema;
            if(error_free(error))return {append(std::move(node)),children[0].keys};
            LocalPlanNode project;project.kind=LocalNodeKind::Project;project.children=node.children;project.schema=node.schema;
            for(const auto &f:project.schema)project.expressions.push_back(col(f));
            auto state=field({},false,"filter_error");project.schema.push_back(state);project.expressions.push_back(error);node.children={append(std::move(project))};node.schema=at(node.children[0]).schema;
            node.predicate=boolean_expression(ExpressionKind::Or,{comparison_expression(">",col(state),integer_expression(0)),*node.predicate});
            return {append(std::move(node)),children[0].keys,state};
        }
        if(node.kind==LocalNodeKind::Sort || node.kind==LocalNodeKind::PartitionSort){
            expressions(node,children);node.schema=at(node.children[0]).schema;auto error=inherited_error(children);
            for(auto &key:node.sort_keys){auto lifted=lift_scoped_errors(key.expression);key.expression=lifted.value;error=first_scoped_error(error,lifted.error);}
            std::optional<ColumnField> state=children[0].error;
            if(!error_free(error)){
                LocalPlanNode projection;projection.kind=LocalNodeKind::Project;projection.children=node.children;projection.schema=node.schema;
                for(const auto &f:projection.schema)projection.expressions.push_back(col(f));state=field({},false,"sort_error");projection.schema.push_back(*state);projection.expressions.push_back(error);
                node.children={append(std::move(projection))};node.schema=at(node.children[0]).schema;
                const auto blocking=std::find_if(bound_.blocking_demands.begin(),bound_.blocking_demands.end(),[&](const auto &d){return d.node==id;});
                if(blocking==bound_.blocking_demands.end() || blocking->complete){auto summary=summarize_materialized({node.children[0],children[0].keys,state});barriers_.push_back({scope_,summary,comparison_expression("=",integer_expression(1),integer_expression(1))});}
            }
            return {append(std::move(node)),children[0].keys,state};
        }
        if(is_window_node(node.kind)){
            expressions(node,children);for(const auto &key:children[0].keys)node.expressions.push_back(col(key));
            // Window outputs append after the entire widened input.
            const auto old_child=original_.at(original_.at(id).children[0]).schema.size();
            auto output=at(node.children[0]).schema;output.insert(output.end(),node.schema.begin()+old_child,node.schema.end());node.schema=std::move(output);
            return {append(std::move(node)),children[0].keys,children[0].error};
        }
        if(node.kind==LocalNodeKind::Limit || node.kind==LocalNodeKind::LocalTopK){
            auto ordering=at(children[0].root).sort_keys;Expression offset=integer_expression(int64_t(node.offset));std::optional<Expression> limit;
            if(node.limit)limit=integer_expression(int64_t(*node.limit));bool ties=false;
            const auto slice=std::find_if(bound_.slices.begin(),bound_.slices.end(),[&](const auto &s){return s.node==id;});
            if(slice!=bound_.slices.end()){
                if(slice->offset)offset=rewrite(*slice->offset,children);
                if(slice->limit)limit=rewrite(*slice->limit,children);ties=slice->with_ties;
                const auto error=lift_scoped_errors(scalar_expression("__cspark_slice_bounds",{integer_expression(0),slice->limit.value_or(null_expression()),slice->offset.value_or(null_expression())}));
                slice_errors_.push_back(error.error);
            }
            std::optional<Expression> demand_limit=node.limit?std::optional<Expression>{integer_expression(int64_t(*node.limit))}:std::optional<Expression>{};
            if(slice!=bound_.slices.end() && slice->limit)demand_limit=*slice->limit;
            if(demand_limit){auto demanded=boolean_expression(ExpressionKind::Or,{null_test_expression(*demand_limit,false),comparison_expression(">",*demand_limit,integer_expression(0))});
                for(size_t i=barrier_begin;i<barriers_.size();++i)barriers_[i].demand=boolean_expression(ExpressionKind::And,{barriers_[i].demand,demanded});}
            offset=coalesce(offset,integer_expression(0));
            LocalPlanNode rank;rank.kind=LocalNodeKind::WindowRowNumber;rank.children={children[0].root};rank.schema=at(children[0].root).schema;
            for(const auto &key:children[0].keys)rank.expressions.push_back(col(key));rank.sort_keys=ordering;
            auto number=field({},false,"domain_row");rank.schema.push_back(number);auto ranked=append(std::move(rank));
            auto endpoint=number;
            if(ties){
                LocalPlanNode peers;peers.kind=LocalNodeKind::WindowRank;peers.children={ranked};peers.schema=at(ranked).schema;peers.sort_keys=ordering;
                for(const auto &key:children[0].keys)peers.expressions.push_back(col(key));endpoint=field({},false,"domain_peer");peers.schema.push_back(endpoint);ranked=append(std::move(peers));
            }
            LocalPlanNode filter;filter.kind=LocalNodeKind::Filter;filter.children={ranked};filter.schema=at(ranked).schema;std::vector<Expression> predicates;
            predicates.push_back(comparison_expression(">",col(number),offset));
            if(limit){
                // Decimal addition avoids introducing BIGINT overflow at the
                // offset + count boundary; NULL count means unlimited.
                auto end=arithmetic_expression(ExpressionKind::Add,cast_expression(offset,{TypeKind::Decimal,38,0}),cast_expression(*limit,{TypeKind::Decimal,38,0}));
                predicates.push_back(boolean_expression(ExpressionKind::Or,{null_test_expression(*limit,false),comparison_expression("<=",cast_expression(col(endpoint),{TypeKind::Decimal,38,0}),end)}));
            }
            if(predicates.empty())return children[0];filter.predicate=conjunction(predicates);auto filtered=append(std::move(filter));
            LocalPlanNode projection;projection.kind=LocalNodeKind::Project;projection.children={filtered};projection.schema=at(children[0].root).schema;
            for(const auto &f:projection.schema)projection.expressions.push_back(col(f));return {append(std::move(projection)),children[0].keys,children[0].error};
        }
        if(node.kind==LocalNodeKind::UnionAll || node.kind==LocalNodeKind::Intersect || node.kind==LocalNodeKind::IntersectAll || node.kind==LocalNodeKind::Except || node.kind==LocalNodeKind::ExceptAll){
            require(children.size()>=2,"set branches");Schema keys;const auto width=node.schema.size();
            const bool errors=std::any_of(children.begin(),children.end(),[](const auto &child){return child.error.has_value();});
            std::optional<ColumnField> state;
            for(const auto &key:children[0].keys){auto output=field(key.type,key.nullable);keys.push_back(output);node.schema.push_back(output);}
            if(errors){state=field({},false,"set_error");node.schema.push_back(*state);}
            for(size_t branch=0;branch<children.size();++branch){
                LocalPlanNode align;align.kind=LocalNodeKind::Project;align.children={children[branch].root};align.schema=node.schema;const auto input=at(children[branch].root).schema;
                for(size_t i=0;i<width;++i)align.expressions.push_back(col(input[i]));
                for(const auto &key:children[branch].keys)align.expressions.push_back(col(key));
                if(errors)align.expressions.push_back(children[branch].error?col(*children[branch].error):integer_expression(0));
                node.children[branch]=append(std::move(align));
            }
            return {append(std::move(node)),keys,state};
        }
        if(children.size()==2){
            // Each branch independently carries captures. Domain equality is
            // part of ON, including outer/semi/anti joins, before NULL extension.
            expressions(node,children);std::vector<Expression> predicates;
            if(node.predicate)predicates.push_back(*node.predicate);
            for(size_t i=0;i<children[0].keys.size();++i)predicates.push_back(null_equal(col(children[0].keys[i]),col(children[1].keys[i],1)));
            node.predicate=conjunction(predicates);
            if(node.kind==LocalNodeKind::NestedLoopJoin)node.kind=LocalNodeKind::InnerJoin;
            Schema keys;const bool right=node.kind==LocalNodeKind::RightJoin || node.kind==LocalNodeKind::RightAntiJoin;
            for(size_t i=0;i<children[0].keys.size();++i){auto output=field(children[0].keys[i].type,children[0].keys[i].nullable);keys.push_back(output);node.schema.push_back(output);
                Expression value=col(right?children[1].keys[i]:children[0].keys[i],right?1:0);
                if(node.kind==LocalNodeKind::FullJoin){auto a=children[0].keys[i],b=children[1].keys[i];a.nullable=b.nullable=true;value=coalesce(col(a),col(b,1));}
                node.expressions.push_back(value);
            }
            std::optional<ColumnField> state;Expression error=integer_expression(0);
            for(size_t side=0;side<children.size();++side)if(children[side].error){auto input=*children[side].error;
                if(node.kind==LocalNodeKind::LeftJoin || node.kind==LocalNodeKind::RightJoin || node.kind==LocalNodeKind::FullJoin)input.nullable=true;
                error=first_scoped_error(error,coalesce(col(input,uint32_t(side)),integer_expression(0)));
            }
            if(!error_free(error)){state=field({},false,"join_error");node.schema.push_back(*state);node.expressions.push_back(error);}
            return {append(std::move(node)),keys,state};
        }
        require(false,"operator domain propagation");return {};
    }
public:
    DomainLowering(BoundOperatorGraph &graph,DomainNestedLowerer nested,ScopedDomainContext &context):bound_(graph),nested_(std::move(nested)),context_(context) {
        for(const auto &node:bound_.operators.nodes){original_.emplace(node.id,node);next_=std::max(next_,uint64_t(node.id)+1);for(const auto &f:node.schema)field_=std::max(field_,uint64_t(f.id)+1);}
    }
    Expression run(const BoundScalarSubquery &query,const Expression &marker,uint32_t &outer) {
        scope_=query.id;const auto kind=static_cast<uint32_t>(query.kind);const bool mark=kind>=2;const size_t start=mark?3:2;
        require(!query.parameters.empty() && marker->children.size()==query.parameters.size()+start,"capture arity");
        const auto outer_schema=at(outer).schema;std::vector<Expression> bindings;Expression binding_error=integer_expression(0);
        for(size_t i=0;i<query.parameters.size();++i){auto capture=lift_scoped_errors(marker->children[i+start]);bindings.push_back(capture.value);binding_error=first_scoped_error(binding_error,capture.error);}
        std::map<uint32_t,size_t> predicate_fields;
        if(mark){std::function<void(const Expression &)> collect=[&](const Expression &e){
            if(e->kind==ExpressionKind::Column){require(e->relation_id==0,"mark caller binding");
                if(!predicate_fields.count(e->column_id)){predicate_fields.emplace(e->column_id,bindings.size());bindings.push_back(e);}return;}
            for(const auto &child:e->children)collect(child);
        };collect(marker->children[2]);}
        // A descendant consuming an ancestor's CTE must retain the complete
        // defining domain identity, even captures absent from its SQL outputs.
        std::set<uint32_t> owners,seen;
        std::function<void(uint32_t)> find_owners=[&](uint32_t root){if(!seen.insert(root).second)return;
            auto shared=std::find_if(bound_.shared_scopes.begin(),bound_.shared_scopes.end(),[&](const auto &s){return s.root==root;});
            if(shared!=bound_.shared_scopes.end() && shared->scope!=scope_ && context_.scopes.count(shared->scope))owners.insert(shared->scope);
            for(auto child:original_.at(root).children)find_owners(child);
        };find_owners(query.root);
        for(const auto &f:outer_schema){auto lineage=context_.lineage.find(f.id);if(lineage==context_.lineage.end())continue;
            bool needed=false;for(auto owner:owners)needed|=lineage->second.count(owner)>0;if(!needed)continue;
            if(std::none_of(bindings.begin(),bindings.end(),[&](const auto &b){return b->kind==ExpressionKind::Column && b->relation_id==0 && b->column_id==f.id;}))bindings.push_back(col(f));
        }
        LocalPlanNode domain;domain.kind=LocalNodeKind::Aggregate;domain.children={outer};
        for(const auto &binding:bindings){const bool nullable=keys_.size()<query.parameters.size()?true:binding->nullable;auto key=field(binding->type,nullable);keys_.push_back(key);domain.schema.push_back(key);
            auto value=binding;if(nullable && !binding->nullable)value=case_expression({comparison_expression("=",integer_expression(0),integer_expression(1)),null_expression(binding->type),binding});domain.expressions.push_back(value);
            if(binding->kind==ExpressionKind::Column && context_.lineage.count(binding->column_id))context_.lineage[key.id]=context_.lineage.at(binding->column_id);
            context_.lineage[key.id][scope_]=keys_.size()-1;
        }
        domain_=append(std::move(domain));bound_.shared_roots.push_back(domain_);
        if(std::find(bound_.shared_roots.begin(),bound_.shared_roots.end(),outer)==bound_.shared_roots.end())bound_.shared_roots.push_back(outer);
        const auto previous=context_.scopes.find(scope_);std::optional<ScopedDomainScope> saved_scope;if(previous!=context_.scopes.end())saved_scope=previous->second;
        struct RestoreScope {ScopedDomainContext &context;uint32_t scope;std::optional<ScopedDomainScope> previous;
            ~RestoreScope(){if(previous)context.scopes[scope]=std::move(*previous);else context.scopes.erase(scope);}
        } restore{context_,scope_,saved_scope};
        context_.scopes[scope_]={domain_,keys_,[&](uint32_t root){return lower(root);},[&](const Relation &producer){return summarize_materialized(producer);}};
        auto result=lower(query.root);auto right=at(result.root).schema;
        if(kind==1 && result.error){
            LocalPlanNode rank;rank.kind=LocalNodeKind::WindowRowNumber;rank.children={result.root};rank.schema=right;for(const auto &key:result.keys)rank.expressions.push_back(col(key));
            auto ordinal=field({},false,"exists_row");rank.schema.push_back(ordinal);const auto ranked=append(std::move(rank));
            LocalPlanNode first;first.kind=LocalNodeKind::Filter;first.children={ranked};first.schema=at(ranked).schema;first.predicate=comparison_expression("=",col(ordinal),integer_expression(1));const auto selected=append(std::move(first));
            LocalPlanNode projection;projection.kind=LocalNodeKind::Project;projection.children={selected};projection.schema=right;for(const auto &f:right)projection.expressions.push_back(col(f));result.root=append(std::move(projection));
        }
        LocalPlanNode group;group.kind=LocalNodeKind::Aggregate;group.children={result.root};
        Schema grouped_keys;for(const auto &key:result.keys){auto output=field(key.type,key.nullable);grouped_keys.push_back(output);group.schema.push_back(output);group.expressions.push_back(col(key));}
        std::vector<ColumnField> outputs;
        if(mark){
            std::function<Expression(const Expression &)> predicate=[&](const Expression &e)->Expression{
                if(is_bound_marker(e) && e->name=="__cspark_bound_mark_output"){
                    const auto wanted=uint32_t(e->children[1]->integer);
                    auto found=std::find_if(right.begin(),right.end(),[&](const auto &f){return f.id==wanted;});require(found!=right.end(),"mark output binding");return col(*found);
                }
                if(e->kind==ExpressionKind::Column)return col(result.keys[predicate_fields.at(e->column_id)]);
                auto value=*e;value.children.clear();for(const auto &child:e->children)value.children.push_back(predicate(child));return std::make_shared<const BoundExpression>(std::move(value));
            };
            auto test=predicate(marker->children[2]);
            const auto one=integer_expression(1),zero=integer_expression(0);
            const auto wanted=kind==3?scalar_expression("not",{test}):test;
            auto matched=case_expression({wanted,one,zero}),unknown=case_expression({null_test_expression(test,false),one,zero});
            auto truth=field({},true,"mark_true"),nulls=field({},true,"mark_null");outputs={truth,nulls};
            group.schema.push_back(truth);group.schema.push_back(nulls);
            group.aggregates={{LocalAggregateKind::Sum,matched},{LocalAggregateKind::Sum,unknown}};
            // SUM(BIGINT) uses DECIMAL state in LocalPlan. COUNT(non-null)
            // instead counts the selected 1 and avoids widening the wire type.
            group.aggregates={{LocalAggregateKind::Count,case_expression({wanted,one,null_expression()})},
                {LocalAggregateKind::Count,case_expression({null_test_expression(test,false),one,null_expression()})}};
            group.schema[group.schema.size()-2].nullable=false;group.schema.back().nullable=false;
        }else if(kind==1){auto rows=field({},false,"rows");outputs={rows};group.schema.push_back(rows);group.aggregates={{LocalAggregateKind::CountStar,{}}};}
        else {auto value=field(right[0].type,true,"candidate"),rows=field({},false,"rows");outputs={value,rows};group.schema.push_back(value);group.schema.push_back(rows);group.aggregates={{LocalAggregateKind::Min,col(right[0])},{LocalAggregateKind::CountStar,{}}};}
        const auto input_error=aggregate_error(group,result.keys,result.error?col(*result.error):integer_expression(0));
        if(input_error)outputs.push_back(*input_error);
        const auto grouped=append(std::move(group));
        LocalPlanNode join;join.kind=LocalNodeKind::LeftJoin;join.children={outer,grouped};join.schema=outer_schema;
        for(const auto &f:outer_schema)join.expressions.push_back(col(f));std::vector<Expression> predicates;
        for(size_t i=0;i<bindings.size();++i)predicates.push_back(null_equal(bindings[i],col(grouped_keys[i],1)));
        join.predicate=conjunction(predicates);std::vector<ColumnField> attached;
        for(auto output:outputs){output.nullable=true;auto local=field(output.type,true,"subquery");attached.push_back(local);join.schema.push_back(local);join.expressions.push_back(col(output,1));}
        outer=append(std::move(join));context_.lookup_joins.insert(outer);
        std::function<Expression(const Expression &)> caller=[&](const Expression &e)->Expression {
            if(is_bound_marker(e) && e->name=="__cspark_bound_parameter"){const auto position=uint32_t(e->children[1]->integer);require(position>0 && position<=bindings.size(),"slice capture");return bindings[position-1];}
            auto value=*e;value.children.clear();for(const auto &child:e->children)value.children.push_back(caller(child));return std::make_shared<const BoundExpression>(std::move(value));
        };
        Expression slice_error=binding_error;for(const auto &error:slice_errors_)slice_error=first_scoped_error(slice_error,caller(error));
        for(const auto &barrier:barriers_){
            LocalPlanNode attach;attach.kind=LocalNodeKind::LeftJoin;attach.children={outer,barrier.summary.root};attach.schema=at(outer).schema;
            for(const auto &f:attach.schema)attach.expressions.push_back(col(f));std::vector<Expression> conditions;
            for(size_t i=0;i<barrier.summary.keys.size();++i){size_t position=bindings.size();
                for(size_t j=0;j<keys_.size();++j){const auto &lineage=context_.lineage.at(keys_[j].id);auto identity=lineage.find(barrier.owner);if(identity!=lineage.end() && identity->second==i){position=j;break;}}
                require(position<bindings.size(),"materialized owner identity");conditions.push_back(null_equal(bindings[position],col(barrier.summary.keys[i],1)));
            }
            attach.predicate=conjunction(conditions);auto state=*barrier.summary.error;state.nullable=true;auto output=field({},false,"materialized_error");attach.schema.push_back(output);attach.expressions.push_back(decode_error(state,1));outer=append(std::move(attach));context_.lookup_joins.insert(outer);
            slice_error=first_scoped_error(slice_error,case_expression({caller(barrier.demand),col(output),integer_expression(0)}));
        }
        if(kind==1 && input_error)slice_error=first_scoped_error(slice_error,decode_error(attached.back()));
        if(!error_free(slice_error) || input_error)bound_.operators.version=std::max<uint32_t>(bound_.operators.version,68);
        const auto guarded=[&](Expression value){return error_free(slice_error)?value:scalar_expression("__cspark_deferred_error",{value,slice_error});};
        if(kind==1)return guarded(comparison_expression(">",coalesce(col(attached[0]),integer_expression(0)),integer_expression(0)));
        if(mark){
            auto truth=comparison_expression(">",coalesce(col(attached[0]),integer_expression(0)),integer_expression(0));
            if(kind==4)return guarded(truth);
            auto unknown=comparison_expression(">",coalesce(col(attached[1]),integer_expression(0)),integer_expression(0));
            auto yes=comparison_expression("=",integer_expression(1),integer_expression(1));auto no=comparison_expression("=",integer_expression(0),integer_expression(1));
            return guarded(case_expression({truth,kind==3?no:yes,unknown,null_expression({TypeKind::Boolean}),kind==3?yes:no}));
        }
        auto count=coalesce(col(attached[1]),integer_expression(0));
        if(input_error){
            auto nested=decode_error(attached.back());auto error=first_scoped_error(slice_error,first_scoped_error(nested,case_expression({comparison_expression(">",count,integer_expression(1)),integer_expression(1),integer_expression(0)})));
            return scalar_expression("__cspark_deferred_error",{case_expression({comparison_expression(">",count,integer_expression(0)),col(attached[0]),null_expression(attached[0].type)}),error});
        }
        if(!error_free(slice_error))return scalar_expression("__cspark_deferred_error",{case_expression({comparison_expression(">",count,integer_expression(0)),col(attached[0]),null_expression(attached[0].type)}),first_scoped_error(slice_error,case_expression({comparison_expression(">",count,integer_expression(1)),integer_expression(1),integer_expression(0)}))});
        return scalar_expression("__cspark_scalar_value",{col(attached[0]),count});
    }
};
}
Expression lower_domain_subquery(BoundOperatorGraph &graph,const BoundScalarSubquery &query,
    const Expression &marker,uint32_t &outer,const DomainNestedLowerer &nested,ScopedDomainContext *context) {
    ScopedDomainContext local;return DomainLowering(graph,nested,context?*context:local).run(query,marker,outer);
}
}
