#include "physical_session_internal.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/connection.hpp>
#include "cte_scopes.hpp"
#include <duckdb/parser/parser.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/expression/bound_window_expression.hpp>
#include <duckdb/function/window_function.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/planner/operator/logical_any_join.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <algorithm>
#include <atomic>
#include <limits>
#include <mutex>
#include <set>
namespace lemo {
using namespace native_physical;
using namespace native_session_detail;
d::TableIndex NativePlanningSession::Impl::rewrite_table_index(d::LogicalOperator &root) {
    d::idx_t next=0;
    std::function<void(d::LogicalOperator &)> scan=[&](d::LogicalOperator &op) {
        for(auto table:op.GetTableIndex())next=std::max(next,table.index+1);
        for(auto &child:op.children)scan(*child);
    };scan(root);return d::TableIndex(next);
}

NativeLogicalPlan NativePlanningSession::Impl::bind_rewrite_query(const std::string &sql) {
    d::Parser parser(*connection->context); parser.ParseQuery(sql);
    require(parser.statements.size()==1,"native rewrite must contain one statement");
    NativeLogicalPlan result;
    connection->context->RunFunctionInTransaction([&] {
        auto binder=d::Binder::CreateBinder(*connection->context);
        auto bound=binder->Bind(*parser.statements[0]);
        result.root=std::move(bound.plan);result.root->ResolveOperatorTypes();
        result.types=result.root->types;result.names=std::move(bound.names);
    });
    return result;
}

std::string NativePlanningSession::Impl::rewrite_scan(const NativeRegionInput &input,const char *alias) {
    return "(SELECT * FROM "+native_source_function(input.proxy.port)+"()) "+alias;
}

std::string NativePlanningSession::Impl::rewrite_field(const NativeRegionInput &input,size_t column,const char *alias) {
    return std::string(alias)+"."+sql_identifier(input.proxy.names.at(column));
}

p::OutputRef NativePlanningSession::Impl::build_rewrite(NativeLogicalPlan body,const std::vector<NativeRegionInput> &inputs,
        p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path) {
    struct Scope {
        std::map<uint32_t,NativeRegionInput> &map;std::vector<uint32_t> ports;
        ~Scope(){for(auto port:ports)map.erase(port);}
    } scope{rewrite_inputs,{}};
    for(const auto &input:inputs) {
        require(rewrite_inputs.emplace(input.proxy.port,input).second,"native rewrite source already active");
        scope.ports.push_back(input.proxy.port);
    }
    return build(*body.root,draft,path);
}

p::OutputRef NativePlanningSession::Impl::build_rewrite_query(const std::string &sql,const std::vector<NativeRegionInput> &inputs,
        p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path) {
    return build_rewrite(bind_rewrite_query(sql),inputs,draft,path);
}

p::OutputRef NativePlanningSession::Impl::rewritten_source(d::LogicalOperator &op,const NativeRegionInput &input,
        p::DraftPhysicalPlan &draft) {
    auto &get=op.Cast<d::LogicalGet>();
    require(get.children.empty() && !get.dynamic_filters && !get.table_filters.HasFilters(),"native rewrite source pushdown");
    const auto sources=native_fragment_sources(get);
    require(sources.size()==1 && sources[0].identity==input.proxy.identity && sources[0].types==input.proxy.types,
        "native rewrite source identity/types differ");
    std::vector<size_t> slots;
    const auto append=[&](size_t index){const auto &column=get.GetColumnIds().at(index);
        require(column.HasPrimaryIndex() && !column.IsVirtualColumn() && !column.HasChildren(),"native rewrite source column");
        slots.push_back(column.GetPrimaryIndex());};
    if(get.projection_ids.empty())for(size_t i=0;i<get.GetColumnIds().size();++i)append(i);
    else for(auto projection:get.projection_ids)append(projection.GetIndex());
    const auto columns=draft.plan().output(input.producer).columns;
    require(slots.size()==op.types.size(),"native rewrite visible source width");
    bool identity=slots.size()==columns.size();
    for(size_t i=0;i<slots.size();++i) {
        require(slots[i]<columns.size() && op.types[i]==input.proxy.types.at(slots[i]),"native rewrite source slot/type");
        identity &= slots[i]==i;
    }
    if(identity)return input.producer;
    auto source=range_input(0,input.producer,draft);
    std::string select="SELECT ";p::Columns selected;
    for(size_t i=0;i<slots.size();++i) {
        if(i)select+=',';select+=rewrite_field(source,slots[i],"d");selected.push_back(columns[slots[i]]);
    }
    auto body=bind_rewrite_query(select+" FROM "+rewrite_scan(source,"d"));
    auto description=range_description({input.producer},std::move(selected),draft,true);
    description.inputs[0].domain=p::ConsumptionDomain::PerPartition;
    remember_range(description,std::move(body),{source},op.GetColumnBindings());
    p::LocalRegionSpec spec;spec.steps={{p::LocalStepKind::Project,description.regions[0]}};
    const p::OutputRef result{description.id,0};auto node=std::make_unique<p::PartitionLocalNode>(description,std::move(spec));
    freeze_computation(*node);draft.add_node(std::move(node));return result;
}

p::OutputRef NativePlanningSession::Impl::rewrite_row_numbers(p::OutputRef data,const p::SortKeys &order,bool owners,
        p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path) {
    const auto width=draft.plan().output(data).columns.size();
    auto input=range_input(0,data,draft);
    const auto numbered=build_rewrite_query("SELECT d.*,row_number() OVER () AS __rewrite_identity FROM "+rewrite_scan(input,"d"),{input},draft,path);
    p::OutputRef sorted=numbered;
    if(!order.empty()) {
        auto source=range_input(0,numbered,draft);std::string key="create_sort_key(";
        for(const auto &field:order)key+=rewrite_field(source,field.value.ordinal,"d")+",'"+
            (field.descending?"DESC":"ASC")+(field.nulls_first?" NULLS FIRST":" NULLS LAST")+"',";
        key+=rewrite_field(source,width,"d")+",'ASC NULLS LAST')";
        sorted=build_rewrite_query("SELECT d.*,"+key+" AS __rewrite_sort_key FROM "+rewrite_scan(source,"d"),{source},draft,path);
    }
    auto source=range_input(0,sorted,draft);
    std::string select="SELECT ";for(size_t i=0;i<width;++i){if(i)select+=',';select+=rewrite_field(source,i,"d");}
    std::string ordering=order.empty()?"":"ORDER BY "+rewrite_field(source,width+1,"d")+" ASC NULLS LAST";
    select+=",row_number() OVER ("+ordering+") AS __rewrite_row";
    if(owners) select+=",ntile("+std::to_string(buckets)+") OVER ("+ordering+") AS __rewrite_owner";
    auto body=bind_rewrite_query(select+" FROM "+rewrite_scan(source,"d"));
    // The fixed NTILE argument is generated here, never evaluated from user SQL.
    connection->context->RunFunctionInTransaction([&] {
        std::function<void(d::LogicalOperator &)> constants=[&](d::LogicalOperator &node) {
            for(auto &e:node.expressions)if(e->GetExpressionClass()==d::ExpressionClass::BOUND_WINDOW) {
                auto &w=e->Cast<d::BoundWindowExpression>();
                if(w.WindowFunction() && w.WindowFunction()->window_enum==d::ExpressionType::WINDOW_NTILE)
                    w.GetChildrenMutable()[0]=d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(buckets));
            }
            for(auto &child:node.children)constants(*child);
        };constants(*body.root);
    });
    return build_rewrite(std::move(body),{source},draft,path);
}

p::OutputRef NativePlanningSession::Impl::rewrite_peer_numbers(p::OutputRef data,const p::SortKeys &order,
        p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path) {
    auto input=range_input(0,data,draft);std::string ordering;
    for(const auto &key:order){if(!ordering.empty())ordering+=',';
        ordering+=rewrite_field(input,key.value.ordinal,"d")+(key.descending?" DESC":" ASC")+
            (key.nulls_first?" NULLS FIRST":" NULLS LAST");}
    const auto grouped=build_rewrite_query("SELECT d.*,dense_rank() OVER ("+(ordering.empty()?"":"ORDER BY "+ordering)+
        ") AS peer FROM "+rewrite_scan(input,"d"),{input},draft,path);
    const auto m=draft.plan().output(data).columns.size();
    auto source=range_input(0,grouped,draft);
    const auto total=build_rewrite_query("SELECT max("+rewrite_field(source,m,"d")+") AS peers FROM "+rewrite_scan(source,"d"),{source},draft,path);
    auto summary=range_input(1,total,draft);
    // Logical owner boundaries are in peer-group space. All equal tuples stay
    // together, including NULLs; no task-local numbering or hash bucket ID is
    // treated as a globally ordered group identity.
    return build_rewrite_query("SELECT d.*,CAST(((CAST("+rewrite_field(source,m,"d")+" AS HUGEINT)-1)*"+
        std::to_string(buckets)+")//"+rewrite_field(summary,0,"s")+"+1 AS BIGINT) AS owner FROM "+
        rewrite_scan(source,"d")+" CROSS JOIN "+rewrite_scan(summary,"s"),{source,summary},draft,path);
}

p::OutputRef NativePlanningSession::Impl::append_rewrite_values(p::OutputRef data,const d::vector<d::ColumnBinding> &original,
        d::vector<d::unique_ptr<d::Expression>> expressions,p::DraftPhysicalPlan &draft,
        const std::vector<uint32_t> &path) {
    auto input=range_input(0,data,draft);
    auto body=bind_rewrite_query("SELECT * FROM "+rewrite_scan(input,"d"));
    connection->context->RunFunctionInTransaction([&] {
        const auto bindings=body.root->GetColumnBindings();
        auto projection=d::make_uniq<d::LogicalProjection>(rewrite_table_index(*body.root),std::move(expressions));
        require(original.size() <= bindings.size(), "rewritten expression input omits original slots");
        d::column_binding_map_t<d::ColumnBinding> replacements;
        for(size_t i=0;i<original.size();++i)replacements.emplace(original[i],bindings[i]);
        remap_expression_bindings_once(*projection,replacements);
        d::vector<d::unique_ptr<d::Expression>> fields;
        for(size_t i=0;i<bindings.size();++i)fields.push_back(d::make_uniq<d::BoundColumnRefExpression>(body.root->types[i],bindings[i]));
        for(auto &expression:projection->expressions)fields.push_back(std::move(expression));
        projection->expressions=std::move(fields);projection->children.push_back(std::move(body.root));
        projection->ResolveOperatorTypes();body.root=std::move(projection);
    });
    return build_rewrite(std::move(body),{input},draft,path);
}

bool NativePlanningSession::Impl::full_join_predicate_can_partition(d::LogicalOperator &op) {
    if (op.HasSideEffects() || op.HasVolatileExpressions()) return false;
    const auto safe = [](const d::Expression &value) {
        return !value.CanThrow() && value.IsConsistent() && !value.HasSubquery();
    };
    if (op.type == d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
        const auto &conditions = op.Cast<d::LogicalComparisonJoin>().conditions;
        return !conditions.empty() && std::all_of(conditions.begin(), conditions.end(), [&](const auto &condition) {
            if (!condition.IsComparison()) return safe(condition.GetJoinExpression());
            return safe(condition.GetLHS()) && safe(condition.GetRHS());
        });
    }
    return safe(*op.Cast<d::LogicalAnyJoin>().condition);
}

p::OutputRef NativePlanningSession::Impl::partitioned_full_join(d::LogicalOperator &op,const std::vector<p::OutputRef> &parents,
        p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path) {
    require(op.children.size()==2 && parents.size()==2, "Full Join requires exactly two inputs");
    // The LEFT/reverse-ANTI path can activate a fallible comparison
    // when the other side is empty.
    if (!full_join_predicate_can_partition(op))
        unavailable("FULL JOIN has no safe distributed plan: no usable Hash key and predicate safety is unproven");
    auto right=range_input(0,parents[1],draft);
    const auto right_width=op.children[1]->types.size();
    const auto numbered=build_rewrite_query("SELECT d.*,row_number() OVER () AS __full_row FROM "+
        rewrite_scan(right,"d"),{right},draft,path);
    const auto branch=[&](bool metadata) {
        auto left_input=range_input(0,parents[0],draft),right_input=range_input(1,numbered,draft);
        auto body=bind_rewrite_query("SELECT * FROM "+rewrite_scan(left_input,"l")+" CROSS JOIN "+rewrite_scan(right_input,"r"));
        connection->context->RunFunctionInTransaction([&] {
            d::LogicalOperator *cross=nullptr;
            std::function<void(d::LogicalOperator &)> find=[&](d::LogicalOperator &node) {
                if(node.type==d::LogicalOperatorType::LOGICAL_CROSS_PRODUCT)cross=&node;
                for(auto &child:node.children)find(*child);
            };find(*body.root);
            require(cross && cross->children.size()==2,"Full Join rewrite lost fixed inputs");
            auto join=op.Copy(*connection->context);
            d::column_binding_map_t<d::ColumnBinding> replacements;
            for(size_t side=0;side<2;++side) {
                const auto before=op.children[side]->GetColumnBindings();
                const auto after=cross->children[side]->GetColumnBindings();
                require(after.size()==before.size()+(side==1?1:0),"Full Join identity input width differs");
                for(size_t i=0;i<before.size();++i)replacements.emplace(before[i],after[i]);
                join->children[side]=std::move(cross->children[side]);
            }
            remap_expression_bindings_once(*join,replacements);
            auto &logical=op.type==d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN?
                static_cast<d::LogicalJoin &>(join->Cast<d::LogicalComparisonJoin>()):
                static_cast<d::LogicalJoin &>(join->Cast<d::LogicalAnyJoin>());
            logical.join_type=d::JoinType::LEFT;
            logical.left_projection_map.clear();logical.right_projection_map.clear();
            join->ResolveOperatorTypes();
            const auto left_bindings=join->children[0]->GetColumnBindings(),right_bindings=join->children[1]->GetColumnBindings();
            const auto old_left=op.children[0]->GetColumnBindings(),old_right=op.children[1]->GetColumnBindings();
            d::vector<d::unique_ptr<d::Expression>> fields;
            for(size_t i=0;!metadata && i<op.GetColumnBindings().size();++i) {
                const auto binding=op.GetColumnBindings()[i];
                auto found=std::find(old_left.begin(),old_left.end(),binding);
                const auto mapped=found!=old_left.end()?left_bindings[found-old_left.begin()]:
                    right_bindings.at(std::find(old_right.begin(),old_right.end(),binding)-old_right.begin());
                fields.push_back(d::make_uniq<d::BoundColumnRefExpression>(op.types[i],mapped));
            }
            if(metadata)fields.push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,right_bindings.at(right_width)));
            auto projection=d::make_uniq<d::LogicalProjection>(rewrite_table_index(*join),std::move(fields));
            projection->children.push_back(std::move(join));projection->ResolveOperatorTypes();body.root=std::move(projection);
        });
        return build_rewrite(std::move(body),{left_input,right_input},draft,path);
    };
    const auto joined=branch(false),matches=branch(true);
    const auto width=op.types.size();auto joined_input=range_input(0,matches,draft);
    const auto rid=rewrite_field(joined_input,0,"d");
    const auto matched=build_rewrite_query("SELECT DISTINCT "+rid+" AS rid FROM "+rewrite_scan(joined_input,"d")+
        " WHERE "+rid+" IS NOT NULL",{joined_input},draft,path);
    auto business=range_input(0,joined,draft),build=range_input(1,numbered,draft),marks=range_input(2,matched,draft);
    std::string main="SELECT ",unmatched="SELECT ";
    const auto right_bindings=op.children[1]->GetColumnBindings();
    const auto outputs=op.GetColumnBindings();
    for(size_t i=0;i<width;++i) {
        if(i){main+=',';unmatched+=',';}
        main+=rewrite_field(business,i,"d");
        const auto found=std::find(right_bindings.begin(),right_bindings.end(),outputs[i]);
        // UNION resolves typed NULLs against the already bound business output.
        unmatched+=found==right_bindings.end()?"NULL":rewrite_field(build,found-right_bindings.begin(),"r");
    }
    const auto result=build_rewrite_query(main+" FROM "+rewrite_scan(business,"d")+" UNION ALL "+unmatched+
        " FROM "+rewrite_scan(build,"r")+" ANTI JOIN "+rewrite_scan(marks,"m")+" ON "+
        rewrite_field(build,right_width,"r")+"="+rewrite_field(marks,0,"m"),{business,build,marks},draft,path);
    return result;
}
} // namespace lemo
