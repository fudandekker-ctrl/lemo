#include "fragment_internal.hpp"
#include <duckdb/main/connection.hpp>
#include <limits>
#include <iomanip>
#include <sstream>
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include "lemo/plan/native_aggregate.hpp"
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/logical_operator_visitor.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/planner/operator/logical_set_operation.hpp>
#include <duckdb/planner/expression/bound_window_expression.hpp>
#include <duckdb/function/aggregate_function.hpp>
#include <duckdb/function/window_function.hpp>
#include <map>
#include <mutex>
#include <set>
#include <stdexcept>
#include <functional>
namespace lemo {
namespace d = duckdb;
using namespace native_fragment_detail;
namespace native_fragment_detail {




// A distinct capability from ordinary row-local and legacy local-pipeline
// graphs. Only actual bound slot references provide lineage; equal schemas do
// not establish that a Project preserved a distribution key.

bool composition_graph(d::LogicalOperator &root) {
    using O=d::LogicalOperatorType;
    if(root.type==O::LOGICAL_UNION || root.type==O::LOGICAL_INTERSECT || root.type==O::LOGICAL_EXCEPT || root.type==O::LOGICAL_DISTINCT ||
        root.type==O::LOGICAL_MATERIALIZED_CTE || root.type==O::LOGICAL_CTE_REF)return true;
    for(auto &child:root.children)if(composition_graph(*child))return true;
    return false;
}
bool set_operations_graph(d::LogicalOperator &root) {
    if(root.type==d::LogicalOperatorType::LOGICAL_INTERSECT || root.type==d::LogicalOperatorType::LOGICAL_EXCEPT)return true;
    for(auto &child:root.children)if(set_operations_graph(*child))return true;
    return false;
}
bool window_graph(d::LogicalOperator &root) {
    if(root.type==d::LogicalOperatorType::LOGICAL_WINDOW)return true;
    for(auto &child:root.children)if(window_graph(*child))return true;
    return false;
}
bool any_join_graph(d::LogicalOperator &root) {
    if(root.type==d::LogicalOperatorType::LOGICAL_ANY_JOIN)return true;
    for(auto &child:root.children)if(any_join_graph(*child))return true;
    return false;
}
bool subqueries_graph(d::LogicalOperator &root) {
    using O=d::LogicalOperatorType;
    if(root.type==O::LOGICAL_DELIM_JOIN || root.type==O::LOGICAL_DELIM_GET)return true;
    if(root.type==O::LOGICAL_COMPARISON_JOIN) {
        const auto type=root.Cast<d::LogicalComparisonJoin>().join_type;
        if(type==d::JoinType::MARK || type==d::JoinType::SINGLE)return true;
    }
    bool found=false;
    d::LogicalOperatorVisitor::EnumerateExpressions(root,[&](d::unique_ptr<d::Expression> *expression) {
        d::ExpressionIterator::EnumerateExpression(*expression,[&](d::Expression &value) {
            require(value.GetExpressionClass()!=d::ExpressionClass::BOUND_SUBQUERY,"unlowered subquery cannot enter native Task");
            if(value.GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF)
                require(value.Cast<d::BoundColumnRefExpression>().Depth()==0,"unlowered correlated column cannot enter native Task");
            if(value.GetExpressionClass()==d::ExpressionClass::BOUND_AGGREGATE) {
                const auto &call=value.Cast<d::BoundAggregateExpression>();
                // Partial FIRST exports a typed aggregate state. Its state
                // and input domain are checked by the aggregate contract.
                if(call.Function().GetName().GetIdentifierName()=="first" &&
                    !(call.StateExportMode()==d::AggregateStateExportMode::STATE_EXPORT &&
                        call.GetReturnType().IsAggregateState())) {
                    require(call.GetChildren().size()==1 && call.GetReturnType()==call.GetChildren()[0]->GetReturnType() &&
                        !call.IsDistinct() && !call.GetFilter() && !call.GetOrderBys(),"native scalar FIRST signature");found=true;
                }
            }
            if(value.GetExpressionClass()==d::ExpressionClass::BOUND_FUNCTION) {
                const auto &call=value.Cast<d::BoundFunctionExpression>();
                if(call.Function().GetName().GetIdentifierName()=="error" && call.GetChildren().size()==1 &&
                    call.GetChildren()[0]->GetExpressionClass()==d::ExpressionClass::BOUND_CONSTANT) {
                    const auto &message=call.GetChildren()[0]->Cast<d::BoundConstantExpression>().GetValue();
                    // Existing kernels (e.g. RANGE) own their own bound guards.
                    // Classify only the pinned scalar-cardinality guard here.
                    if(message.type()!=d::LogicalType::VARCHAR || message.IsNull() ||
                        message.GetValue<d::string>().rfind("More than one row returned by a subquery",0)!=0)return;
                    require(message.GetValue<d::string>()==
                        "More than one row returned by a subquery used as an expression - scalar subqueries can only return a single row.\n\nUse \"SET scalar_subquery_error_on_multiple_rows=false\" to revert to previous behavior of returning a random row.","native scalar error identity");found=true;
                }
            }
        });
    });
    for(auto &child:root.children)found=subqueries_graph(*child)||found;
    return found;
}
bool values_graph(d::LogicalOperator &root, const d::LogicalOperator *collection_input) {
    // Only the exact, separately proved partition-input leaf has its own
    // capability. Other constant collections retain the complete VALUES domain.
    if (&root == collection_input) return false;
    if(root.type==d::LogicalOperatorType::LOGICAL_EXPRESSION_GET || root.type==d::LogicalOperatorType::LOGICAL_CHUNK_GET)return true;
    for(auto &child:root.children)if(values_graph(*child,collection_input))return true;
    return false;
}
bool window_ranges_graph(d::LogicalOperator &root) {
    if(root.type==d::LogicalOperatorType::LOGICAL_WINDOW)for(const auto &expression:root.expressions) {
        const auto &window=expression->Cast<d::BoundWindowExpression>();
        const auto bounded=[](d::WindowBoundary boundary) {
            return boundary==d::WindowBoundary::EXPR_PRECEDING_RANGE || boundary==d::WindowBoundary::EXPR_FOLLOWING_RANGE;
        };
        if(bounded(window.WindowStart()) || bounded(window.WindowEnd()))return true;
    }
    for(auto &child:root.children)if(window_ranges_graph(*child))return true;
    return false;
}
bool window_values_graph(d::LogicalOperator &root) {
    if(root.type==d::LogicalOperatorType::LOGICAL_WINDOW)for(const auto &expression:root.expressions) {
        const auto &window=expression->Cast<d::BoundWindowExpression>();
        const auto name=window.AggregateFunction()?window.AggregateFunction()->GetName().GetIdentifierName():
            window.WindowFunction()->GetName().GetIdentifierName();
        const auto public_name=name=="sum_no_overflow"?"sum":name=="rank_dense"?"dense_rank":
                name=="count" && window.GetChildren().empty()?"count_star":name;
        if(native_extended_window(public_name,bool(window.Filter())))return true;
    }
    for(auto &child:root.children)if(window_values_graph(*child))return true;
    return false;
}
bool window_frames_graph(d::LogicalOperator &root) {
    if(root.type==d::LogicalOperatorType::LOGICAL_WINDOW) {
        using B=d::WindowBoundary;
        for(const auto &expression:root.expressions) {
            const auto &window=expression->Cast<d::BoundWindowExpression>();
            const auto name=window.WindowFunction()?window.WindowFunction()->GetName().GetIdentifierName():std::string();
            if(window.WindowStart()==B::EXPR_PRECEDING_RANGE || window.WindowStart()==B::EXPR_FOLLOWING_RANGE ||
                window.WindowEnd()==B::EXPR_PRECEDING_RANGE || window.WindowEnd()==B::EXPR_FOLLOWING_RANGE)return true;
            if(name=="percent_rank" || name=="cume_dist" || window.WindowExclude()!=d::WindowExcludeMode::NO_OTHER)return true;
            // Original Task14 ranking already admitted arbitrary frame units:
            // without argument ordering the kernels consume partition/peer bounds,
            // not the user frame. DuckDB SQL binding may retain default RANGE.
            if(name=="row_number" || name=="rank" || name=="dense_rank" || name=="rank_dense")continue;
            const bool old_complete=window.OrderBy().empty() && !window.StartExpr() && !window.EndExpr() &&
                window.WindowStart()==B::UNBOUNDED_PRECEDING && window.WindowEnd()==B::CURRENT_ROW_RANGE;
            const auto extended=[](B boundary) {
                return boundary==B::CURRENT_ROW_RANGE || boundary==B::EXPR_PRECEDING_RANGE || boundary==B::EXPR_FOLLOWING_RANGE ||
                    boundary==B::CURRENT_ROW_GROUPS || boundary==B::EXPR_PRECEDING_GROUPS || boundary==B::EXPR_FOLLOWING_GROUPS;
            };
            if(!old_complete && (extended(window.WindowStart()) || extended(window.WindowEnd())))return true;
        }
    }
    for(auto &child:root.children)if(window_frames_graph(*child))return true;
    return false;
}
bool union_local(d::LogicalOperator &op, std::set<uint32_t> &ports, bool &has_union) {
    using K = d::LogicalOperatorType;
    if (op.HasSideEffects() || op.HasVolatileExpressions()) return false;
    if (op.type == K::LOGICAL_GET) {
        auto &get = op.Cast<d::LogicalGet>();
        return get.children.empty() && get.bind_data && get.function.bind == bind_source &&
            ports.insert(get.bind_data->Cast<SourceData>().source.port).second;
    }
    if (op.type == K::LOGICAL_UNION) {
        if (!op.Cast<d::LogicalSetOperation>().setop_all || op.children.size() < 2) return false;
        has_union = true;
        for (auto &child : op.children) if (!union_local(*child, ports, has_union)) return false;
        return true;
    }
    return (op.type == K::LOGICAL_PROJECTION || op.type == K::LOGICAL_FILTER) &&
        op.children.size() == 1 && union_local(*op.children[0], ports, has_union);
}


struct GroupedUnionStep {
    d::LogicalOperatorType kind;
    std::vector<size_t> slots;
    std::vector<d::LogicalType> types;
    d::vector<d::unique_ptr<d::Expression>> expressions;
    bool same(const GroupedUnionStep &other) const {
        if (kind != other.kind || slots != other.slots || !same_types(types, other.types) || expressions.size() != other.expressions.size()) return false;
        for (size_t i=0;i<expressions.size();++i) if (!expressions[i]->Equals(*other.expressions[i])) return false;
        return true;
    }
};
using GroupedUnionRecipe = std::vector<std::shared_ptr<GroupedUnionStep>>;
struct GroupedUnionProof {
    struct Leaf {uint32_t port;GroupedUnionRecipe recipe;};
    size_t nodes=0, expressions=0;
    std::optional<NativeFragmentSource> source;
    bool normalize(d::Expression &expression, const d::vector<d::ColumnBinding> &bindings, unsigned depth=0) {
        if (depth>=64 || ++expressions>10000 || expression.IsVolatile() || !expression.IsConsistent() || expression.CanThrow() ||
            expression.HasSubquery() || expression.HasParameter() || expression.IsAggregate() || expression.IsWindow() ||
            expression.GetExpressionClass()==d::ExpressionClass::BOUND_REF) return false;
        if (expression.GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF) {
            auto &column=expression.Cast<d::BoundColumnRefExpression>();
            const auto found=std::find(bindings.begin(),bindings.end(),column.Binding());
            if(column.Depth() || found==bindings.end())return false;
            column.BindingMutable()=d::ColumnBinding(d::TableIndex(0),d::ProjectionIndex(found-bindings.begin()));
        }
        bool valid=true;
        d::ExpressionIterator::EnumerateChildren(expression,[&](d::Expression &child){valid=normalize(child,bindings,depth+1)&&valid;});
        return valid;
    }
    bool visit(d::LogicalOperator &op, std::vector<Leaf> &leaves, unsigned depth=0) {
        using K=d::LogicalOperatorType;
        if(depth>=256 || ++nodes>10000 || op.HasSideEffects() || op.HasVolatileExpressions())return false;
        auto step=std::make_shared<GroupedUnionStep>();step->kind=op.type;
        step->types.assign(op.types.begin(),op.types.end());
        if(op.type==K::LOGICAL_GET) {
            auto &get=op.Cast<d::LogicalGet>();
            if(!get.children.empty() || !get.bind_data || get.function.bind!=bind_source)return false;
            const auto &actual=get.bind_data->Cast<SourceData>().source;
            if(source && (source->names!=actual.names || !same_types(source->types,actual.types)))return false;
            source=actual;
            for(const auto &binding:get.GetColumnBindings()) {
                const auto index=binding.column_index.GetIndex();
                if(index>=get.GetColumnIds().size())return false;
                const auto &column=get.GetColumnIds()[index];
                if(!column.HasPrimaryIndex() || column.IsVirtualColumn() || column.HasChildren())return false;
                step->slots.push_back(column.GetPrimaryIndex());
            }
            leaves.push_back({actual.port,{step}});return leaves.size()<=128;
        }
        if(op.type==K::LOGICAL_UNION) {
            if(!op.Cast<d::LogicalSetOperation>().setop_all || op.children.size()<2)return false;
            for(auto &child:op.children)if(!visit(*child,leaves,depth+1))return false;
            return true;
        }
        if((op.type!=K::LOGICAL_PROJECTION && op.type!=K::LOGICAL_FILTER) || op.children.size()!=1)return false;
        const auto bindings=op.children[0]->GetColumnBindings();
        for(const auto &expression:op.expressions) {
            auto copy=expression->Copy();if(!normalize(*copy,bindings))return false;step->expressions.push_back(std::move(copy));
        }
        if(op.type==K::LOGICAL_FILTER)for(const auto &binding:op.GetColumnBindings()) {
            const auto found=std::find(bindings.begin(),bindings.end(),binding);
            if(found==bindings.end())return false;step->slots.push_back(found-bindings.begin());
        }
        const auto first=leaves.size();if(!visit(*op.children[0],leaves,depth+1))return false;
        for(size_t i=first;i<leaves.size();++i)leaves[i].recipe.push_back(step);
        return true;
    }
    bool prove(d::LogicalOperator &root) {
        std::vector<Leaf> leaves;if(!visit(root,leaves))return false;
        std::map<uint32_t,std::vector<GroupedUnionRecipe>> recipes;
        for(auto &leaf:leaves)recipes[leaf.port].push_back(std::move(leaf.recipe));
        if(recipes.size()<2 || recipes.begin()->second.size()<2)return false;
        const auto same=[](const auto &a,const auto &b) {
            if(a.size()!=b.size())return false;
            for(size_t i=0;i<a.size();++i)if(!a[i]->same(*b[i]))return false;
            return true;
        };
        const auto &expected=recipes.begin()->second;
        for(const auto &entry:recipes) {
            if(entry.second.size()!=expected.size())return false;
            std::vector<bool> used(expected.size());
            for(const auto &recipe:entry.second) {
                size_t index=0;while(index<expected.size() && (used[index] || !same(recipe,expected[index])))++index;
                if(index==expected.size())return false;used[index]=true;
            }
        }
        return true;
    }
};
bool hash_window_order_wrapper(d::LogicalOperator &);



// A Window's native body may restore the complete physical child order above
// the actual Window. Sorting that body does not create another input domain.
// Keep this qualification local to Window: an arbitrary Order is neither a
// row-local source nor a hash proof for any other operator family.


// Explicit SMJ qualification. This proves a partition-local graph, not a
// DuckDB algorithm choice. Default Hash Join qualification stays conservative.


// A logical aggregate owns complete groups even if its result is a state.
// Only an explicitly selected distributed Partial phase may relax that domain.


// Spark narrow iterator composition: one partition-local spine, each Join's
// other side a complete broadcast input. Verify the actual native tree, not a label.

// A closed scalar failure guard is intentionally volatile in DuckDB to stop
// folding. It has no observable effect on successful rows. Verify the actual
// pinned builtin overload definition and exact native message; arbitrary error/volatile
// functions cannot borrow this exception.
bool scalar_cardinality_guard(d::ClientContext &context, const d::BoundFunctionExpression &call,
                              d::shared_ptr<const d::ScalarFunction> &builtin) {
    if(call.Function().GetName().GetIdentifierName()!="error" || call.GetChildren().size()!=1 ||
        call.GetChildren()[0]->GetExpressionClass()!=d::ExpressionClass::BOUND_CONSTANT)return false;
    const auto &message=call.GetChildren()[0]->Cast<d::BoundConstantExpression>().GetValue();
    if(message.type()!=d::LogicalType::VARCHAR || message.IsNull() || message.GetValue<d::string>()!=
        "More than one row returned by a subquery used as an expression - scalar subqueries can only return a single row.\n\nUse \"SET scalar_subquery_error_on_multiple_rows=false\" to revert to previous behavior of returning a random row.")return false;
    if (!builtin) {
        auto &entry = d::Catalog::GetEntry<d::ScalarFunctionCatalogEntry>(context, "system", "main", "error");
        builtin = entry.functions.GetFunctionByArguments(context, {d::LogicalType::VARCHAR});
    }
    return call.Function().GetDefinition() == builtin;
}
bool repeatable_subquery(d::ClientContext &context, d::LogicalOperator &root) {
    d::shared_ptr<const d::ScalarFunction> error_builtin;
    bool safe=true;
    const auto expression=[&](const auto &self,const d::Expression &value)->void {
        if(value.GetExpressionClass()==d::ExpressionClass::BOUND_FUNCTION) {
            const auto &call=value.Cast<d::BoundFunctionExpression>();
            if(call.Function().GetStability()!=d::FunctionStability::CONSISTENT && !scalar_cardinality_guard(context, call, error_builtin))safe=false;
        }
        if(value.GetExpressionClass()==d::ExpressionClass::BOUND_SUBQUERY ||
            (value.GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF && value.Cast<d::BoundColumnRefExpression>().Depth()))safe=false;
        d::ExpressionIterator::EnumerateChildren(value,[&](const d::Expression &child){self(self,child);});
    };
    const auto visit=[&](const auto &self,d::LogicalOperator &op)->void {
        if(op.type==d::LogicalOperatorType::LOGICAL_GET && op.HasSideEffects())safe=false;
        d::LogicalOperatorVisitor::EnumerateExpressions(op,[&](d::unique_ptr<d::Expression> *value){expression(expression,**value);});
        for(auto &child:op.children)self(self,*child);
    };
    visit(visit,root);return safe;
}
std::optional<std::vector<uint32_t>> subquery_probe_path(d::ClientContext &context, d::LogicalOperator &root) {
    if(!repeatable_subquery(context, root))return {};
    auto *op=&root;std::vector<uint32_t> path;
    while((op->type==d::LogicalOperatorType::LOGICAL_PROJECTION || op->type==d::LogicalOperatorType::LOGICAL_FILTER) && op->children.size()==1) {
        path.push_back(0);op=op->children[0].get();
    }
    if(op->children.size()!=2)return {};
    if(op->type==d::LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {path.push_back(0);return path;}
    if(op->type!=d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN && op->type!=d::LogicalOperatorType::LOGICAL_DELIM_JOIN &&
        op->type!=d::LogicalOperatorType::LOGICAL_ANY_JOIN)return {};
    const auto &join=static_cast<const d::LogicalJoin &>(*op);
    const bool flipped=op->type==d::LogicalOperatorType::LOGICAL_DELIM_JOIN && op->Cast<d::LogicalComparisonJoin>().delim_flipped;
    const auto type=join.join_type;
    const bool preserves=flipped ? (type==d::JoinType::INNER || type==d::JoinType::RIGHT || type==d::JoinType::RIGHT_SEMI || type==d::JoinType::RIGHT_ANTI) :
        (type==d::JoinType::INNER || type==d::JoinType::LEFT || type==d::JoinType::SEMI || type==d::JoinType::ANTI || type==d::JoinType::MARK || type==d::JoinType::SINGLE);
    if(!preserves)return {};
    path.push_back(flipped?1:0);return path;
}
















void sampled_range_same_tree(d::LogicalOperator &,d::LogicalOperator &);






}
bool native_subquery_graph(d::LogicalOperator &root) {return subqueries_graph(root);}

bool native_subquery_repeatable(d::ClientContext &context, d::LogicalOperator &root) {
    bool result = false;
    context.RunFunctionInTransaction([&] { result = repeatable_subquery(context, root); });
    return result;
}

std::optional<std::vector<uint32_t>> native_subquery_probe_path(d::ClientContext &context, d::LogicalOperator &root) {
    std::optional<std::vector<uint32_t>> result;
    context.RunFunctionInTransaction([&] { result = subquery_probe_path(context, root); });
    return result;
}

bool native_generator_graph(d::LogicalOperator &root) {return generators_graph(root);}

bool native_grouped_union_graph(d::LogicalOperator &root) {return GroupedUnionProof{}.prove(root);}

bool native_generator_output_nonnull(d::LogicalOperator &root, size_t ordinal) {
    if (root.type != d::LogicalOperatorType::LOGICAL_GET) return false;
    const auto &get = root.Cast<d::LogicalGet>();
    if (!validate_if_integer_series(get)) return false;
    const auto bindings = root.GetColumnBindings();
    // Generated columns use this Get's binding; projected seed columns retain
    // their child binding and cannot borrow the sequence's non-NULL guarantee.
    return ordinal < bindings.size() && bindings[ordinal].table_index == get.table_index &&
        root.types.at(ordinal) == d::LogicalType::BIGINT;
}


} // namespace lemo
