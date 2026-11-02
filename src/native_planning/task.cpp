#include "cspark/native_planning/task.hpp"
#include "cspark/duckdb/types.hpp"
#include <duckdb/main/relation.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/optimizer/column_binding_replacer.hpp>
#include <duckdb/parser/query_node/select_node.hpp>
#include <duckdb/parser/expression/constant_expression.hpp>
#include <duckdb/parser/tableref/emptytableref.hpp>
#include <duckdb/planner/operator/logical_extension_operator.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/execution/column_binding_resolver.hpp>
#include <duckdb/execution/physical_plan_generator.hpp>
#include <stdexcept>
#include <algorithm>

namespace cspark {
namespace {
namespace d = duckdb;
// A distributed Map has already selected its Join associations. Expose its
// inputs and expressions to local optimization, but lower the selected Join
// directly through DuckDB's physical planner, just as Spark's pipeline collapse
// consumes physical Joins rather than reopening their relational Join graph.
// This adapter is connection-local and is never part of the serialized plan.
class LogicalMapJoin : public d::LogicalExtensionOperator {
public:
    LogicalMapJoin(d::unique_ptr<d::LogicalOperator> op, d::TableIndex output_index)
        : output_index_(output_index), join_(d::unique_ptr_cast<d::LogicalOperator, d::LogicalComparisonJoin>(std::move(op))) {
        types = join_->types;
        children = std::move(join_->children);
        for (auto &condition : join_->conditions) {
            if (condition.IsComparison()) {
                expressions.push_back(std::move(condition.LeftReference()));
                expressions.push_back(std::move(condition.RightReference()));
            } else expressions.push_back(std::move(condition.JoinExpressionReference()));
        }
        // The selected Join owns positional output projection maps. Declare
        // its complete child layouts as dependencies so generic column pruning
        // cannot renumber a hidden map. These references are not evaluated.
        for (const auto &child : children) {
            const auto bindings = child->GetColumnBindings();
            for (size_t index = 0; index < bindings.size(); ++index)
                expressions.push_back(d::make_uniq<d::BoundColumnRefExpression>(child->types[index], bindings[index]));
        }
        estimated_cardinality = join_->estimated_cardinality;
        has_estimated_cardinality = join_->has_estimated_cardinality;
    }
    d::string GetExtensionName() const override { return "cspark_map_join"; }
    bool SupportSerialization() const override { return false; }
    d::vector<d::ColumnBinding> GetColumnBindings() override {
        d::vector<d::ColumnBinding> bindings;
        for (auto index : d::ProjectionIndex::GetIndexes(types.size())) bindings.emplace_back(output_index_, index);
        return bindings;
    }
    d::vector<d::TableIndex> GetTableIndex() const override { return {output_index_}; }
    void ResolveColumnBindings(d::ColumnBindingResolver &resolver, d::vector<d::ColumnBinding> &bindings) override {
        JoinAccess access(*this);
        resolver.VisitOperator(*join_);
        bindings = GetColumnBindings();
    }
    d::PhysicalOperator &CreatePlan(d::ClientContext &, d::PhysicalPlanGenerator &planner) override {
        JoinAccess access(*this);
        join_->estimated_cardinality = estimated_cardinality;
        join_->has_estimated_cardinality = has_estimated_cardinality;
        return planner.CreatePlan(static_cast<d::LogicalOperator &>(*join_));
    }
protected:
    void ResolveTypes() override {
        JoinAccess access(*this);
        join_->ResolveOperatorTypes();
        types = join_->types;
    }
private:
    // DuckDB's Join resolver handles comparison sides separately and residuals
    // against both inputs. Reuse it, including projection maps and Join types.
    // Swapping back also retains expressions rewritten by the local optimizer.
    class JoinAccess {
    public:
        explicit JoinAccess(LogicalMapJoin &owner) : owner_(owner) { swap(); }
        ~JoinAccess() { swap(); }
    private:
        void swap() {
            owner_.children.swap(owner_.join_->children);
            size_t index = 0;
            for (auto &condition : owner_.join_->conditions) {
                if (condition.IsComparison()) {
                    owner_.expressions[index++].swap(condition.LeftReference());
                    owner_.expressions[index++].swap(condition.RightReference());
                } else owner_.expressions[index++].swap(condition.JoinExpressionReference());
            }
        }
        LogicalMapJoin &owner_;
    };
    // Statistics propagation treats extensions as opaque and otherwise leaves
    // child statistics in its map. A fresh output domain prevents non-NULL
    // source proofs from leaking through an outer Join's NULL extension.
    d::TableIndex output_index_;
    d::unique_ptr<d::LogicalComparisonJoin> join_;
};
d::BindingReplacementGraph lower_map_joins(d::unique_ptr<d::LogicalOperator> &root, d::Binder &binder) {
    const auto before = root->GetColumnBindings();
    for (size_t side = 0; side < root->children.size(); ++side) {
        const auto child_before = root->children[side]->GetColumnBindings();
        const auto replacements = lower_map_joins(root->children[side], binder);
        if (!replacements.Empty()) d::ColumnBindingRewrite::ApplyToChild(root, side, child_before, replacements);
    }
    if (root->type == d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN)
        root = d::make_uniq<LogicalMapJoin>(std::move(root), binder.GenerateTableIndex());
    const auto after = root->GetColumnBindings();
    if (before.size() != after.size()) throw std::invalid_argument("Map Join lowering changes output width");
    d::BindingReplacementGraph replacements;
    for (size_t i = 0; i < before.size(); ++i)
        if (!(before[i] == after[i]) && std::find(before.begin(), before.begin() + i, before[i]) == before.begin() + i)
            replacements.Add(before[i], after[i]);
    return replacements;
}
NativeFragmentSource native_source(const NativeTaskSource &source) {
    NativeFragmentSource result; result.port = source.port; result.identity = source.identity;
    for (const auto &field : source.schema) {
        result.names.push_back(field.name); result.types.push_back(decode_duckdb_type(field.type));
    }
    return result;
}
NativeFragment native_fragment(const NativeTaskFragment &fragment) {
    NativeFragment result; result.format_version = 1; result.engine_version = fragment.engine_version;
    result.payload = fragment.payload;
    for (const auto &field : fragment.output_schema) {
        result.names.push_back(field.name); result.types.push_back(decode_duckdb_type(field.type));
    }
    if (fragment.format_version >= 2) {
        result.partitioning = fragment.partitioning;
        for (auto &key : result.partitioning->keys) {
            const auto source = std::find_if(fragment.sources.begin(), fragment.sources.end(), [&](const auto &s) { return s.port == key.port; });
            const auto field = std::find_if(source->schema.begin(), source->schema.end(), [&](const auto &f) { return f.id == key.field; });
            key.field = static_cast<uint32_t>(field - source->schema.begin());
        }
    }
    result.output_lineage=fragment.output_lineage;
    for(auto &lineage:result.output_lineage) {
        const auto source=std::find_if(fragment.sources.begin(),fragment.sources.end(),[&](const auto &s){return s.port==lineage.source.port;});
        const auto field=std::find_if(source->schema.begin(),source->schema.end(),[&](const auto &f){return f.id==lineage.source.field;});
        const auto output=std::find_if(fragment.output_schema.begin(),fragment.output_schema.end(),[&](const auto &f){return f.id==lineage.output;});
        lineage.source.field=static_cast<uint32_t>(field-source->schema.begin());
        lineage.output=static_cast<uint32_t>(output-fragment.output_schema.begin());
    }
    result.state_codec=fragment.format_version==3 || ((fragment.format_version==5 || fragment.format_version==6 || fragment.format_version==8 || fragment.format_version==9 || fragment.format_version==10 || fragment.format_version==11 || fragment.format_version==12 || fragment.format_version==13 || fragment.format_version==14 || fragment.format_version==15 || fragment.format_version==16 || fragment.format_version==17 || fragment.format_version==18 || fragment.format_version==22) && fragment.state_codec);
    result.topn=fragment.topn;result.range=fragment.range;
    result.composition=fragment.composition;
    result.window=fragment.window;
    result.window_frames=fragment.window_frames;
    result.window_values=fragment.window_values;
    result.window_ranges=fragment.window_ranges;
    result.values=fragment.values;
    result.subqueries=fragment.subqueries;
    result.generators=fragment.generators;
    result.join_keys=fragment.join_keys;
    result.any_join=fragment.any_join;
    result.set_operations=fragment.set_operations;
    return result;
}
} // namespace
NativeFragmentSource native_source_definition(const NativeTaskSource &source) {
    return native_source(source);
}
Schema native_intermediate_schema(const d::vector<d::LogicalType> &types) {
    Schema result;
    for (const auto &type : types) {
        DataType mapped;
        try { mapped = encode_duckdb_type(type); }
        catch (const UnsupportedTypeEncoding &) {
            throw std::invalid_argument("unsupported native intermediate type: " + type.ToString());
        }
        const auto id = static_cast<uint32_t>(result.size() + 1);
        result.push_back({id, "__cspark_col_" + std::to_string(id), mapped, true});
    }
    validate_schema(result);
    return result;
}
NativeTaskFragment native_task_fragment(const NativeFragment &fragment,
    std::vector<NativeTaskSource> sources, Schema output_schema) {
    NativeTaskFragment result{fragment.format_version, fragment.engine_version, native_fragment_build_id,
        fragment.payload, std::move(sources), std::move(output_schema), {}};
    if (fragment.partitioning) {
        result.format_version = fragment.partitioning->scope==NativePartitionScope::HashJoinAggregate?4:fragment.state_codec?3:2;
        result.partitioning = *fragment.partitioning;
        for (auto &key : result.partitioning.keys) {
            const auto source = std::find_if(result.sources.begin(), result.sources.end(), [&](const auto &s) { return s.port == key.port; });
            if (source == result.sources.end() || key.field >= source->schema.size())
                throw std::invalid_argument("native partition source mismatch");
            key.field = source->schema[key.field].id;
        }
    }
    if(fragment.topn){result.format_version=5;result.topn=fragment.topn;result.state_codec=fragment.state_codec;}
    if(fragment.composition){result.format_version=fragment.partitioning && fragment.partitioning->scope==NativePartitionScope::HashDistinct?7:6;result.composition=true;result.state_codec=fragment.state_codec;}
    if(fragment.window){result.format_version=fragment.window_frames?9:8;result.window_frames=fragment.window_frames;result.window=true;result.composition=fragment.composition;result.state_codec=fragment.state_codec;}
    if(fragment.any_join){result.format_version=10;result.any_join=true;result.window=fragment.window;result.window_frames=fragment.window_frames;result.composition=fragment.composition;result.state_codec=fragment.state_codec;}
    if(fragment.set_operations){result.format_version=11;result.set_operations=true;result.any_join=fragment.any_join;result.window=fragment.window;result.window_frames=fragment.window_frames;result.composition=fragment.composition;result.state_codec=fragment.state_codec;}
    if(fragment.window_values){result.format_version=12;result.window_values=true;result.set_operations=fragment.set_operations;result.any_join=fragment.any_join;result.window=fragment.window;result.window_frames=fragment.window_frames;result.composition=fragment.composition;result.state_codec=fragment.state_codec;}
    if(fragment.window_ranges){result.format_version=13;result.window_ranges=true;result.window_values=fragment.window_values;result.set_operations=fragment.set_operations;result.any_join=fragment.any_join;result.window=fragment.window;result.window_frames=fragment.window_frames;result.composition=fragment.composition;result.state_codec=fragment.state_codec;}
    if(fragment.values){result.format_version=14;result.values=true;result.window_ranges=fragment.window_ranges;result.window_values=fragment.window_values;result.set_operations=fragment.set_operations;result.any_join=fragment.any_join;result.window=fragment.window;result.window_frames=fragment.window_frames;result.composition=fragment.composition;result.state_codec=fragment.state_codec;}
    if(fragment.subqueries){result.format_version=15;result.subqueries=true;result.values=fragment.values;result.window_ranges=fragment.window_ranges;result.window_values=fragment.window_values;result.set_operations=fragment.set_operations;result.any_join=fragment.any_join;result.window=fragment.window;result.window_frames=fragment.window_frames;result.composition=fragment.composition;result.state_codec=fragment.state_codec;}
    if(fragment.generators){result.format_version=16;result.generators=true;result.subqueries=fragment.subqueries;result.values=fragment.values;result.window_ranges=fragment.window_ranges;result.window_values=fragment.window_values;result.set_operations=fragment.set_operations;result.any_join=fragment.any_join;result.window=fragment.window;result.window_frames=fragment.window_frames;result.composition=fragment.composition;result.state_codec=fragment.state_codec;}
    if(fragment.join_keys){result.format_version=17;result.join_keys=true;result.generators=fragment.generators;result.subqueries=fragment.subqueries;result.values=fragment.values;result.window_ranges=fragment.window_ranges;result.window_values=fragment.window_values;result.set_operations=fragment.set_operations;result.any_join=fragment.any_join;result.window=fragment.window;result.window_frames=fragment.window_frames;result.composition=fragment.composition;result.state_codec=fragment.state_codec;}
    if(fragment.partitioning && fragment.partitioning->scope==NativePartitionScope::SkewJoin)result.format_version=18;
    if(fragment.range){result.format_version=19;result.range=fragment.range;}
    if(fragment.partitioning && fragment.partitioning->scope==NativePartitionScope::PartitionedNestedLoopJoin)result.format_version=20;
    if(!fragment.output_lineage.empty()) {
        result.format_version=21;result.output_lineage=fragment.output_lineage;
        for(auto &lineage:result.output_lineage) {
            const auto source=std::find_if(result.sources.begin(),result.sources.end(),[&](const auto &s){return s.port==lineage.source.port;});
            if(source==result.sources.end() || lineage.source.field>=source->schema.size() || lineage.output>=result.output_schema.size())
                throw std::invalid_argument("native output lineage signature mismatch");
            lineage.source.field=source->schema[lineage.source.field].id;
            lineage.output=result.output_schema[lineage.output].id;
        }
    }
    if (fragment.partitioning && fragment.partitioning->scope == NativePartitionScope::MapPipeline) result.format_version = 22;
    if (fragment.partitioning && fragment.partitioning->scope == NativePartitionScope::UnionLocal) result.format_version = 23;
    if (fragment.partitioning && fragment.partitioning->scope == NativePartitionScope::GroupedUnionLocal) result.format_version = 24;
    if (fragment.partitioning && fragment.partitioning->scope == NativePartitionScope::PartialWindow) result.format_version = 25;
    validate_native_task_fragment(result);
    const auto expected = native_fragment(result);
    if (expected.names != fragment.names || expected.types.size() != fragment.types.size() ||
        !std::equal(expected.types.begin(), expected.types.end(), fragment.types.begin(),
            [](const d::LogicalType &a, const d::LogicalType &b) { return a.EqualsIncludingCollation(b); }))
        throw std::invalid_argument("native task output schema differs from compiled signature");
    return result;
}
NativeLogicalPlan restore_native_task_plan(d::Connection &connection,const NativeTaskFragment &fragment) {
    validate_native_task_fragment(fragment);std::vector<NativeFragmentInput> inputs;
    for(const auto &source:fragment.sources) {
        auto definition=native_source(source);register_native_fragment_source(connection,definition);
        inputs.push_back({std::move(definition),connection.TableFunction(native_source_function(source.port))->GetQueryNode()});
    }
    NativeLogicalPlan result;
    result.root=restore_native_fragment(connection,native_fragment(fragment),inputs);
    for(const auto &field:fragment.output_schema){result.names.emplace_back(field.name);result.types.push_back(decode_duckdb_type(field.type));}
    return result;
}
d::unique_ptr<d::LogicalOperator> restore_native_task(d::Connection &connection,
    const NativeTaskFragment &fragment, const std::vector<NativeFileInput> &inputs) {
    validate_native_task_fragment(fragment);
    std::vector<NativeFragmentInput> bindings;
    for (const auto &source : fragment.sources) {
        auto definition = native_source(source);
        register_native_fragment_source(connection, definition);
        const NativeFileInput *input = nullptr;
        for (const auto &candidate : inputs) if (candidate.port == source.port) {
            if (input) throw std::invalid_argument("duplicate native file input");
            input = &candidate;
        }
        if (!input || (input->empty ? !input->locations.empty() : input->locations.empty()))
            throw std::invalid_argument("invalid native file input");
        if(!input->ranges.empty() && input->ranges.size()!=input->locations.size())
            throw std::invalid_argument("native range binding count mismatch");
        for(const auto &range:input->ranges)if(range && (input->empty || range->begin>=range->end || range->end>uint64_t(INT64_MAX)))
            throw std::invalid_argument("invalid native range binding");
        d::unique_ptr<d::QueryNode> query;
        if (input->empty) {
            auto select = d::make_uniq<d::SelectNode>();
            select->from_table = d::make_uniq<d::EmptyTableRef>();
            select->where_clause = d::ConstantExpression::Boolean(false);
            for (size_t i = 0; i < definition.types.size(); ++i) {
                auto expression = d::ConstantExpression::FromValue(d::Value(definition.types[i]));
                expression->SetAlias(d::Identifier(definition.names[i]));
                select->select_list.push_back(std::move(expression));
            }
            query = std::move(select);
        } else {
            const bool ranged=std::any_of(input->ranges.begin(),input->ranges.end(),[](const auto &range){return bool(range);});
            d::vector<d::Value> paths;
            std::vector<d::shared_ptr<d::Relation>> parts;
            for(size_t index=0;index<input->locations.size();++index) {
                const auto &path=input->locations[index];
                if(path.empty() || path.find('\0')!=std::string::npos)throw std::invalid_argument("invalid native file location");
                const auto range=input->ranges.empty()?std::optional<ParquetReadRange>{}:input->ranges[index];
                d::named_parameter_map_t options;
                if(range) {
                    for(const auto &name:definition.names) {
                        auto folded=name;for(auto &c:folded)if(c>='A' && c<='Z')c=char(c-'A'+'a');
                        if(folded=="file_row_number")throw std::invalid_argument("native range ordinal name collision");
                    }
                    options["file_row_number"]=d::Value::BOOLEAN(true);
                }
                auto part=connection.TableFunction("read_parquet",{d::Value(path)},options);
                const auto &columns=part->Columns();
                if(columns.size()!=definition.types.size()+(range?1:0))throw std::invalid_argument("native file physical schema width mismatch");
                for(size_t column=0;column<definition.types.size();++column)
                    if(columns[column].Name()!=definition.names[column] || columns[column].Type()!=definition.types[column])
                        throw std::invalid_argument("native file physical schema mismatch");
                if(range) {
                    part=part->Filter("file_row_number >= "+std::to_string(range->begin)+" AND file_row_number < "+std::to_string(range->end));
                    std::string projection;
                    for(const auto &name:definition.names){if(!projection.empty())projection+=", ";projection+=sql_identifier(name);}
                    part=part->Project(projection);
                }
                if(ranged)parts.push_back(std::move(part));
                paths.emplace_back(path);
            }
            if(ranged) {
                while(parts.size()>1) {
                    const auto count=parts.size();
                    for(size_t index=0;index<count;index+=2)
                        parts[index/2]=index+1<count?parts[index]->Union(parts[index+1]):std::move(parts[index]);
                    parts.resize((count+1)/2);
                }
                query=parts.front()->GetQueryNode();
            } else query=connection.TableFunction("read_parquet",{d::Value::LIST(d::LogicalType::VARCHAR,std::move(paths))})->GetQueryNode();
        }
        bindings.push_back({std::move(definition), std::move(query)});
    }
    if (bindings.size() != inputs.size()) throw std::invalid_argument("unused native file input");
    auto root = restore_native_fragment(connection, native_fragment(fragment), bindings);
    if (fragment.partitioning.scope == NativePartitionScope::MapPipeline) {
        auto binder = d::Binder::CreateBinder(*connection.context);
        d::LogicalPlanStatement statement(std::move(root));
        auto bound = binder->Bind(static_cast<d::SQLStatement &>(statement));
        root = std::move(bound.plan);
        lower_map_joins(root, *binder);
        root->ResolveOperatorTypes();
    }
    return root;
}
} // namespace cspark
