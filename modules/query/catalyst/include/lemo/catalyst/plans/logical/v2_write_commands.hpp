// Spark 4.0.1 v2Commands.scala:58-212,213-417,714-731; fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#pragma once
#include "lemo/catalyst/plans/logical/v2_commands.hpp"
#include "lemo/catalyst/plans/logical/supports_subquery.hpp"
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
#include "lemo/catalyst/analysis/named_relation.hpp"
#include "lemo/catalyst/connector/write/row_level_operation_table.hpp"
#include "lemo/catalyst/connector/write/delta_write.hpp"
#include "lemo/catalyst/connector/expressions/filter/predicate.hpp"
#include "lemo/catalyst/util/row_level_projections.hpp"
namespace lemo::catalyst {
using V2WriteOptions = std::map<std::string, std::string>;
class V2WriteCommand : public CTEInChildren<UnaryCommand>, public KeepAnalyzedQuery {
protected:
    struct GCBase {
        PreparedOrigin origin;
        PreparedChildren children;
        std::tuple<cppgc::Member<const LogicalPlan>, bool, std::optional<bool>> fields;
    };
    static GCBase prepare_write(PlanningOwnerAccess &, Ptr table, Ptr query, bool by_name);
    V2WriteCommand(PlanningOwnerAccess &access, GCBase &&base) noexcept
        : CTEInChildren<UnaryCommand>(access, std::move(base.origin), std::move(base.children)),
          fields_(std::move(base.fields)) {}
    static bool are_compatible(const Attributes &, const Attributes &);
public:
    Ptr table() const { return CurrentAccess::get().local(fields_.get<0>()); }
    Ptr query() const { return child(); }
    bool is_by_name() const { return fields_.get<1>(); }
    bool resolved() const override;
    virtual bool output_resolved() const;
    virtual Ptr with_new_query(Ptr) const = 0;
    virtual Ptr with_new_table(Ptr) const = 0;
    void Trace(cppgc::Visitor *visitor) const override {
        CTEInChildren<UnaryCommand>::Trace(visitor);
        fields_.Trace(visitor);
    }
private:
    mutable PlanningFields<cppgc::Member<const LogicalPlan>, bool, std::optional<bool>> fields_;
};
// The three batch commands share source options/write/analyzed-query storage;
// their concrete copies and expression fields retain their individual contracts.
class BatchV2WriteCommand : public V2WriteCommand {
protected:
    struct GCBase {
        V2WriteCommand::GCBase base;
        std::tuple<V2WriteOptions, cppgc::Member<const connector::Write>, cppgc::Member<const LogicalPlan>> fields;
    };
    static GCBase prepare_batch(PlanningOwnerAccess &, Ptr, Ptr, V2WriteOptions, bool,
        connector::Write::Ptr, std::optional<Ptr>);
    BatchV2WriteCommand(PlanningOwnerAccess &access, GCBase &&base) noexcept
        : V2WriteCommand(access, std::move(base.base)), fields_(std::move(base.fields)) {}
    bool same_batch_parameters(const BatchV2WriteCommand &) const;
    size_t batch_parameter_hash() const;
public:
    const V2WriteOptions &write_options() const { return fields_.get<0>(); }
    connector::Write::Ptr write() const { return CurrentAccess::get().local(fields_.get<1>()); }
    std::optional<Ptr> analyzed_query() const {
        auto value = CurrentAccess::get().local(fields_.get<2>());
        return value ? std::optional<Ptr>(value) : std::optional<Ptr>{};
    }
    virtual Ptr with_write_and_query(connector::Write::Ptr, Ptr) const = 0;
    void Trace(cppgc::Visitor *visitor) const override { V2WriteCommand::Trace(visitor); fields_.Trace(visitor); }
private:
    PlanningFields<V2WriteOptions, cppgc::Member<const connector::Write>, cppgc::Member<const LogicalPlan>> fields_;
};
class AppendData final : public BatchV2WriteCommand {
    struct GCArgs { GCBase base; };
    friend struct NodeFactory<AppendData>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr table, Ptr query, V2WriteOptions options, bool by_name,
            connector::Write::Ptr write = {}, std::optional<Ptr> analyzed = {}) {
        return {prepare_batch(access, table, query, std::move(options), by_name, write, analyzed)};
    }
public:
    AppendData(PlanningOwnerAccess &access, GCArgs &&args) noexcept : BatchV2WriteCommand(access, std::move(args.base)) {}
    static PlanningBorrow<const AppendData> by_name(Ptr, Ptr, V2WriteOptions = {});
    static PlanningBorrow<const AppendData> by_position(Ptr, Ptr, V2WriteOptions = {});
    Ptr with_new_query(Ptr) const override;
    Ptr with_new_table(Ptr) const override;
    Ptr with_write_and_query(connector::Write::Ptr, Ptr) const override;
    PlanningBorrow<const Command> store_analyzed_query() const override;
    std::string node_name() const override { return "AppendData"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    Ptr clone() const override;
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override { return batch_parameter_hash(); }
};
class OverwriteByExpression final : public BatchV2WriteCommand {
    struct GCArgs { GCBase base; cppgc::Member<const Expression> expression; };
    friend struct NodeFactory<OverwriteByExpression>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr, Expression::Ptr, Ptr, V2WriteOptions, bool,
        connector::Write::Ptr = {}, std::optional<Ptr> = {});
public:
    OverwriteByExpression(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : BatchV2WriteCommand(access, std::move(args.base)), delete_expression_(args.expression) {}
    Expression::Ptr delete_expr() const { return CurrentAccess::get().local(delete_expression_); }
    bool resolved() const override;
    AttributeSet input_set() const override { return table()->output_set(); }
    static PlanningBorrow<const OverwriteByExpression> by_name(Ptr, Ptr, Expression::Ptr, V2WriteOptions = {});
    static PlanningBorrow<const OverwriteByExpression> by_position(Ptr, Ptr, Expression::Ptr, V2WriteOptions = {});
    Ptr with_new_query(Ptr) const override;
    Ptr with_new_table(Ptr) const override;
    Ptr with_write_and_query(connector::Write::Ptr, Ptr) const override;
    PlanningBorrow<const Command> store_analyzed_query() const override;
    std::string node_name() const override { return "OverwriteByExpression"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    Ptr clone() const override;
    void Trace(cppgc::Visitor *visitor) const override { BatchV2WriteCommand::Trace(visitor); visitor->Trace(delete_expression_); }
protected:
    Expressions expression_arguments() const override { return {delete_expr()}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override { return batch_parameter_hash() * 31U + delete_expr()->hash_code(); }
private:
    cppgc::Member<const Expression> delete_expression_;
    // Derived source lazy-val state, never a Product parameter or traced edge.
    mutable std::optional<bool> resolved_cache_;
};
class OverwritePartitionsDynamic final : public BatchV2WriteCommand {
    struct GCArgs { GCBase base; };
    friend struct NodeFactory<OverwritePartitionsDynamic>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr table, Ptr query, V2WriteOptions options, bool by_name,
            connector::Write::Ptr write = {}) {
        return {prepare_batch(access, table, query, std::move(options), by_name, write, {})};
    }
public:
    OverwritePartitionsDynamic(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : BatchV2WriteCommand(access, std::move(args.base)) {}
    static PlanningBorrow<const OverwritePartitionsDynamic> by_name(Ptr, Ptr, V2WriteOptions = {});
    static PlanningBorrow<const OverwritePartitionsDynamic> by_position(Ptr, Ptr, V2WriteOptions = {});
    Ptr with_new_query(Ptr) const override;
    Ptr with_new_table(Ptr) const override;
    Ptr with_write_and_query(connector::Write::Ptr, Ptr) const override;
    PlanningBorrow<const Command> store_analyzed_query() const override;
    std::string node_name() const override { return "OverwritePartitionsDynamic"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    Ptr clone() const override;
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override { return batch_parameter_hash(); }
};
class RowLevelWrite : public V2WriteCommand, public SupportsSubquery {
protected:
    struct GCBase {
        V2WriteCommand::GCBase base;
        std::tuple<cppgc::Member<const Expression>, cppgc::Member<const LogicalPlan>> fields;
    };
    static GCBase prepare_row_level(PlanningOwnerAccess &, Ptr, Expression::Ptr, Ptr, Ptr, bool by_name = false);
    RowLevelWrite(PlanningOwnerAccess &access, GCBase &&base) noexcept
        : V2WriteCommand(access, std::move(base.base)), fields_(std::move(base.fields)) {}
    connector::RowLevelOperation::Ptr resolve_table_operation() const;
    bool operation_resolved() const;
    Attributes projected_metadata_attrs() const;
    bool same_row_level_parameters(const RowLevelWrite &) const;
    size_t row_level_parameter_hash() const;
public:
    virtual Expression::Ptr condition() const { return CurrentAccess::get().local(fields_.get<0>()); }
    virtual Ptr original_table() const { return CurrentAccess::get().local(fields_.get<1>()); }
    virtual connector::RowLevelOperation::Ptr operation() const = 0;
    void Trace(cppgc::Visitor *visitor) const override {
        V2WriteCommand::Trace(visitor);
        fields_.Trace(visitor);
    }
private:
    PlanningFields<cppgc::Member<const Expression>, cppgc::Member<const LogicalPlan>> fields_;
};
class ReplaceData final : public RowLevelWrite {
    struct GCArgs {
        GCBase base;
        std::tuple<QualifiedNative<ReplaceDataProjections>, cppgc::Member<const Expression>, cppgc::Member<const connector::Write>> fields;
    };
    friend struct NodeFactory<ReplaceData>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr, Expression::Ptr, Ptr, Ptr, ReplaceDataProjections,
        std::optional<Expression::Ptr> = {}, connector::Write::Ptr = {});
public:
    ReplaceData(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : RowLevelWrite(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    const ReplaceDataProjections &projections() const { return fields_.get<0>().get(); }
    std::optional<Expression::Ptr> group_filter_condition() const {
        auto value = CurrentAccess::get().local(fields_.get<1>());
        return value ? std::optional<Expression::Ptr>(value) : std::optional<Expression::Ptr>{};
    }
    connector::Write::Ptr write() const { return CurrentAccess::get().local(fields_.get<2>()); }
    PlanSchema row_projection_schema() const { return projections().row_projection_schema(); }
    std::optional<PlanSchema> metadata_projection_schema() const { return projections().metadata_projection_schema(); }
    connector::RowLevelOperation::Ptr operation() const override;
    AttributeSet references() const override { return query()->output_set(); }
    bool output_resolved() const override;
    Ptr with_new_query(Ptr) const override;
    Ptr with_new_table(Ptr) const override;
    Ptr with_write_and_query(connector::Write::Ptr, Ptr) const;
    PlanningBorrow<const Command> store_analyzed_query() const override;
    std::string node_name() const override { return "ReplaceData"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    Ptr clone() const override;
    void Trace(cppgc::Visitor *visitor) const override { RowLevelWrite::Trace(visitor); fields_.Trace(visitor); visitor->Trace(operation_); }
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    PlanningFields<QualifiedNative<ReplaceDataProjections>, cppgc::Member<const Expression>, cppgc::Member<const connector::Write>> fields_;
    mutable cppgc::Member<const connector::RowLevelOperation> operation_;
};
class WriteDelta final : public RowLevelWrite {
    struct GCArgs {
        GCBase base;
        std::tuple<QualifiedNative<WriteDeltaProjections>, cppgc::Member<const connector::DeltaWrite>> fields;
    };
    friend struct NodeFactory<WriteDelta>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr, Expression::Ptr, Ptr, Ptr, WriteDeltaProjections,
        connector::DeltaWrite::Ptr = {});
public:
    WriteDelta(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : RowLevelWrite(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    const WriteDeltaProjections &projections() const { return fields_.get<0>().get(); }
    connector::DeltaWrite::Ptr write() const { return CurrentAccess::get().local(fields_.get<1>()); }
    connector::SupportsDelta::Ptr delta_operation() const;
    std::optional<PlanSchema> row_projection_schema() const { return projections().row_projection_schema(); }
    PlanSchema row_id_projection_schema() const { return projections().row_id_projection_schema(); }
    std::optional<PlanSchema> metadata_projection_schema() const { return projections().metadata_projection_schema(); }
    connector::RowLevelOperation::Ptr operation() const override;
    AttributeSet references() const override { return query()->output_set(); }
    bool output_resolved() const override;
    Ptr with_new_query(Ptr) const override;
    Ptr with_new_table(Ptr) const override;
    Ptr with_write_and_query(connector::DeltaWrite::Ptr, Ptr) const;
    PlanningBorrow<const Command> store_analyzed_query() const override;
    std::string node_name() const override { return "WriteDelta"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    Ptr clone() const override;
    void Trace(cppgc::Visitor *visitor) const override { RowLevelWrite::Trace(visitor); fields_.Trace(visitor); visitor->Trace(operation_); }
protected:
    Expressions expression_arguments() const override { return {condition()}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    PlanningFields<QualifiedNative<WriteDeltaProjections>, cppgc::Member<const connector::DeltaWrite>> fields_;
    mutable cppgc::Member<const connector::SupportsDelta> operation_;
};
class DeleteFromTable final : public UnaryCommand, public SupportsSubquery {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; cppgc::Member<const Expression> condition; };
    friend struct NodeFactory<DeleteFromTable>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr, Expression::Ptr);
public:
    DeleteFromTable(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), condition_(args.condition) {}
    Ptr table() const { return child(); }
    Expression::Ptr condition() const { return CurrentAccess::get().local(condition_); }
    std::string node_name() const override { return "DeleteFromTable"; }
    std::string arg_string(int32_t maximum) const override { return condition()->simple_string(maximum); }
    std::string code_arguments() const override { return table()->as_code() + ", " + condition()->as_code(); }
    JsonFields json_fields() const override { return {{"table", table()->to_json()}, {"condition", condition()->to_json()}}; }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); visitor->Trace(condition_); }
protected:
    Expressions expression_arguments() const override { return {condition()}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override { return condition()->hash_code(); }
private:
    cppgc::Member<const Expression> condition_;
};
class DeleteFromTableWithFilters final : public LeafCommand {
public:
    using Predicates = std::vector<connector::filter::Predicate::Ptr>;
private:
    using StoredPredicates = typename FieldCodec<Predicates>::Stored;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children;
        std::tuple<cppgc::Member<const LogicalPlan>, StoredPredicates> fields; };
    friend struct NodeFactory<DeleteFromTableWithFilters>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr, Predicates);
public:
    DeleteFromTableWithFilters(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Ptr table() const { return CurrentAccess::get().local(fields_.get<0>()); }
    Predicates condition() const { auto a = CurrentAccess::get(); return FieldRead<StoredPredicates>::read(a, fields_.get<1>()); }
    std::string node_name() const override { return "DeleteFromTableWithFilters"; }
    std::string arg_string(int32_t maximum) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *visitor) const override { LeafCommand::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    PlanningFields<cppgc::Member<const LogicalPlan>, StoredPredicates> fields_;
};
}
