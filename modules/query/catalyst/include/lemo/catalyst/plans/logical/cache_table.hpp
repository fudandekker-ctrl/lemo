// Spark 4.0.1 v2Commands.scala:1422-1464, 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Licensed under the Apache License, Version 2.0.
#pragma once
#include "lemo/catalyst/plans/logical/command.hpp"
#include <map>
namespace lemo::catalyst {
// Source AnalysisOnlyCommand: analyze the real query once, retain it as an
// inner child afterwards, and hide it from optimizer/ordinary child rewrites.
class CacheTable final : public AnalysisOnlyCommand {
    using StoredTable = std::vector<cppgc::Member<const LogicalPlan>>;
    using Options = std::map<std::string,std::string>;
    struct GCArgs { PreparedOrigin origin;
        std::tuple<StoredTable,std::vector<std::string>,bool,Options,bool> fields; };
    friend struct NodeFactory<CacheTable>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr table, std::vector<std::string> multipart_identifier,
        bool is_lazy, Options options = {}, bool is_analyzed = false);
public:
    CacheTable(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : AnalysisOnlyCommand(access,std::move(args.origin)), fields_(std::move(args.fields)) {}
    Ptr table() const { return children_to_analyze()[0]; }
    const std::vector<std::string> &multipart_identifier() const { return fields_.get<1>(); }
    bool is_lazy() const { return fields_.get<2>(); }
    const std::map<std::string,std::string> &options() const { return fields_.get<3>(); }
    bool is_analyzed() const override { return fields_.get<4>(); }
    PlanningChildrenView<const LogicalPlan> children_to_analyze() const override { return member_view(fields_.get<0>()); }
    Ptr mark_as_analyzed(const AnalysisContext &) const override;
    std::string node_name() const override { return "CacheTable"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *visitor) const override { AnalysisOnlyCommand::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    PlanningFields<StoredTable,std::vector<std::string>,bool,Options,bool> fields_;
};
class CacheTableAsSelect final : public AnalysisOnlyCommand {
    using StoredPlan = std::vector<cppgc::Member<const LogicalPlan>>;
    using Options = std::map<std::string,std::string>;
    struct GCArgs { PreparedOrigin origin;
        std::tuple<std::string,StoredPlan,std::string,bool,Options,bool,std::vector<std::string>> fields; };
    friend struct NodeFactory<CacheTableAsSelect>;
    static GCArgs prepare(PlanningOwnerAccess &, std::string temp_view_name, Ptr plan, std::string original_text,
        bool is_lazy, Options options = {}, bool is_analyzed = false,
        std::vector<std::string> referred_temp_functions = {});
public:
    CacheTableAsSelect(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : AnalysisOnlyCommand(access,std::move(args.origin)), fields_(std::move(args.fields)) {}
    const std::string &temp_view_name() const { return fields_.get<0>(); }
    Ptr plan() const { return children_to_analyze()[0]; }
    const std::string &original_text() const { return fields_.get<2>(); }
    bool is_lazy() const { return fields_.get<3>(); }
    const std::map<std::string,std::string> &options() const { return fields_.get<4>(); }
    bool is_analyzed() const override { return fields_.get<5>(); }
    const std::vector<std::string> &referred_temp_functions() const { return fields_.get<6>(); }
    PlanningChildrenView<const LogicalPlan> children_to_analyze() const override { return member_view(fields_.get<1>()); }
    Ptr mark_as_analyzed(const AnalysisContext &) const override;
    std::string node_name() const override { return "CacheTableAsSelect"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *visitor) const override { AnalysisOnlyCommand::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    PlanningFields<std::string,StoredPlan,std::string,bool,Options,bool,std::vector<std::string>> fields_;
};
// UncacheTable is already owned by v2_commands.hpp/.cpp; no duplicate node or
// parallel if-exists/analyzed authority is introduced for this source family.
}
