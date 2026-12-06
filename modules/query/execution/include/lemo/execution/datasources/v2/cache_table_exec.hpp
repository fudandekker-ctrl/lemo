// Apache Spark 4.0.1 CacheTableExec.scala, 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Licensed under the Apache License, Version 2.0.
#pragma once
#include "lemo/execution/datasources/v2/v2_command_exec.hpp"
#include "lemo/execution/datasources/v2/cache_table_command_host.hpp"
namespace lemo::execution::datasources::v2 {
class BaseCacheTableExec : public LeafV2CommandExec {
public:
    using Options = CacheTableCommandHost::Options;
    using LogicalPtr = catalyst::LogicalPlan::Ptr;
    virtual std::string relation_name() const = 0;
    virtual LogicalPtr plan_to_cache() const = 0;
    virtual bool is_lazy() const = 0;
    virtual const Options &options() const = 0;
    Attributes output() const final { return {}; }
protected:
    struct BaseGCArgs { PreparedOrigin origin; PreparedChildren children; PreparedSession session; };
    static BaseGCArgs prepare_base(PlanningOwnerAccess &access, QueryExecutionSession::Ptr session) {
        return {capture_origin(), prepare_children(access, {}), prepare_session(access, session)};
    }
    BaseCacheTableExec(PlanningOwnerAccess &access, BaseGCArgs &&args) noexcept
        : LeafV2CommandExec(access, std::move(args.children), std::move(args.origin), args.session) {}
    CacheTableCommandHost::Ptr command_host() const;
    void cache_table(CacheTableCommandHost::Ptr) const;
    CollectedPlanResult::Ptr run() const override;
    Expressions expression_arguments() const final { return {}; }
};
class CacheTableExec final : public BaseCacheTableExec {
    using Fields = catalyst::PlanningFields<cppgc::Member<const catalyst::LogicalPlan>,std::vector<std::string>,bool,Options>;
    struct GCArgs { BaseGCArgs base; std::tuple<cppgc::Member<const catalyst::LogicalPlan>,std::vector<std::string>,bool,Options> fields; };
    friend struct catalyst::NodeFactory<CacheTableExec>;
    static GCArgs prepare(PlanningOwnerAccess &, QueryExecutionSession::Ptr, LogicalPtr,
        std::vector<std::string> multipart_identifier, bool is_lazy, Options options = {});
public:
    CacheTableExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : BaseCacheTableExec(access,std::move(args.base)), fields_(std::move(args.fields)) {}
    LogicalPtr relation() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    const std::vector<std::string> &multipart_identifier() const { return fields_.get<1>(); }
    std::string relation_name() const override;
    LogicalPtr plan_to_cache() const override { return relation(); }
    bool is_lazy() const override { return fields_.get<2>(); }
    const Options &options() const override { return fields_.get<3>(); }
    std::string node_name() const override { return "CacheTable"; }
    std::string arg_string(int32_t) const override { return relation_name(); }
    std::string code_arguments() const override { return relation_name(); }
    JsonFields json_fields() const override { return {{"relationName",quote_json(relation_name())},{"isLazy",is_lazy()?"true":"false"}}; }
    void Trace(cppgc::Visitor *visitor) const override { BaseCacheTableExec::Trace(visitor); fields_.Trace(visitor); }
protected:
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
private:
    Fields fields_;
};
class CacheTableAsSelectExec final : public BaseCacheTableExec {
    using Fields = catalyst::PlanningFields<std::string,cppgc::Member<const catalyst::LogicalPlan>,std::string,bool,Options,std::vector<std::string>>;
    struct GCArgs { BaseGCArgs base; std::tuple<std::string,cppgc::Member<const catalyst::LogicalPlan>,std::string,bool,Options,std::vector<std::string>> fields; };
    friend struct catalyst::NodeFactory<CacheTableAsSelectExec>;
    static GCArgs prepare(PlanningOwnerAccess &, QueryExecutionSession::Ptr, std::string temp_view_name,
        LogicalPtr query, std::string original_text, bool is_lazy, Options options = {},
        std::vector<std::string> referred_temp_functions = {});
public:
    CacheTableAsSelectExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : BaseCacheTableExec(access,std::move(args.base)), fields_(std::move(args.fields)) {}
    const std::string &temp_view_name() const { return fields_.get<0>(); }
    LogicalPtr query() const { return catalyst::CurrentAccess::get().local(fields_.get<1>()); }
    const std::string &original_text() const { return fields_.get<2>(); }
    bool is_lazy() const override { return fields_.get<3>(); }
    const Options &options() const override { return fields_.get<4>(); }
    const std::vector<std::string> &referred_temp_functions() const { return fields_.get<5>(); }
    std::string relation_name() const override { return temp_view_name(); }
    LogicalPtr plan_to_cache() const override;
    std::string node_name() const override { return "CacheTableAsSelect"; }
    std::string arg_string(int32_t) const override { return temp_view_name(); }
    std::string code_arguments() const override { return temp_view_name(); }
    JsonFields json_fields() const override { return {{"tempViewName",quote_json(temp_view_name())},{"isLazy",is_lazy()?"true":"false"}}; }
    void Trace(cppgc::Visitor *visitor) const override { BaseCacheTableExec::Trace(visitor); fields_.Trace(visitor); }
protected:
    CollectedPlanResult::Ptr run() const override;
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
private:
    Fields fields_;
};
class UncacheTableExec final : public LeafV2CommandExec {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; PreparedSession session;
        std::tuple<cppgc::Member<const catalyst::LogicalPlan>,bool> fields; };
    friend struct catalyst::NodeFactory<UncacheTableExec>;
    static GCArgs prepare(PlanningOwnerAccess &, QueryExecutionSession::Ptr, catalyst::LogicalPlan::Ptr, bool cascade);
public:
    UncacheTableExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafV2CommandExec(access,std::move(args.children),std::move(args.origin),args.session), fields_(std::move(args.fields)) {}
    catalyst::LogicalPlan::Ptr relation() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    bool cascade() const { return fields_.get<1>(); }
    Attributes output() const override { return {}; }
    std::string node_name() const override { return "UncacheTable"; }
    std::string arg_string(int32_t) const override { return cascade()?"cascade=true":"cascade=false"; }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {{"cascade",cascade()?"true":"false"}}; }
    void Trace(cppgc::Visitor *visitor) const override { LeafV2CommandExec::Trace(visitor); fields_.Trace(visitor); }
protected:
    CollectedPlanResult::Ptr run() const override;
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
private:
    catalyst::PlanningFields<cppgc::Member<const catalyst::LogicalPlan>,bool> fields_;
};
}
