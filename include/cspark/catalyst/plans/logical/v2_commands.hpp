#pragma once
#include "cspark/catalyst/plans/logical/command.hpp"
#include "cspark/catalyst/plans/logical/column_definition.hpp"
#include "cspark/catalyst/plans/logical/supports_subquery.hpp"
namespace cspark::catalyst {
class KeepAnalyzedQuery {
public:
    virtual ~KeepAnalyzedQuery() = default;
    virtual PlanningBorrow<const Command> store_analyzed_query() const = 0;
};
class NoopCommand final : public LeafCommand {
private:
    struct GCArgs {
        PreparedOrigin origin;
        LeafLike<Command>::PreparedChildren children;
        std::tuple<std::string, std::vector<std::string>> fields;
    };
    friend struct NodeFactory<NoopCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::string command, std::vector<std::string> identifier) {
        auto origin = capture_origin();
        auto children = LeafLike<Command>::prepare_children(access, {});
        return {std::move(origin), std::move(children), {std::move(command), std::move(identifier)}};
    }
public:
    NoopCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::string &command_name() const { return fields_.get<0>(); }
    const std::vector<std::string> &multipart_identifier() const { return fields_.get<1>(); }
    void Trace(cppgc::Visitor *visitor) const override { LeafCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "NoopCommand"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    PlanningFields<std::string, std::vector<std::string>> fields_;
};
class UncacheTable final : public AnalysisOnlyCommand {
private:
    using StoredTable = std::vector<cppgc::Member<const LogicalPlan>>;
    struct GCArgs { PreparedOrigin origin; std::tuple<StoredTable, bool, bool> fields; };
    friend struct NodeFactory<UncacheTable>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr table, bool if_exists, bool analyzed = false) {
        auto origin = capture_origin();
        Children saved{std::move(table)};
        if (!saved[0]) throw std::invalid_argument("null UncacheTable target");
        StoredTable stored{access.member(saved[0])};
        return {std::move(origin), {std::move(stored), if_exists, analyzed}};
    }
public:
    UncacheTable(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : AnalysisOnlyCommand(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    Ptr table() const { return children_to_analyze()[0]; }
    bool if_exists() const { return fields_.get<1>(); }
    bool is_analyzed() const override { return fields_.get<2>(); }
    PlanningChildrenView<const LogicalPlan> children_to_analyze() const override { return this->member_view(fields_.get<0>()); }
    void Trace(cppgc::Visitor *visitor) const override { AnalysisOnlyCommand::Trace(visitor); fields_.Trace(visitor); }
    Ptr mark_as_analyzed(const AnalysisContext &) const override;
    std::string node_name() const override { return "UncacheTable"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    PlanningFields<StoredTable, bool, bool> fields_;
};
class DropFunction final : public UnaryCommand {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<bool> fields; };
    friend struct NodeFactory<DropFunction>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, bool if_exists) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        return {std::move(origin), std::move(children), {if_exists}};
    }
public:
    DropFunction(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    bool if_exists() const { return fields_.get<0>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "DropFunction"; }
    std::string arg_string(size_t) const override { return if_exists() ? "true" : "false"; }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {{"ifExists",if_exists()?"true":"false"}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("command has no expression arguments");
        auto access = CurrentAccess::get(); return NodeFactory<DropFunction>::make(access, child(), if_exists());
    }
    Ptr copy_with_children(Children children) const override { auto access = CurrentAccess::get(); return NodeFactory<DropFunction>::make(access, children.at(0), if_exists()); }
    bool same_parameters(const LogicalPlan &p) const override { return if_exists()==static_cast<const DropFunction &>(p).if_exists(); }
    size_t parameter_hash() const override { return size_t(if_exists()); }
private:
    PlanningFields<bool> fields_;
};
class DropVariable final : public UnaryCommand {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<bool> fields; };
    friend struct NodeFactory<DropVariable>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, bool if_exists) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        return {std::move(origin), std::move(children), {if_exists}};
    }
public:
    DropVariable(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Ptr name() const { return child(); }
    bool if_exists() const { return fields_.get<0>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "DropVariable"; }
    std::string arg_string(size_t) const override { return if_exists() ? "true" : "false"; }
    std::string code_arguments() const override { return child()->as_code()+','+arg_string(25); }
    JsonFields json_fields() const override { return {{"name",child()->to_json()},{"ifExists",if_exists()?"true":"false"}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("DropVariable has no expressions");
        auto access = CurrentAccess::get(); return NodeFactory<DropVariable>::make(access, child(), if_exists());
    }
    Ptr copy_with_children(Children children) const override { auto access = CurrentAccess::get(); return NodeFactory<DropVariable>::make(access, children.at(0), if_exists()); }
    bool same_parameters(const LogicalPlan &p) const override { return if_exists()==static_cast<const DropVariable &>(p).if_exists(); }
    size_t parameter_hash() const override { return size_t(if_exists()); }
private:
    PlanningFields<bool> fields_;
};
class DescribeNamespace final : public UnaryCommand {
public:
    static Attributes get_output_attrs();
private:
    using StoredOutput = std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<Command>::PreparedChildren children;
        std::tuple<bool, StoredOutput> fields;
    };
    friend struct NodeFactory<DescribeNamespace>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr, bool, Attributes = get_output_attrs());
public:
    DescribeNamespace(PlanningOwnerAccess &, GCArgs &&) noexcept;
    Ptr namespace_plan() const { return child(); }
    bool extended() const { return fields_.get<0>(); }
    Attributes output() const override { auto access = CurrentAccess::get(); return FieldRead<StoredOutput>::read(access, fields_.get<1>()); }
    PlanningBorrow<const DescribeNamespace> with_output(Attributes output) const { auto access = CurrentAccess::get(); return NodeFactory<DescribeNamespace>::make(access, child(), extended(), std::move(output)); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "DescribeNamespace"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { const auto attrs = output(); return {attrs.begin(), attrs.end()}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children children) const override { auto access = CurrentAccess::get(); return NodeFactory<DescribeNamespace>::make(access, children.at(0), extended(), output()); }
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    PlanningFields<bool, StoredOutput> fields_;
};
class ShowNamespaces final : public UnaryCommand {
public:
    static Attributes get_output_attrs();
private:
    using StoredOutput = std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<Command>::PreparedChildren children;
        std::tuple<std::optional<std::string>, StoredOutput> fields;
    };
    friend struct NodeFactory<ShowNamespaces>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr, std::optional<std::string>, Attributes = get_output_attrs());
public:
    ShowNamespaces(PlanningOwnerAccess &, GCArgs &&) noexcept;
    Ptr namespace_plan() const { return child(); }
    std::optional<std::string> pattern() const { return fields_.get<0>(); }
    Attributes output() const override { auto access = CurrentAccess::get(); return FieldRead<StoredOutput>::read(access, fields_.get<1>()); }
    PlanningBorrow<const ShowNamespaces> with_output(Attributes output) const { auto access = CurrentAccess::get(); return NodeFactory<ShowNamespaces>::make(access, child(), pattern(), std::move(output)); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "ShowNamespaces"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { const auto attrs = output(); return {attrs.begin(), attrs.end()}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children children) const override { auto access = CurrentAccess::get(); return NodeFactory<ShowNamespaces>::make(access, children.at(0), pattern(), output()); }
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    PlanningFields<std::optional<std::string>, StoredOutput> fields_;
};
class ShowTables final : public UnaryCommand {
public:
    static Attributes get_output_attrs();
private:
    using StoredOutput = std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<Command>::PreparedChildren children;
        std::tuple<std::optional<std::string>, StoredOutput> fields;
    };
    friend struct NodeFactory<ShowTables>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr, std::optional<std::string>, Attributes = get_output_attrs());
public:
    ShowTables(PlanningOwnerAccess &, GCArgs &&) noexcept;
    Ptr namespace_plan() const { return child(); }
    std::optional<std::string> pattern() const { return fields_.get<0>(); }
    Attributes output() const override { auto access = CurrentAccess::get(); return FieldRead<StoredOutput>::read(access, fields_.get<1>()); }
    PlanningBorrow<const ShowTables> with_output(Attributes output) const { auto access = CurrentAccess::get(); return NodeFactory<ShowTables>::make(access, child(), pattern(), std::move(output)); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "ShowTables"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { const auto attrs = output(); return {attrs.begin(), attrs.end()}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children children) const override { auto access = CurrentAccess::get(); return NodeFactory<ShowTables>::make(access, children.at(0), pattern(), output()); }
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    PlanningFields<std::optional<std::string>, StoredOutput> fields_;
};
class ShowTableProperties final : public UnaryCommand {
public:
    static Attributes get_output_attrs();
private:
    using StoredOutput = std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<Command>::PreparedChildren children;
        std::tuple<std::optional<std::string>, StoredOutput> fields;
    };
    friend struct NodeFactory<ShowTableProperties>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr, std::optional<std::string>, Attributes = get_output_attrs());
public:
    ShowTableProperties(PlanningOwnerAccess &, GCArgs &&) noexcept;
    Ptr table() const { return child(); }
    std::optional<std::string> property_key() const { return fields_.get<0>(); }
    Attributes output() const override { auto access = CurrentAccess::get(); return FieldRead<StoredOutput>::read(access, fields_.get<1>()); }
    PlanningBorrow<const ShowTableProperties> with_output(Attributes output) const { auto access = CurrentAccess::get(); return NodeFactory<ShowTableProperties>::make(access, child(), property_key(), std::move(output)); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "ShowTableProperties"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { const auto attrs = output(); return {attrs.begin(), attrs.end()}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children children) const override { auto access = CurrentAccess::get(); return NodeFactory<ShowTableProperties>::make(access, children.at(0), property_key(), output()); }
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    PlanningFields<std::optional<std::string>, StoredOutput> fields_;
};
class CreateVariable final : public UnaryCommand, public SupportsSubquery {
private:
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<Command>::PreparedChildren children;
        std::tuple<cppgc::Member<const DefaultValueExpression>, bool> fields;
    };
    friend struct NodeFactory<CreateVariable>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr name, PlanningBorrow<const DefaultValueExpression> expression, bool replace) {
        Children raw_children{std::move(name)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        if (!expression) throw std::invalid_argument("null variable default expression");
        return {std::move(origin), std::move(children), {access.member(expression), replace}};
    }
public:
    CreateVariable(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Ptr name() const { return child(); }
    PlanningBorrow<const DefaultValueExpression> default_expr() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    bool replace() const { return fields_.get<1>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "CreateVariable"; }
    std::string arg_string(size_t) const override { return replace() ? "true" : "false"; }
    std::string code_arguments() const override { return child()->as_code()+','+default_expr()->as_code()+','+arg_string(25); }
    JsonFields json_fields() const override { return {{"name",child()->to_json()},{"defaultExpr",default_expr()->to_json()},{"replace",replace()?"true":"false"}}; }
protected:
    Expressions expression_arguments() const override { return {default_expr()}; }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size()!=1) throw std::invalid_argument("CreateVariable expression arity");
        auto access = CurrentAccess::get();
        auto value = access.cast<const DefaultValueExpression>(expressions[0]);
        if (!value) throw std::invalid_argument("CreateVariable requires DefaultValueExpression");
        return NodeFactory<CreateVariable>::make(access, child(), std::move(value), replace());
    }
    Ptr copy_with_children(Children children) const override { auto access = CurrentAccess::get(); return NodeFactory<CreateVariable>::make(access, children.at(0), default_expr(), replace()); }
    bool same_parameters(const LogicalPlan &p) const override { const auto &other=static_cast<const CreateVariable &>(p); return replace()==other.replace() && default_expr()->fast_equals(*other.default_expr()); }
    size_t parameter_hash() const override { return default_expr()->hash_code()^size_t(replace()); }
private:
    PlanningFields<cppgc::Member<const DefaultValueExpression>, bool> fields_;
};
} // namespace cspark::catalyst
