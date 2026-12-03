// Apache Spark 4.0.1 v2Commands.scala:735-887, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#pragma once
#include "lemo/catalyst/plans/logical/command.hpp"
#include "lemo/catalyst/plans/logical/supports_subquery.hpp"
#include "lemo/catalyst/expressions/unevaluable.hpp"
#include "lemo/catalyst/catalog/table_write_privilege.hpp"
namespace lemo::catalyst {
// Permanent predicate-bearing command structures only. No parser registration,
// assignment coercion/rewrite or write execution is installed here; metadata
// alignment predicates do not install the source assignment rewrite rule.
class Assignment final : public BinaryLike<Unevaluable> {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; };
    friend struct NodeFactory<Assignment>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr key, Ptr value) {
        return {capture_origin(), prepare_children(access, {key, value})};
    }
public:
    Assignment(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : BinaryLike(access, std::move(args.origin), std::move(args.children)) {}
    Ptr key() const { return left(); }
    Ptr value() const { return right(); }
    bool nullable() const override { return false; }
    duckdb::LogicalType data_type() const override { throw std::logic_error("unresolved Assignment nullable"); }
    std::string node_name() const override { return "Assignment"; }
    std::string sql() const override { return key()->sql() + " = " + value()->sql(); }
    std::string arg_string(int32_t) const override { return {}; }
    std::string simple_string(int32_t) const override;
    std::string code_arguments() const override { return key()->as_code() + ", " + value()->as_code(); }
    JsonFields json_fields() const override { return {{"key", key()->to_json()}, {"value", value()->to_json()}}; }
protected:
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 2) throw std::invalid_argument("Assignment child arity");
        auto access = CurrentAccess::get(); return NodeFactory<Assignment>::make(access, children.at(0), children.at(1));
    }
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
enum class MergeActionKind { Delete, Update, UpdateStar, Insert, InsertStar };
template<MergeActionKind> class MergeActionNode;
class MergeAction : public Unevaluable {
public:
    using Assignments = std::vector<PlanningBorrow<const Assignment>>;
    virtual std::optional<Ptr> condition() const = 0;
    virtual Assignments assignments() const { return {}; }
    virtual PlanningBorrow<const MergeAction> with_condition(std::optional<Ptr>) const = 0;
    bool nullable() const override { return false; }
    duckdb::LogicalType data_type() const override { throw std::logic_error("unresolved MergeAction dataType"); }
    std::string simple_string(int32_t) const override;
private:
    template<MergeActionKind> friend class MergeActionNode;
    MergeAction(PlanningOwnerAccess &access, PreparedOrigin &&origin) noexcept : Unevaluable(access, std::move(origin)) {}
};
// Five distinct C++ types share only the immutable condition/assignment shape.
template<MergeActionKind Kind> class MergeActionNode final : public MergeAction {
    static_assert(Kind == MergeActionKind::Delete || Kind == MergeActionKind::Update || Kind == MergeActionKind::UpdateStar ||
        Kind == MergeActionKind::Insert || Kind == MergeActionKind::InsertStar, "only source sealed MergeAction kinds are supported");
    using Stored = std::vector<cppgc::Member<const Expression>>;
    struct GCArgs { PreparedOrigin origin; std::tuple<bool, Stored> fields; };
    friend struct NodeFactory<MergeActionNode<Kind>>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::optional<Ptr> condition, Assignments assignments = {}) {
        if constexpr (Kind != MergeActionKind::Update && Kind != MergeActionKind::Insert)
            if (!assignments.empty()) throw std::invalid_argument("this merge action has no assignments");
        Stored fields;
        if (condition) {
            if (!*condition) throw std::invalid_argument("missing merge action condition");
            fields.push_back(access.member(*condition));
        }
        for (const auto &assignment : assignments) {
            if (!assignment) throw std::invalid_argument("missing merge action assignment");
            fields.push_back(access.member(assignment));
        }
        return {capture_origin(), {bool(condition), std::move(fields)}};
    }
public:
    MergeActionNode(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : MergeAction(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.template get<1>()); }
    std::optional<Ptr> condition() const override {
        return fields_.template get<0>() ? std::optional<Ptr>{children()[0]} : std::nullopt;
    }
    Assignments assignments() const override {
        auto access = CurrentAccess::get(); Assignments result;
        for (size_t i = size_t(fields_.template get<0>()); i < children().size(); ++i)
            result.push_back(access.cast<const Assignment>(children()[i]));
        return result;
    }
    PlanningBorrow<const MergeAction> with_condition(std::optional<Ptr> condition) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<MergeActionNode<Kind>>::make(access, condition, assignments());
    }
    bool resolved() const override {
        if constexpr (Kind == MergeActionKind::UpdateStar || Kind == MergeActionKind::InsertStar) return false;
        return MergeAction::resolved();
    }
    std::string node_name() const override {
        if constexpr (Kind == MergeActionKind::Delete) return "DeleteAction";
        if constexpr (Kind == MergeActionKind::Update) return "UpdateAction";
        if constexpr (Kind == MergeActionKind::UpdateStar) return "UpdateStarAction";
        if constexpr (Kind == MergeActionKind::Insert) return "InsertAction";
        return "InsertStarAction";
    }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override {
        const auto predicate = condition();
        std::string result = predicate ? "Some(" + (*predicate)->as_code() + ')' : "None";
        if constexpr (Kind == MergeActionKind::Update || Kind == MergeActionKind::Insert) {
            result += ",[";
            bool first = true;
            for (auto assignment : assignments()) { if (!first) result += ','; first = false; result += assignment->as_code(); }
            result += ']';
        }
        return result;
    }
    JsonFields json_fields() const override {
        const auto predicate = condition();
        JsonFields result{{"condition", predicate ? (*predicate)->to_json() : "null"}};
        if constexpr (Kind == MergeActionKind::Update || Kind == MergeActionKind::Insert) {
            std::string values = "[";
            for (auto assignment : assignments()) { if (values.size() > 1) values += ','; values += assignment->to_json(); }
            result.push_back({"assignments", values + ']'});
        }
        return result;
    }
    void Trace(cppgc::Visitor *visitor) const override { MergeAction::Trace(visitor); fields_.Trace(visitor); }
protected:
    Ptr copy_with_children(Children children) const override {
        if (children.size() != this->children().size()) throw std::invalid_argument("merge action child arity");
        auto access = CurrentAccess::get(); Assignments assignments;
        for (size_t i = size_t(fields_.template get<0>()); i < children.size(); ++i) {
            auto assignment = access.cast<const Assignment>(children[i]);
            if (!assignment) throw std::invalid_argument("merge action requires Assignment");
            assignments.push_back(assignment);
        }
        return NodeFactory<MergeActionNode<Kind>>::make(access,
            fields_.template get<0>() ? std::optional<Ptr>{children[0]} : std::nullopt, std::move(assignments));
    }
    bool same_parameters(const Expression &other) const override {
        return fields_.template get<0>() == static_cast<const MergeActionNode<Kind> &>(other).fields_.template get<0>();
    }
    size_t parameter_hash() const override { return fields_.template get<0>(); }
private:
    PlanningFields<bool, Stored> fields_;
};
using DeleteAction = MergeActionNode<MergeActionKind::Delete>;
using UpdateAction = MergeActionNode<MergeActionKind::Update>;
using UpdateStarAction = MergeActionNode<MergeActionKind::UpdateStar>;
using InsertAction = MergeActionNode<MergeActionKind::Insert>;
using InsertStarAction = MergeActionNode<MergeActionKind::InsertStar>;
class UpdateTable final : public UnaryCommand, public SupportsSubquery {
    using Stored = std::vector<cppgc::Member<const Assignment>>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<Stored, cppgc::Member<const Expression>, std::optional<bool>, std::optional<bool>> fields; };
    friend struct NodeFactory<UpdateTable>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr table, MergeAction::Assignments assignments,
            std::optional<Expression::Ptr> condition) {
        Stored stored;
        for (const auto &assignment : assignments) {
            if (!assignment) throw std::invalid_argument("missing update assignment");
            stored.push_back(access.member(assignment));
        }
        if (condition && !*condition) throw std::invalid_argument("missing update condition");
        return {capture_origin(), prepare_children(access, {table}),
            {std::move(stored), access.member(condition.value_or(Expression::Ptr{})), std::nullopt, std::nullopt}};
    }
public:
    UpdateTable(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Ptr table() const { return child(); }
    MergeAction::Assignments assignments() const {
        auto access = CurrentAccess::get(); return FieldRead<Stored>::read(access, fields_.get<0>());
    }
    std::optional<Expression::Ptr> condition() const {
        auto value = CurrentAccess::get().local(fields_.get<1>());
        return value ? std::optional<Expression::Ptr>{value} : std::nullopt;
    }
    bool aligned() const;
    bool rewritable() const;
    bool skip_schema_resolution() const;
    std::string node_name() const override { return "UpdateTable"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override {
        const auto assignments = this->assignments(); Expressions result(assignments.begin(), assignments.end());
        if (condition()) result.push_back(*condition()); return result;
    }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("UpdateTable child arity");
        auto access = CurrentAccess::get(); return NodeFactory<UpdateTable>::make(access, children.at(0), assignments(), condition());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size() != assignments().size() + size_t(bool(condition()))) throw std::invalid_argument("update expression arity");
        auto access = CurrentAccess::get(); MergeAction::Assignments assignments;
        for (size_t i = 0; i < this->assignments().size(); ++i) {
            const auto assignment = access.cast<const Assignment>(expressions[i]);
            if (!assignment) throw std::invalid_argument("update requires Assignment");
            assignments.push_back(assignment);
        }
        return NodeFactory<UpdateTable>::make(access, table(), std::move(assignments),
            condition() ? std::optional<Expression::Ptr>{expressions.back()} : std::nullopt);
    }
    bool same_parameters(const LogicalPlan &other) const override {
        const auto &update = static_cast<const UpdateTable &>(other);
        if (bool(condition()) != bool(update.condition()) || assignments().size() != update.assignments().size()) return false;
        const auto fields = expression_arguments(), others = update.expression_arguments();
        for (size_t i = 0; i < fields.size(); ++i) if (!fields[i]->fast_equals(*others[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = bool(condition());
        for (const auto &field : expression_arguments()) hash ^= field->hash_code() + 0x9e3779b9 + (hash << 6) + (hash >> 2);
        return hash;
    }
private:
    mutable PlanningFields<Stored, cppgc::Member<const Expression>, std::optional<bool>, std::optional<bool>> fields_;
};
class MergeIntoTable final : public BinaryCommand, public SupportsSubquery {
public:
    using Actions = std::vector<PlanningBorrow<const MergeAction>>;
private:
    using Stored = std::vector<cppgc::Member<const MergeAction>>;
    struct GCArgs {
        PreparedOrigin origin; PreparedChildren children;
        std::tuple<cppgc::Member<const Expression>, Stored, Stored, Stored, bool, std::optional<bool>, std::optional<bool>> fields;
    };
    friend struct NodeFactory<MergeIntoTable>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr target, Ptr source, Expression::Ptr condition,
            Actions matched, Actions not_matched, Actions not_matched_by_source, bool schema_evolution) {
        if (!condition) throw std::invalid_argument("missing merge condition");
        const auto store = [&](const Actions &actions) {
            Stored result;
            for (const auto &action : actions) {
                if (!action) throw std::invalid_argument("missing merge action");
                result.push_back(access.member(action));
            }
            return result;
        };
        return {capture_origin(), prepare_children(access, {target, source}),
            {access.member(condition), store(matched), store(not_matched), store(not_matched_by_source), schema_evolution, std::nullopt, std::nullopt}};
    }
public:
    MergeIntoTable(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : BinaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Ptr target_table() const { return left(); }
    Ptr source_table() const { return right(); }
    Expression::Ptr merge_condition() const { return CurrentAccess::get().local(fields_.get<0>()); }
    Actions matched_actions() const { auto access = CurrentAccess::get(); return FieldRead<Stored>::read(access, fields_.get<1>()); }
    Actions not_matched_actions() const { auto access = CurrentAccess::get(); return FieldRead<Stored>::read(access, fields_.get<2>()); }
    Actions not_matched_by_source_actions() const { auto access = CurrentAccess::get(); return FieldRead<Stored>::read(access, fields_.get<3>()); }
    bool with_schema_evolution() const { return fields_.get<4>(); }
    bool aligned() const;
    bool rewritable() const;
    bool duplicate_resolved() const { return target_table()->output_set().intersect(source_table()->output_set()).empty(); }
    bool skip_schema_resolution() const;
    static std::vector<TableWritePrivilege> get_write_privileges(const Actions &, const Actions &, const Actions &);
    std::string node_name() const override { return "MergeIntoTable"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *visitor) const override { BinaryCommand::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override {
        Expressions result{merge_condition()};
        for (const auto &actions : {matched_actions(), not_matched_actions(), not_matched_by_source_actions()})
            result.insert(result.end(), actions.begin(), actions.end());
        return result;
    }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 2) throw std::invalid_argument("MergeIntoTable child arity");
        auto access = CurrentAccess::get();
        return NodeFactory<MergeIntoTable>::make(access, children.at(0), children.at(1), merge_condition(),
            matched_actions(), not_matched_actions(), not_matched_by_source_actions(), with_schema_evolution());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size() != expression_arguments().size()) throw std::invalid_argument("merge expression arity");
        auto access = CurrentAccess::get(); size_t i = 1;
        const auto read = [&](size_t count) {
            Actions result;
            for (size_t end = i + count; i < end; ++i) {
                auto action = access.cast<const MergeAction>(expressions[i]);
                if (!action) throw std::invalid_argument("merge requires MergeAction");
                result.push_back(action);
            }
            return result;
        };
        const auto matched = read(matched_actions().size()), not_matched = read(not_matched_actions().size()),
            by_source = read(not_matched_by_source_actions().size());
        return NodeFactory<MergeIntoTable>::make(access, target_table(), source_table(), expressions[0],
            matched, not_matched, by_source, with_schema_evolution());
    }
    bool same_parameters(const LogicalPlan &other) const override {
        const auto &merge = static_cast<const MergeIntoTable &>(other);
        if (with_schema_evolution() != merge.with_schema_evolution() ||
            matched_actions().size() != merge.matched_actions().size() || not_matched_actions().size() != merge.not_matched_actions().size() ||
            not_matched_by_source_actions().size() != merge.not_matched_by_source_actions().size()) return false;
        const auto fields = expression_arguments(), others = merge.expression_arguments();
        for (size_t i = 0; i < fields.size(); ++i) if (!fields[i]->fast_equals(*others[i])) return false;
        return true;
    }
    size_t parameter_hash() const override;

private:
    mutable PlanningFields<cppgc::Member<const Expression>, Stored, Stored, Stored, bool, std::optional<bool>, std::optional<bool>> fields_;
};
} // namespace lemo::catalyst
