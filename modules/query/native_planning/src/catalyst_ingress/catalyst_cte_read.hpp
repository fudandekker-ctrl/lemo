#pragma once
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
#include "lemo/catalyst/expressions/struct_field.hpp"
#include <map>
#include <set>

namespace lemo::native_read_detail {
// Validation-only lexical environment. Bodies are checked in definition order;
// self/forward references, orphan refs and recursive plans have no native proof.
class CTEReadScope {
    using LP = catalyst::LogicalPlan::Ptr;
    using Def = execution::PlanningBorrow<const catalyst::CTERelationDef>;
    std::map<int64_t, Def> definitions_;
    std::set<int64_t> inherited_;
public:
    void inherit(const catalyst::LogicalPlan::Children &definitions) {
        for (const auto &plan : definitions) {
            const auto definition = execution::CurrentAccess::get().cast<const catalyst::CTERelationDef>(plan);
            if (!definition || !definitions_.emplace(definition->id(), definition).second)
                throw std::invalid_argument("invalid inherited native CTE definition");
            inherited_.insert(definition->id());
        }
    }

    template<class Visit, class Check>
    bool visit(const LP &node, bool before, Visit &&visit_child, Check &&check) {
        namespace c = catalyst;
        auto access = execution::CurrentAccess::get();
        if (const auto with = access.cast<const c::WithCTE>(node)) {
            check(before, "native optimizer left an unlowered WithCTE");
            const auto saved = definitions_;
            try {
                std::set<int64_t> local;
                for (const auto &definition : with->cte_defs()) {
                    check(local.insert(definition->id()).second && !definitions_.count(definition->id()),
                        "native CTE has duplicate definition identity");
                    check(definition->resolved() && !definition->is_streaming() &&
                        !definition->has_self_reference_as_cte_ref() && !definition->has_self_reference_as_union_loop_ref(),
                        "native CTE requires a resolved nonrecursive batch definition");
                    visit_child(definition->child());
                    definitions_.emplace(definition->id(), definition);
                }
                visit_child(with->plan());
            } catch (...) { definitions_ = saved; throw; }
            definitions_ = saved;
            return true;
        }
        if (const auto ref = access.cast<const c::CTERelationRef>(node)) {
            check(before || inherited_.count(ref->cte_id()), "native optimizer left an unlowered CTERelationRef");
            const auto found = definitions_.find(ref->cte_id());
            check(found != definitions_.end() && ref->resolved() && !ref->recursive() && !ref->is_streaming(),
                "native CTE reference has no visible nonrecursive definition");
            const auto source = found->second->output(), output = ref->output();
            check(source.size() == output.size(), "native CTE reference output width differs from definition");
            for (size_t i = 0; i < output.size(); ++i)
                check(output[i] && source[i] && output[i]->data_type().EqualsIncludingCollation(source[i]->data_type()) &&
                    c::same_type_annotations(output[i]->type_annotations(), source[i]->type_annotations()) &&
                    output[i]->nullable() == source[i]->nullable(),
                    "native CTE reference output type differs from definition");
            return true;
        }
        check(!access.cast<const c::CTERelationDef>(node), "native CTE definition has no lexical WithCTE owner");
        return false;
    }
};
} // namespace lemo::native_read_detail
