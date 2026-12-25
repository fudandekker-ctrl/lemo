#pragma once

#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <iterator>
#include <stdexcept>
#include <string>
#include <string_view>
#include <variant>

namespace duckdb { class Connection; }
namespace lemo::binding_detail {
// An empty map forwards all logical arguments. Explicit maps are immutable
// registry data. Each input is moved exactly once, including nullable inputs.
struct InputSlot { size_t index; };
struct FixedText { std::string_view value; };
using ScalarArgument = std::variant<InputSlot, FixedText>;
using ScalarInputs = duckdb::vector<duckdb::unique_ptr<duckdb::Expression>>;

// Used by the fixed-escape Like and MultiLike nodes. All pattern
// primitives select from the same physical registry as expression ESCAPE.
duckdb::unique_ptr<duckdb::Expression> bind_pattern_kernel(duckdb::Connection &, ScalarInputs, bool negated);

class ScalarArgumentMap {
public:
    constexpr ScalarArgumentMap() = default;

    template<auto &Positions>
    static constexpr ScalarArgumentMap from() {
        return ScalarArgumentMap(Positions, std::size(Positions));
    }

    constexpr bool identity() const { return !positions_; }
    constexpr bool valid_for(size_t arity) const {
        if (!positions_) return true;
        size_t inputs = 0;
        for (size_t i = 0; i < size_; ++i) {
            const auto *slot = std::get_if<InputSlot>(&positions_[i]);
            if (!slot) continue;
            if (slot->index >= arity) return false;
            for (size_t j = 0; j < i; ++j) {
                const auto *previous = std::get_if<InputSlot>(&positions_[j]);
                if (previous && previous->index == slot->index) return false;
            }
            ++inputs;
        }
        return inputs == arity;
    }

    constexpr size_t physical_arity(size_t arity) const { return positions_ ? size_ : arity; }

    ScalarArgument source_at(size_t index) const {
        if (positions_ && index >= size_) throw std::out_of_range("physical scalar argument index");
        return positions_ ? positions_[index] : ScalarArgument{InputSlot{index}};
    }

    ScalarInputs apply(ScalarInputs inputs) const {
        if (!valid_for(inputs.size())) throw std::invalid_argument("invalid scalar argument mapping");
        for (const auto &input : inputs)
            if (!input) throw std::invalid_argument("missing scalar argument");
        if (!positions_) return inputs;
        // Inserting constants preserves evaluation order. A permutation
        // must not move an observable expression ahead of another input.
        size_t next = 0;
        for (size_t i = 0; i < size_; ++i) {
            const auto *slot = std::get_if<InputSlot>(&positions_[i]);
            if (!slot || slot->index == next++) continue;
            for (const auto &input : inputs)
                if (input->CanThrow() || input->IsVolatile() || !input->IsConsistent())
                    throw std::invalid_argument("cannot reorder observable scalar arguments");
            break;
        }
        ScalarInputs result;
        result.reserve(size_);
        for (size_t i = 0; i < size_; ++i) {
            if (const auto *slot = std::get_if<InputSlot>(&positions_[i])) {
                result.push_back(std::move(inputs[slot->index]));
            } else {
                const auto value = std::get<FixedText>(positions_[i]).value;
                result.push_back(duckdb::make_uniq<duckdb::BoundConstantExpression>(duckdb::Value(std::string(value))));
            }
        }
        return result;
    }

    // Called on slot templates before use and after deserialization, never
    // on user expressions. The provider also qualifies the overload and types.
    bool matches(const ScalarInputs &children, size_t arity) const {
        if (!valid_for(arity) || children.size() != physical_arity(arity)) return false;
        for (size_t i = 0; i < children.size(); ++i) {
            const auto source = source_at(i);
            if (const auto *slot = std::get_if<InputSlot>(&source)) {
                const auto *ref = dynamic_cast<const duckdb::BoundReferenceExpression *>(children[i].get());
                if (!ref || ref->Index() != slot->index) return false;
            } else {
                const auto *literal = dynamic_cast<const duckdb::BoundConstantExpression *>(children[i].get());
                if (!literal || !literal->GetReturnType().EqualsIncludingCollation(duckdb::LogicalType::VARCHAR) ||
                        literal->GetValue().IsNull() ||
                        literal->GetValue().GetValue<std::string>() != std::get<FixedText>(source).value) return false;
            }
        }
        return true;
    }

private:
    constexpr ScalarArgumentMap(const ScalarArgument *positions, size_t size) : positions_(positions), size_(size) {}
    const ScalarArgument *positions_ = nullptr;
    size_t size_ = 0;
};
} // namespace lemo::binding_detail
