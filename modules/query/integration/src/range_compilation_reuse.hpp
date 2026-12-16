#pragma once

#include "lemo/spark_task/native_rdd_planning.hpp"
#include <map>

namespace lemo::native_rdd_execution_detail {

// Reuse only compiled regions. Every Job builds and validates its own execution DAG.
class RangeCompilationReuse final {
public:
    enum class Scope { Range, PreparedExchange };
    explicit RangeCompilationReuse(Scope scope = Scope::Range) : scope_(scope) {}

    template<class Compile>
    NativeRDDCompiledRegion compile(const NativeBatchPlanningRDD::Ptr &root,
        const std::optional<NativeRDDRegionSelection> &selection, const Schema &schema, Compile &&build) {
        auto access = execution::CurrentAccess::get();
        if (selection) for (const auto &input : selection->inputs)
            if (input.prepared_layout) (void)prepare_native_rdd_input_layout(input);
        if (selection && !access.same_identity(selection->root, root)) return build();
        const auto key = access.identity_hash(root);
        if (!recording_ || scope_ == Scope::PreparedExchange) {
            const auto candidates = entries_.equal_range(key);
            for (auto it = candidates.first; it != candidates.second; ++it) {
                const auto &entry = it->second;
                if (entry.schema != schema || !access.matches_identity(entry.root, root) ||
                    entry.selected != bool(selection) || (selection && !matches(access, entry.inputs, selection->inputs)))
                    continue;
                ++hits_;
                return {entry.computation, entry.source_port, entry.ports,
                    scope_ == Scope::Range ? access.borrow(entry.layout_root) : access.local(entry.layout_member)};
            }
            if (!recording_) return build();
        }

        auto result = build();
        if (result.output_layout && entries_.size() < 512) {
            std::vector<Input> inputs;
            if (selection) {
                for (const auto &input : selection->inputs) {
                    inputs.push_back({access.identity_key(input.boundary), access.identity_key(input.owner),
                        input.storage_schema, input.role});
                }
            }
            Entry entry{access.identity_key(root), bool(selection), schema, std::move(inputs),
                result.computation, result.source_port, result.ports, {}, {}};
            if (scope_ == Scope::Range) entry.layout_root = access.export_root(result.output_layout);
            else entry.layout_member = access.member(result.output_layout);
            entries_.emplace(key, std::move(entry));
        }
        return result;
    }

    void Trace(cppgc::Visitor *visitor) const {
        for (const auto &entry : entries_) visitor->Trace(entry.second.layout_member);
    }

    bool prepares_exchange() const { return scope_ == Scope::PreparedExchange; }
    size_t hits() const { return hits_; }
    bool empty() const { return entries_.empty(); }
    void finish_preparation() { recording_ = false; }
    void clear() { entries_.clear(); hits_ = 0; recording_ = true; }

private:
    struct Input {
        execution::PlanningObjectIdentity boundary, owner;
        std::optional<Schema> schema;
        NativeRDDRegionInputRole role;
    };
    struct Entry {
        execution::PlanningObjectIdentity root;
        bool selected;
        Schema schema;
        std::vector<Input> inputs;
        std::shared_ptr<const TaskComputationBase> computation;
        uint32_t source_port;
        std::vector<NativeRDDTaskPortBinding> ports;
        execution::PlanningRoot<const NativeRDDOutputLayout> layout_root;
        cppgc::Member<const NativeRDDOutputLayout> layout_member;
    };

    static bool matches(execution::PlanningOwnerAccess &access, const std::vector<Input> &saved,
        const std::vector<NativeRDDRegionInput> &current) {
        if (saved.size() != current.size()) return false;
        for (size_t i = 0; i < saved.size(); ++i) {
            if (saved[i].role != current[i].role || saved[i].schema != current[i].storage_schema ||
                !access.matches_identity(saved[i].owner, current[i].owner) ||
                !access.matches_identity(saved[i].boundary, current[i].boundary))
                return false;
        }
        return true;
    }

    std::multimap<size_t, Entry> entries_;
    Scope scope_;
    size_t hits_ = 0;
    bool recording_ = true;
};

} // namespace lemo::native_rdd_execution_detail
