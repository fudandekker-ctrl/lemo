#include "aqe_replan_fixture.hpp"
#include "lemo/cli/native_adaptive_result_action.hpp"
#include "lemo/cli/native_read_planning.hpp"
#include "lemo/cli/sql_execution.hpp"
#include "lemo/cli/fixed_sources.hpp"
#include "lemo/cli/query_preparation.hpp"
#include "lemo/cli/metadata_read_scope.hpp"
#include "lemo/execution/adaptive/adaptive_rules_holder.hpp"
#include "lemo/adaptive/materialization.hpp"
#include "lemo/adaptive/native_planning.hpp"
#include "lemo/compilation/adaptive_plan.hpp"
#include "lemo/adaptive/validated_plan.hpp"
#include "lemo/master/query_service.hpp"
#include "../../../application/src/result_journal.hpp"
#include "lemo/storage/uri.hpp"
#include "lemo/native_planning/analysis.hpp"
#include "lemo/plan/source_binding.hpp"
#include "lemo/plan/physical_types.hpp"
#include <algorithm>
#include <map>
#include <set>
#include <filesystem>
#include <fstream>
#include "lemo/common/cancelled.hpp"
#include <iostream>
#include <thread>

namespace lemo::test {
namespace fs = std::filesystem;
namespace e = execution;
namespace c = catalyst;

namespace {
void require(bool condition, const char *message) {
    if (!condition) throw std::runtime_error(message);
}

class RewriteSharedBranches final : public c::Rule<e::SparkPlan> {
    struct GCArgs {};
    friend struct c::NodeFactory<RewriteSharedBranches>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }

public:
    RewriteSharedBranches(e::PlanningOwnerAccess &access, GCArgs &&) noexcept
        : Rule(access, std::string("fixture.rewriteSharedBranches"), true) {}

    Ptr apply(const Ptr &plan) const override {
        return rewrites_ ? plan : rewrite_aqe_hash_cuts(plan, rewrites_);
    }

private:
    mutable size_t rewrites_ = 0;
};

bool dual_join_loss(PgAqeScenario scenario) {
    return scenario == PgAqeScenario::DualJoinLossFirst || scenario == PgAqeScenario::DualJoinLossSecond || scenario == PgAqeScenario::ReusedJoinLoss;
}

struct Recovery {
    fs::path root;
    PgAqeScenario scenario = PgAqeScenario::ShuffleLoss;
    size_t rejection_receipts = 0;
    std::shared_ptr<const ExecutionPlanSnapshot> rejected;

    std::map<uint32_t, std::shared_ptr<const Materialization>> selected;
    std::optional<TaskIdentity> removed;
    std::optional<TaskIdentity> original_invalidation;
    size_t producer_invalidations = 0;
    bool replayed = false;
    std::map<uint32_t, std::set<uint32_t>> branches;

    std::shared_ptr<const ExecutionPlanSnapshot> installed_result;
    std::shared_ptr<const ExecutionPlanSnapshot> original;
    std::optional<uint32_t> shared_producer;
    size_t result_preparations = 0;
    std::optional<bool> direct_join_receipt;
    bool direct_join_prepared = false;
    std::optional<uint32_t> dual_middle;
    std::set<uint32_t> dual_inputs;
    bool reused_source_fenced = false;

    void lose_dual_input(const ExecutionPlanSnapshot &installed) {
        if (removed) return;
        for (const auto &middle : installed.plan().stages) {
            if (middle.id == installed.plan().result_stage || middle.shuffle_reads.size() != 1 ||
                    middle.shuffle_reads[0].inputs.size() != 2 || middle.shuffle_reads[0].revision != 1) continue;
            const auto &inputs = middle.shuffle_reads[0].inputs;
            const auto side = scenario == PgAqeScenario::DualJoinLossSecond ? 1u : 0u;
            uint32_t victim=0;
            for (size_t i=0;i<inputs.size();++i)
                for (const auto &producer : installed.plan().stages)
                    for (const auto &exchange : producer.exchanges) if (exchange.id == inputs[i].exchange) {
                        dual_inputs.insert(producer.id);
                        if (i==side) victim=producer.id;
                    }
            require(dual_inputs.size()==(scenario == PgAqeScenario::ReusedJoinLoss ? 1u : 2u) && selected.count(victim),"dual Join needs both current selected input domains");
            for (const auto &manifest : selected.at(victim)->blocks.producers)
                for (const auto &file : manifest->outputs) {
                    if (!file.rows || !file.bytes || !remove_worker_output(*manifest,file)) continue;
                    removed=manifest->identity;dual_middle=middle.id;
                    return;
                }
            throw std::runtime_error("dual Join input has no nonempty selected Worker file");
        }
    }

    void report_installed_branches(const ExecutionPlanSnapshot &base, const ExecutionPlanSnapshot &installed) {
        const auto ready = root / "aqe-post-install-ready";
        if (fs::exists(ready)) return;
        std::set<uint32_t> original;
        for (const auto &stage : base.plan().stages) original.insert(stage.id);
        std::map<uint32_t, std::set<uint32_t>> readers;
        for (const auto &stage : installed.plan().stages) {
            if (original.count(stage.id)) continue;
            for (const auto &task : stage.tasks)
                for (const auto &input : task.inputs)
                    if (input.producer && selected.count(input.producer->stage_id) &&
                            original.count(input.producer->stage_id))
                        readers[input.producer->stage_id].insert(stage.id);
        }
        for (const auto &[producer, branches] : readers) {
            if (branches.size() != 2) continue;
            if (scenario == PgAqeScenario::ResultRetentionLoss || scenario == PgAqeScenario::ResultReadLoss ||
                    scenario == PgAqeScenario::SiblingOrder) {
                shared_producer = producer;
                for (const auto &stage : installed.plan().stages)
                    if (branches.count(stage.id))
                        for (const auto &task : stage.tasks) this->branches[stage.id].insert(task.id);
                if (scenario != PgAqeScenario::SiblingOrder) return;
            }
            const auto temporary = root / "aqe-post-install-ready.tmp";
            std::ofstream out(temporary);
            out << installed.query() << ' ' << producer;
            for (const auto branch : branches) out << ' ' << branch;
            out << std::endl;
            out.close();
            require(bool(out), "could not record installed shared Shuffle branches");
            fs::rename(temporary, ready);
            return;
        }
    }

    bool remove_worker_output(const ResultManifest &manifest, const OutputFile &file) const {
        for (const auto *worker : {"worker", "native-worker"}) {
            for (const auto &session : fs::directory_iterator(root / worker / "tmp")) {
                const auto path = session.path() / "tasks" / remote_task_key(manifest.identity) /
                    "output" / output_file_name(file.port, file.partition);
                if (!fs::is_regular_file(path)) continue;
                require(fs::remove(path), "could not remove selected Worker output");
                return true;
            }
        }
        return false;
    }

    void lose_result(const Materialization &current) {
        if (!installed_result || removed || current.statistics.stage_id != installed_result->plan().result_stage) return;
        require(current.statistics.selected.size() > 1, "retention fixture requires multiple selected Result partitions");
        for (const auto &manifest : current.blocks.producers) {
            for (const auto &file : manifest->outputs) {
                if (file.port != installed_result->plan().result_port || !file.rows || !file.bytes) continue;
                if (!remove_worker_output(*manifest, file)) continue;
                removed = manifest->identity;
                return;
            }
        }
        throw std::runtime_error("installed Result has no removable nonempty Worker output");
    }

    void lose_output(const ExecutionPlan &base, const ExecutionPlan &installed) {
        if (removed) return;
        std::set<uint32_t> original;
        for (const auto &stage : base.stages) original.insert(stage.id);
        std::map<uint32_t, std::set<uint32_t>> readers;
        for (const auto &stage : installed.stages) {
            if (original.count(stage.id)) continue;
            for (const auto &task : stage.tasks)
                for (const auto &input : task.inputs)
                    if (input.producer && original.count(input.producer->stage_id))
                        readers[input.producer->stage_id].insert(stage.id);
        }
        for (const auto &[producer, changed] : readers) {
            auto materialization = selected.find(producer);
            if (changed.size() != 2 || materialization == selected.end()) continue;
            std::vector<uint32_t> maps;
            std::vector<const PlanStage *> consumers;
            for (const auto &stage : installed.stages) {
                if (stage.id == producer)
                    for (const auto &task : stage.tasks) maps.push_back(task.id);
                if (changed.count(stage.id)) consumers.push_back(&stage);
            }
            std::sort(maps.begin(), maps.end());
            for (const auto &manifest : materialization->second->blocks.producers) {
                const auto map = std::lower_bound(maps.begin(), maps.end(), manifest->identity.task_id);
                require(map != maps.end() && *map == manifest->identity.task_id, "selected map is absent from retained producer");
                const auto slot = static_cast<uint32_t>(map - maps.begin());
                for (const auto &file : manifest->outputs) {
                    if (!file.rows || !file.bytes) continue;
                    const auto reads_file = [&](const PlanStage *stage) {
                        for (const auto &task : stage->tasks)
                            for (const auto &input : task.inputs) {
                                if (!input.producer || input.producer->stage_id != manifest->identity.stage_id ||
                                        input.producer->port != file.port) continue;
                                if (input.shuffle) {
                                    if (input.shuffle->map_begin <= slot && slot < input.shuffle->map_end &&
                                            input.producer->partition <= file.partition &&
                                            file.partition < input.shuffle->bucket_end) return true;
                                } else if (input.producer->partition == file.partition &&
                                        input.producer->task_id == manifest->identity.task_id) return true;
                            }
                        return false;
                    };
                    if (!std::all_of(consumers.begin(), consumers.end(), reads_file)) continue;
                    if (!remove_worker_output(*manifest, file)) continue;
                    removed = manifest->identity;
                    for (const auto *stage : consumers)
                        for (const auto &task : stage->tasks) branches[stage->id].insert(task.id);
                    return;
                }
            }
            throw std::runtime_error("retained shared Shuffle has no selected file-backed output");
        }
    }
};

class RecoveryRevision final : public NativeAdaptiveRevisionDriver {
public:
    RecoveryRevision(std::unique_ptr<NativeAdaptiveRevisionDriver> next, std::shared_ptr<Recovery> recovery)
        : next_(std::move(next)), recovery_(std::move(recovery)) {}

    bool needs_result_admission() const override { return next_->needs_result_admission(); }
    void set_replanning_enabled(bool enabled) override { next_->set_replanning_enabled(enabled); }
    void completed(uint32_t stage, std::shared_ptr<const Materialization> result) override {
        recovery_->selected[stage] = result;
        next_->completed(stage, std::move(result));
    }
    void invalidated(const TaskIdentity &task) override {
        if (recovery_->removed && task.stage_id == recovery_->removed->stage_id) {
            ++recovery_->producer_invalidations;
            if (task == *recovery_->removed) recovery_->original_invalidation = task;
        }
        recovery_->selected.erase(task.stage_id);
        next_->invalidated(task);
    }
    bool result_submitted(e::PlanningOwnerAccess &access, NativeAdaptiveSparkPlanExec::NativePtr controller,
            e::adaptive::StageMaterializationSubmission::Ptr result) override {
        return next_->result_submitted(access, controller, result);
    }
    std::optional<bool> take_result_admission() override {
        auto receipt = next_->take_result_admission();
        if (recovery_->scenario == PgAqeScenario::DirectJoin && recovery_->direct_join_prepared && receipt)
            recovery_->direct_join_receipt = receipt;
        return receipt;
    }
    e::SparkPlan::Ptr result_fallback(e::PlanningOwnerAccess &access) const override {
        return next_->result_fallback(access);
    }
    std::unique_ptr<SourceAdaptiveRevision> prepare(e::PlanningOwnerAccess &access,
            NativeAdaptiveSparkPlanExec::NativePtr controller, std::shared_ptr<const ExecutionPlanSnapshot> base,
            uint32_t stage, uint32_t parallelism) override {
        if (recovery_->scenario == PgAqeScenario::SiblingOrder && recovery_->installed_result &&
                stage == recovery_->installed_result->plan().result_stage) {
            for (const auto &[branch, tasks] : recovery_->branches) {
                const auto selected = recovery_->selected.find(branch);
                require(selected != recovery_->selected.end(), "AQE prepared Result before both branches materialized");
                std::set<uint32_t> materialized;
                for (const auto &id : selected->second->statistics.selected) materialized.insert(id.task_id);
                require(materialized == tasks, "AQE prepared Result with incomplete branch materialization");
            }
            ++recovery_->result_preparations;
        }
        if (recovery_->scenario == PgAqeScenario::DirectJoin && stage == base->plan().result_stage) {
            require(recovery_->selected.size() == 2,
                "direct Join preparation must see both actual Shuffle materializations");
            recovery_->direct_join_prepared = true;
            std::cout << "PG_DIRECT_JOIN_PREPARE stage=" << stage
                << " sources=" << recovery_->selected.size()
                << " provisional_graph=" << bool(controller->provisional_replan_plan())
                << " provisional_result=" << bool(controller->provisional_result_plan()) << std::endl;
            if (fs::remove(recovery_->root / "direct-join-inject-failure"))
                throw physical::InvalidPhysicalPlan("direct Join fixture injected candidate failure");
        }
        auto candidate = next_->prepare(access, controller, base, stage, parallelism);
        if (candidate && recovery_->scenario == PgAqeScenario::ReusedJoinLoss &&
                candidate->decision.rule == AdaptiveRule::Coalesce && stage != base->plan().result_stage) {
            require(candidate->sources.size() == 1 && !candidate->decision.secondary_source,
                "reused Join must fence one materialization for both ports");
            auto stale = *candidate->sources.front();
            ++stale.generation;
            const auto &revised = candidate->decision.snapshot->plan().stages;
            const auto middle = std::find_if(revised.begin(),revised.end(),[&](const auto &value) { return value.id == stage; });
            require(middle != revised.end(),"reused Join candidate lost its consumer");
            bool refused=false;
            try {
                (void)coalesce_shuffle_reads_to_boundaries(base,stage,*candidate->sources.front(),
                    middle->shuffle_reads.front().boundaries,recovery_->original,&stale);
            } catch (const std::exception &error) {
                refused=std::string(error.what()).find("same selected materialization") != std::string::npos;
            }
            require(refused,"reused Join must reject two generations of the same source");
            recovery_->reused_source_fenced = true;
        }
        return candidate;
    }
    bool validate_prepared(e::PlanningOwnerAccess &access, NativeAdaptiveSparkPlanExec::NativePtr controller,
            std::shared_ptr<const ExecutionPlanSnapshot> base, std::shared_ptr<const ExecutionPlanSnapshot> proposed,
            SourceProposalReview *summary) override {
        if (!next_->validate_prepared(access, controller, base, proposed,summary)) return false;
        if (recovery_->scenario != PgAqeScenario::AdmissionRejection || recovery_->rejected) return true;
        std::set<uint32_t> original;
        for (const auto &stage : base->plan().stages) original.insert(stage.id);
        size_t new_stages = 0;
        for (const auto &stage : proposed->plan().stages)
            if (!original.count(stage.id)) ++new_stages;
        require(new_stages >= 2 && !recovery_->selected.empty(),
            "fixture requires an admissible graph replacement after materialization");
        recovery_->rejected = std::move(proposed);
        return false;
    }
    void finish(e::PlanningOwnerAccess &access, NativeAdaptiveSparkPlanExec::NativePtr controller,
            std::shared_ptr<const ExecutionPlanSnapshot> base,
            std::shared_ptr<const ExecutionPlanSnapshot> proposed, bool installed) override {
        if (recovery_->scenario == PgAqeScenario::SourceAdoptionFailure && installed) {
            recovery_->report_installed_branches(*base, *proposed);
            require(fs::exists(recovery_->root / "aqe-post-install-ready"),
                "source adoption failure requires two new readers of a selected Shuffle");
            recovery_->installed_result = proposed;
            throw physical::InvalidPhysicalPlan("fixture injected source adoption failure");
        }
        next_->finish(access, controller, base, proposed, installed);
        if (dual_join_loss(recovery_->scenario)) {
            if (installed) {
                recovery_->installed_result = proposed;
                recovery_->lose_dual_input(*proposed);
            }
        } else if (recovery_->scenario == PgAqeScenario::DirectJoin) {
            if (installed) recovery_->installed_result = proposed;
        } else if (recovery_->scenario == PgAqeScenario::PostInstallCancel) {
            if (installed) recovery_->report_installed_branches(*base, *proposed);
        } else if (recovery_->scenario == PgAqeScenario::ResultRetentionLoss ||
                recovery_->scenario == PgAqeScenario::ResultReadLoss || recovery_->scenario == PgAqeScenario::SiblingOrder) {
            if (installed && !recovery_->installed_result) {
                recovery_->report_installed_branches(*base, *proposed);
                require(recovery_->shared_producer.has_value(), "installed Result fixture needs two fresh shared Shuffle readers");
                recovery_->installed_result = proposed;
            }
        } else if (recovery_->scenario != PgAqeScenario::ShuffleLoss) {
            require(!installed, "PG rejection fixture unexpectedly installed a candidate");
            if (proposed == recovery_->rejected) ++recovery_->rejection_receipts;
        } else if (installed) {
            recovery_->lose_output(base->plan(), proposed->plan());
        }
    }
    void validate_result_plan(e::PlanningOwnerAccess &access, e::SparkPlan::Ptr plan) override {
        next_->validate_result_plan(access, plan);
    }
    void close(std::exception_ptr error) override { next_->close(error); }

private:
    std::unique_ptr<NativeAdaptiveRevisionDriver> next_;
    std::shared_ptr<Recovery> recovery_;
};

class RecoveryAction final : public ResultAction {
public:
    RecoveryAction(std::unique_ptr<ResultAction> next, std::shared_ptr<Recovery> recovery)
        : next_(std::move(next)), recovery_(std::move(recovery)) {}

    DeliveredQueryResult execute(NetworkCoordinator &coordinator, QueryExecutionDefinition definition,
            QueryResultDelivery delivery) override {
        const auto original = definition.plan;
        recovery_->original = original;
        if (recovery_->scenario == PgAqeScenario::ResultRetentionLoss) {
            require(delivery == QueryResultDelivery::RemotePartitions, "fixture needs actual Worker retention");
            coordinator.attach_observed_materialization([recovery = recovery_](AdaptiveMaterializationObserver &,
                    const std::shared_ptr<const Materialization> &current) {
                recovery->lose_result(*current);
            });
        }
        if (recovery_->scenario == PgAqeScenario::ShuffleLoss || dual_join_loss(recovery_->scenario)) {
            coordinator.attach_observed_materialization([recovery = recovery_](AdaptiveMaterializationObserver &observer,
                    const std::shared_ptr<const Materialization> &current) {
                if (!recovery->original_invalidation || recovery->replayed ||
                        current->statistics.stage_id != recovery->original_invalidation->stage_id) return;
                const auto &old = *recovery->original_invalidation;
                const auto replacement = std::find_if(current->statistics.selected.begin(), current->statistics.selected.end(),
                    [&](const auto &id) { return id.query_id == old.query_id && id.stage_id == old.stage_id &&
                        id.task_id == old.task_id && id.attempt_id > old.attempt_id; });
                require(replacement != current->statistics.selected.end(), "shared Shuffle has not selected the replacement map");
                const auto is_current = [&] {
                    const auto selected = recovery->selected.find(old.stage_id);
                    return selected != recovery->selected.end() && selected->second == current;
                };
                require(is_current(), "source revision driver did not observe the replacement Shuffle");
                const auto invalidations = recovery->producer_invalidations;
                observer.invalidated(old, "fixture replay of the old shared Shuffle invalidation");
                require(recovery->producer_invalidations == invalidations && is_current(),
                    "stale invalidation revoked the current source Shuffle");
                recovery->replayed = true;
            });
        }
        if (recovery_->scenario == PgAqeScenario::InstallAbort || recovery_->scenario == PgAqeScenario::InstallCancel) {
            coordinator.attach_graph_install_abort_check([recovery = recovery_, original](const ValidatedAdaptivePlan &proof) {
                if (recovery->rejected) return false;
                require(proof.graph_replacement() && proof.base() == original && !recovery->selected.empty(),
                    "fixture requires the admitted replacement of a live original graph");
                std::set<uint32_t> original_stages;
                for (const auto &stage : original->plan().stages) original_stages.insert(stage.id);
                size_t fresh = 0;
                for (const auto &stage : proof.snapshot()->plan().stages)
                    if (!original_stages.count(stage.id)) ++fresh;
                require(fresh >= 2, "fixture requires two new branch stages");
                recovery->rejected = proof.snapshot();
                if (recovery->scenario == PgAqeScenario::InstallAbort) return true;
                const auto ready = recovery->root / "aqe-install-ready";
                std::ofstream(ready).close();
                const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(20);
                while (!fs::exists(recovery->root / "aqe-install-release")) {
                    require(std::chrono::steady_clock::now() < deadline, "PG did not release the AQE cancellation gate");
                    std::this_thread::sleep_for(std::chrono::milliseconds(5));
                }
                return false;
            });
        }
        DeliveredQueryResult result;
        try {
            result = next_->execute(coordinator, std::move(definition), delivery);
        } catch (const physical::InvalidPhysicalPlan &) {
            if (recovery_->scenario == PgAqeScenario::SourceAdoptionFailure && recovery_->installed_result) {
                size_t attempts = 0;
                for (const auto &attempt : coordinator.attempts()) {
                    const auto &id = attempt.identity;
                    if (id.query_id != coordinator.query_id()) continue;
                    ++attempts;
                    require(recovery_->selected.count(id.stage_id) && id.attempt_id == 0 &&
                        attempt.state == "selected", "source adoption failure dispatched or retried a task");
                }
                require(attempts > 0, "source adoption failure fixture did not materialize a Shuffle");
                std::cout << "PG_SHARED_GRAPH_SOURCE_ADOPTION_FAILED query=" << coordinator.query_id() << std::endl;
            }
            throw;
        } catch (const Cancelled &) {
            if (recovery_->scenario == PgAqeScenario::InstallCancel) {
                require(recovery_->rejected && recovery_->rejection_receipts == 0,
                    "PG must cancel at the graph commit gate without an installation receipt");
                size_t attempts = 0;
                for (const auto &attempt : coordinator.attempts()) {
                    const auto &id = attempt.identity;
                    if (id.query_id != coordinator.query_id()) continue;
                    ++attempts;
                    require(recovery_->selected.count(id.stage_id) && id.attempt_id == 0 &&
                        attempt.state == "selected", "dispatch or retry advanced past the cancellation gate");
                }
                require(attempts > 0, "cancellation fixture must observe materialized Shuffle attempts");
                std::cout << "PG_SHARED_GRAPH_INSTALL_CANCELLED dispatch_past_gate=0 retries=0" << std::endl;
            }
            throw;
        }
        require(recovery_->scenario != PgAqeScenario::InstallCancel && recovery_->scenario != PgAqeScenario::PostInstallCancel,
            "cancelled PG graph published a result");
        require(recovery_->scenario != PgAqeScenario::SourceAdoptionFailure,
            "failed source adoption published a result");
        if (dual_join_loss(recovery_->scenario)) {
            require(recovery_->scenario != PgAqeScenario::ReusedJoinLoss || recovery_->reused_source_fenced,
                "reused Join must exercise the unique materialization and generation fence");
            require(recovery_->removed && recovery_->dual_middle && recovery_->replayed,
                "dual Join recovery must select a replacement and reject a stale invalidation");
            const auto &lost=*recovery_->removed;
            size_t map_retries=0, selected_middle=0;
            bool fetched=false,repaired=false;
            for (const auto &attempt : coordinator.attempts()) {
                const auto &id=attempt.identity;
                if (id.query_id!=coordinator.query_id()) continue;
                fetched |= id.stage_id==*recovery_->dual_middle && attempt.state=="fetch_failed";
                selected_middle += id.stage_id==*recovery_->dual_middle && attempt.state=="selected";
                if (!recovery_->dual_inputs.count(id.stage_id) || !id.attempt_id) continue;
                ++map_retries;
                repaired |= id.stage_id==lost.stage_id && id.task_id==lost.task_id &&
                    id.attempt_id==lost.attempt_id+1 && attempt.state=="selected";
            }
            require(fetched && repaired && map_retries==1 && selected_middle==1,
                "dual Join must restore both aligned reads and retry only the missing upstream map");
            std::cout << "PG_DUAL_JOIN_RECOVERY query=" << coordinator.query_id()
                << " middle=" << *recovery_->dual_middle << " lost_source=" << lost.stage_id
                << " map_retries=" << map_retries << " stale_ignored=" << recovery_->replayed
                << " selected_middle=" << selected_middle << std::endl;
            return result;
        }
        if (recovery_->scenario == PgAqeScenario::DirectJoin) {
            require(recovery_->direct_join_prepared && recovery_->direct_join_receipt && recovery_->installed_result,
                "direct Join did not finish its post-materialization decision and install the source graph");
            const auto &effective = recovery_->installed_result;
            const auto &plan = effective->plan();
            size_t result_tasks = 0;
            for (const auto &attempt : coordinator.attempts()) {
                const auto &id = attempt.identity;
                if (id.query_id != coordinator.query_id()) continue;
                require(id.attempt_id == 0, "direct Join unexpectedly retried a Task");
                if (id.stage_id == plan.result_stage && attempt.state == "selected") ++result_tasks;
            }
            const auto stage = std::find_if(plan.stages.begin(), plan.stages.end(),
                [&](const auto &value) { return value.id == plan.result_stage; });
            require(stage != plan.stages.end() && result_tasks == stage->tasks.size(),
                "direct Join did not select the effective Result task domain");
            std::ofstream blocks(recovery_->root / "direct-join-expected-blocks.txt");
            for (const auto &task : stage->tasks) {
                require(task.inputs.size() == 2, "direct Join needs two Shuffle input domains");
                for (const auto &input : task.inputs) {
                    require(input.producer && input.shuffle, "direct Join requires actual shared-map read descriptors");
                    const auto &source = recovery_->selected.at(input.producer->stage_id);
                    const auto &read = *input.shuffle;
                    require(read.map_begin == 0 && read.map_end == source->statistics.selected.size(),
                        "direct Join fixture expects the complete mapper domain");
                    for (const auto &map : source->blocks.producers)
                        for (const auto &file : map->outputs)
                            if (file.port == input.producer->port && file.rows && file.bytes &&
                                    file.partition >= input.producer->partition && file.partition < read.bucket_end)
                                blocks << task.id << ' ' << map->identity.stage_id << ' ' << map->identity.task_id
                                    << ' ' << map->identity.attempt_id << ' ' << file.partition << '\n';
                }
            }
            blocks.close();
            require(bool(blocks), "could not record the effective EP Shuffle blocks");
            std::cout << "PG_DIRECT_JOIN_AQE query=" << coordinator.query_id()
                << " result_stage=" << plan.result_stage << " original=" << original->sha256()
                << " effective=" << effective->sha256() << " installed=" << bool(recovery_->installed_result)
                << " result_tasks=" << result_tasks << std::endl;
            return result;
        }
        if (recovery_->scenario == PgAqeScenario::ResultReadLoss || recovery_->scenario == PgAqeScenario::SiblingOrder) {
            require(recovery_->installed_result && result.remote_files.size() > 1,
                "read failure fixture needs installed graph and multiple held Result partitions");
            const auto &plan = recovery_->installed_result->plan();
            std::map<uint32_t, std::set<uint32_t>> expected = recovery_->branches, selected;
            for (const auto &stage : plan.stages)
                if (stage.id == *recovery_->shared_producer || stage.id == plan.result_stage)
                    for (const auto &task : stage.tasks) expected[stage.id].insert(task.id);
            size_t selected_tasks = 0;
            for (const auto &attempt : coordinator.attempts()) {
                const auto &id = attempt.identity;
                if (id.query_id != coordinator.query_id()) continue;
                require(id.attempt_id == 0, "read failure fixture requires an unretried published graph");
                if (attempt.state == "selected") {
                    ++selected_tasks;
                    if (expected.count(id.stage_id)) selected[id.stage_id].insert(id.task_id);
                }
            }
            require(selected == expected, "read failure fixture requires both branches and shared Shuffle to finish");
            if (recovery_->scenario == PgAqeScenario::SiblingOrder) {
                require(recovery_->result_preparations > 0, "fixture did not observe the installed Result AQE preparation");
                size_t expected_tasks = 0;
                for (const auto &[stage, tasks] : expected) {
                    (void)stage;
                    expected_tasks += tasks.size();
                }
                require(selected_tasks == expected_tasks, "fixture contains an unexpected selected Stage or duplicate task");
                std::cout << "PG_SHARED_GRAPH_SIBLING_ORDER query=" << coordinator.query_id()
                    << " result_stage=" << plan.result_stage << " preparations=" << recovery_->result_preparations
                    << " selected_tasks=" << selected_tasks << std::endl;
                return result;
            }
            std::cout << "PG_SHARED_GRAPH_RESULT_READ query=" << coordinator.query_id()
                << " result_stage=" << recovery_->installed_result->plan().result_stage
                << " shuffle_stage=" << *recovery_->shared_producer << " selected_tasks=" << selected_tasks << std::endl;
            return result;
        }
        if (recovery_->scenario == PgAqeScenario::ResultRetentionLoss) {
            require(recovery_->removed && recovery_->installed_result, "no installed Result output was removed");
            const auto &lost = *recovery_->removed;
            const auto &plan = recovery_->installed_result->plan();
            std::map<uint32_t, std::set<uint32_t>> expected = recovery_->branches, selected;
            for (const auto &stage : plan.stages)
                if (stage.id == *recovery_->shared_producer || stage.id == plan.result_stage)
                    for (const auto &task : stage.tasks) expected[stage.id].insert(task.id);
            auto replacement = lost;
            ++replacement.attempt_id;
            size_t retries = 0;
            bool invalidated = false;
            for (const auto &attempt : coordinator.attempts()) {
                const auto &id = attempt.identity;
                if (id.query_id != lost.query_id) continue;
                if (id.attempt_id > 0) {
                    require(id == replacement && attempt.state == "selected", "unexpected retry during Result retention");
                    ++retries;
                }
                if (id == lost && attempt.state == "invalidated")
                    invalidated = attempt.detail == "final result retention unavailable; DAGScheduler resubmission";
                if (attempt.state == "selected" && expected.count(id.stage_id))
                    selected[id.stage_id].insert(id.task_id);
            }
            require(invalidated && retries == 1 && selected == expected,
                "Result retention must replace only the unavailable partition and preserve both branches and shared Shuffle");
            require(std::none_of(result.remote_files.begin(), result.remote_files.end(),
                        [&](const auto &file) { return file.identity == lost; }) &&
                    std::any_of(result.remote_files.begin(), result.remote_files.end(),
                        [&](const auto &file) { return file.identity == replacement; }),
                "delivered Result lacks its replacement or still references the removed Attempt");
            std::cout << "PG_SHARED_GRAPH_RESULT_RETENTION result_retries=1 branches=2 shuffle_retries=0"
                << " stage=" << lost.stage_id << " task=" << lost.task_id << " query=" << lost.query_id << std::endl;
            return result;
        }
        if (recovery_->scenario != PgAqeScenario::ShuffleLoss) {
            require(recovery_->rejected && recovery_->rejection_receipts == 1,
                "expected one rejected graph installation receipt");
            std::map<uint32_t, std::set<uint32_t>> expected, completed;
            for (const auto &stage : original->plan().stages)
                for (const auto &task : stage.tasks) expected[stage.id].insert(task.id);
            for (const auto &attempt : coordinator.attempts()) {
                const auto &id = attempt.identity;
                if (id.query_id != coordinator.query_id()) continue;
                require(expected.count(id.stage_id) && expected.at(id.stage_id).count(id.task_id) && id.attempt_id == 0,
                    "rejected graph dispatched a new task or retried an original task");
                if (attempt.state == "selected") completed[id.stage_id].insert(id.task_id);
            }
            require(completed == expected, "original graph did not select all tasks after rejection");
            std::cout << (recovery_->scenario == PgAqeScenario::InstallAbort ?
                "PG_SHARED_GRAPH_INSTALL_ABORT" : "PG_SHARED_GRAPH_REJECTION")
                << " rejected=1 original_tasks_selected=1 retries=0" << std::endl;
            return result;
        }
        require(recovery_->removed.has_value(), "PG query did not install two changed readers of a live shared Shuffle");
        const auto &lost = *recovery_->removed;
        auto replacement = lost;
        ++replacement.attempt_id;
        size_t repairs = 0;
        bool repaired = false, fetched = false;
        std::map<uint32_t, std::set<uint32_t>> completed;
        for (const auto &attempt : coordinator.attempts()) {
            const auto &id = attempt.identity;
            if (id.query_id != lost.query_id) continue;
            if (id.stage_id == lost.stage_id && id.attempt_id > 0) {
                ++repairs;
                repaired |= id == replacement && attempt.state == "selected";
            }
            if (!recovery_->branches.count(id.stage_id)) continue;
            fetched |= attempt.state == "fetch_failed";
            if (attempt.state == "selected") completed[id.stage_id].insert(id.task_id);
        }
        require(recovery_->replayed && recovery_->producer_invalidations == 1,
            "PG recovery must replay exactly one old invalidation after selecting the replacement");
        require(repairs == 1 && repaired && fetched && completed == recovery_->branches,
            "PG recovery must retry the lost map once and select both installed branches");
        std::cout << "PG_SHARED_GRAPH_RECOVERY map_retries=" << repairs
            << " selected_branches=" << completed.size() << " stale_invalidations_replayed=1" << std::endl;
        return result;
    }

private:
    std::unique_ptr<ResultAction> next_;
    std::shared_ptr<Recovery> recovery_;
};

class RecoveryActionFactory final : public ResultActionFactory {
public:
    RecoveryActionFactory(std::shared_ptr<const ResultActionFactory> next, std::shared_ptr<Recovery> recovery)
        : next_(std::move(next)), recovery_(std::move(recovery)) {}
    std::unique_ptr<ResultAction> create() const override {
        return std::make_unique<RecoveryAction>(next_->create(), recovery_);
    }

private:
    std::shared_ptr<const ResultActionFactory> next_;
    std::shared_ptr<Recovery> recovery_;
};
} // namespace

void run_pg_aqe_recovery_master(const fs::path &root, const Endpoint &metadata, PgAqeScenario scenario) {
    const std::map<std::string,std::string> tables{{"orders","local.resident.orders"}};
    const FixedSourceResolver resolve({},tables,metadata,{},true,
        [](const std::string &) -> std::optional<std::string> {return {};});
    const FixedQuerySources sources(resolve,[](const std::string &) {},true,true);
    auto reads=std::make_shared<MetadataReadManager>(metadata);
    auto runtime = NativePlanningRuntime::create_native_safe();
    auto context = NativeSparkContext::create_native_safe(native_read_stack_call_site_capture(),
        NativeShuffleHostOptions(false, NoExternalDriverRegistration{}, {}));
    NativeReadPlanningApplication application(runtime, context);
    auto lower = [&](const NativeQuery &query, uint32_t partitions, const std::string &principal, const PlanningCheck &check) {
        auto scope=reads->create();
        try {
        auto fixed=sources(query,principal,SourceAccess::Read,check,scope);
        const bool direct_join = scenario == PgAqeScenario::DirectJoin;
        const auto policy = native_entry_options();
        native_preparation_detail::check_read_request(query, partitions, policy, !direct_join);
        auto preparation = native_preparation_detail::prepare_standard_read(
            partitions, policy, true, direct_join || dual_join_loss(scenario), !direct_join);
        // NativeReadSession reads these thresholds from the query SQLConf.
        // Keep the shared Shuffle readers eligible for the fixture's rewrite.
        preparation.conf->set_conf_string("spark.sql.autoBroadcastJoinThreshold", "-1");
        preparation.conf->set_conf_string("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1");
        auto recovery = std::make_shared<Recovery>();
        recovery->root = root;
        recovery->scenario = scenario;
        auto configure = [production = std::move(preparation.configure), recovery](e::PlanningOwnerAccess &access) {
            auto options = production(access);
            if (recovery->scenario == PgAqeScenario::DirectJoin || dual_join_loss(recovery->scenario)) {
                options.source_coalesced_aqe = true;
                if (dual_join_loss(recovery->scenario))
                    options.session.planner.join_selection.requested_strategy=e::RequestedJoinStrategy::Shuffle;
            } else {
                auto rule = c::NodeFactory<RewriteSharedBranches>::make(access);
                options.session.adaptive_rules = c::NodeFactory<e::adaptive::AdaptiveRulesHolder>::make(access,
                    e::adaptive::AdaptiveRulesHolder::PhysicalRules{rule});
            }
            options.decorate_source_revision = [recovery](NativeAdaptiveRevisionDriverFactory driver) {
                return [driver = std::move(driver), recovery](auto &owner, auto controller, auto base) {
                    return std::make_unique<RecoveryRevision>(driver(owner, controller, std::move(base)), recovery);
                };
            };
            return options;
        };
        auto execution = application.compile(query, std::move(fixed), std::move(preparation.conf), configure,
            preparation.identity, preparation.session, check, scalar_storage_schema(query.native_blocks.at(query.native_root - 1).output_schema));
        require(bool(execution.query.result_action_factory), "PG fixture requires the Spark Result action");
        execution.query.result_action_factory = std::make_shared<RecoveryActionFactory>(
            std::move(execution.query.result_action_factory), std::move(recovery));
        execution.query.lifecycle=scope;
        return std::move(execution.query);
        } catch (...) {try {scope->finish(false);}catch (...) {}throw;}
    };
    QueryConsumptionOptions consumption;
    consumption.journal=application_detail::result_journal(metadata, "master", query_result_storage_root());
    ClusterQueryService service({"127.0.0.1", 0}, "127.0.0.1", root / "master", {}, 60000, lower, consumption,
        [&](const std::vector<std::string> &names, const std::string &principal, const PlanningCheck &check) {
            return describe_source_bindings(resolve,[](const std::string &) {},names,principal,check);
        }, {{"orders",metadata.str(),"local.resident.orders"}}, {},
        [&](const NativeAnalysisRequest &request, const std::string &principal, const PlanningCheck &check) {
            check();
            return analyze_native_query(request,sources(request.query,principal,SourceAccess::Describe,check),runtime);
        });
    reads->activate([&service](const SchedulingWorker &worker,const std::string &query,std::function<void()> closed) {
        service.watch_query_drain(worker,query,std::move(closed));
    }, service.endpoint().str());
    std::cout << "coordinator=" << service.endpoint().str() << std::endl;
    for (;;) std::this_thread::sleep_for(std::chrono::hours(1));
}
} // namespace lemo::test
