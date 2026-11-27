#include "lemo/common/wire_namespace.hpp"
#pragma once
#include "lemo/transport/value_wire.hpp"
#include "lemo/protocol/remote_task.hpp"
#include <functional>
namespace lemo {
namespace protobuf { struct SharedBroadcastWireAccess; }
struct RemoteTask;
// Master-local, checked immutable selected-input description. Never wire authority.
class SharedBroadcastDescription {
public:
    bool covers(uint32_t index) const;
    size_t bytes() const;
private:
    struct Impl;
    explicit SharedBroadcastDescription(std::shared_ptr<const Impl> impl) : impl_(std::move(impl)) {}
    std::shared_ptr<const Impl> impl_;
    friend struct protobuf::SharedBroadcastWireAccess;
    friend std::shared_ptr<const SharedBroadcastDescription> make_shared_broadcast_description(const RemoteTask &, std::shared_ptr<void>);
    friend void apply_shared_broadcast_description(RemoteTask &, const std::shared_ptr<const SharedBroadcastDescription> &);
};
std::shared_ptr<const SharedBroadcastDescription> make_shared_broadcast_description(const RemoteTask &, std::shared_ptr<void> lease = {});
void apply_shared_broadcast_description(RemoteTask &, const std::shared_ptr<const SharedBroadcastDescription> &);

} // namespace lemo
namespace lemo::protobuf {
wire::TaskIdentity to_wire(const TaskIdentity &value);
TaskIdentity from_wire(const wire::TaskIdentity &value);
wire::ParquetReadRange to_wire(const ParquetReadRange &value);
ParquetReadRange from_wire(const wire::ParquetReadRange &value);
wire::TaskInput to_wire(const TaskInput &value);
TaskInput from_wire(const wire::TaskInput &value);
wire::TaskInputPort to_wire(const TaskInputPort &value);
TaskInputPort from_wire(const wire::TaskInputPort &value);
wire::TaskOutputPort to_wire(const TaskOutputPort &value);
TaskOutputPort from_wire(const wire::TaskOutputPort &value);
wire::TableOutput to_wire(const TableOutput &value);
TableOutput from_wire(const wire::TableOutput &value);
std::string definition_id(const wire::NativeTaskFragment &value);
wire::NativeTaskFragment definition_to_wire(const TaskComputationBase &value);
std::shared_ptr<const TaskComputationBase> definition_from_wire(const wire::NativeTaskFragment &value);
wire::RemoteTask definition_binding_to_wire(const RemoteTask &value);
// Exact native checks precede access to the cached common encoding.
wire::RemoteTask shared_broadcast_binding_to_wire(const RemoteTask &);
const wire::BroadcastInputMetadata &shared_broadcast_metadata(const SharedBroadcastDescription &);
const std::string &shared_broadcast_metadata_id(const SharedBroadcastDescription &);
RemoteTask definition_binding_from_wire(const wire::RemoteTask &,std::shared_ptr<const TaskComputationBase>);
std::string broadcast_metadata_id(const wire::BroadcastInputMetadata &);
std::optional<wire::BroadcastInputMetadata> take_broadcast_metadata(wire::RemoteTask &);
void restore_broadcast_metadata(wire::RemoteTask &,const wire::BroadcastInputMetadata &);
// A Worker-local checked definition. Executing Tasks alias the cache record
// through computation(), preserving the existing credit lifetime.
class CheckedTaskDefinition {
public:
    const std::shared_ptr<const TaskComputationBase> &computation() const;
    bool matches(const wire::NativeTaskFragment &) const;
    uint64_t bytes() const;
    std::shared_ptr<const std::string> replay_computation(const RemoteTask &,
        const std::function<std::shared_ptr<const std::string>()> &) const;
private:
    struct Impl;
    std::shared_ptr<const Impl> impl_;
    explicit CheckedTaskDefinition(std::shared_ptr<const Impl> value):impl_(std::move(value)) {}
    friend std::shared_ptr<const CheckedTaskDefinition> make_checked_task_definition(
        const wire::NativeTaskFragment &,const TaskIdentity &,const std::string &);
};
std::shared_ptr<const CheckedTaskDefinition> make_checked_task_definition(
    const wire::NativeTaskFragment &,const TaskIdentity &,const std::string &);
// Worker-local checked metadata, independent of the first Task's computation,
// Attempt and total input count. Does not own a cache lease or canonical text.
class CheckedBroadcastMetadata {
public:
    bool matches(const wire::BroadcastInputMetadata &) const;
    uint64_t bytes() const;
    using ReplayBytes=std::shared_ptr<const std::string>;
    // Derived weak memo only; never pins replay quota or changes native metadata.
    ReplayBytes replay_body(const RemoteTask &,size_t,bool,
        const std::function<ReplayBytes()> &) const;
private:
    struct Impl;
    std::shared_ptr<const Impl> impl_;
    explicit CheckedBroadcastMetadata(std::shared_ptr<const Impl> value):impl_(std::move(value)) {}
    friend struct CheckedBroadcastWireAccess;
    friend std::shared_ptr<const CheckedBroadcastMetadata> make_checked_broadcast_metadata(
        const wire::BroadcastInputMetadata &,const wire::RemoteTask &,std::shared_ptr<const TaskComputationBase>);
};
std::shared_ptr<const CheckedBroadcastMetadata> make_checked_broadcast_metadata(
    const wire::BroadcastInputMetadata &,const wire::RemoteTask &,std::shared_ptr<const TaskComputationBase>);
// Partial binding decoding never escapes this completion+validation boundary.
RemoteTask checked_broadcast_binding_from_wire(const wire::RemoteTask &,
    std::shared_ptr<const TaskComputationBase>,const CheckedBroadcastMetadata &);

wire::TaskSpec to_wire(const TaskSpec &value);
TaskSpec from_wire(const wire::TaskSpec &value);
wire::OutputFile to_wire(const OutputFile &value);
OutputFile from_wire(const wire::OutputFile &value);
wire::ResultManifest to_wire(const ResultManifest &value);
ResultManifest from_wire(const wire::ResultManifest &value);
wire::RemoteFile to_wire(const RemoteFile &value);
RemoteFile from_wire(const wire::RemoteFile &value);
wire::RemoteShuffleRead to_wire(const RemoteShuffleRead &value);
RemoteShuffleRead from_wire(const wire::RemoteShuffleRead &value);
wire::ShuffleBlockIdentity to_wire(const ShuffleBlockIdentity &value);
ShuffleBlockIdentity from_wire(const wire::ShuffleBlockIdentity &value);
wire::ShuffleBlockMetadata to_wire(const ShuffleBlockMetadata &value);
ShuffleBlockMetadata from_wire(const wire::ShuffleBlockMetadata &value);
wire::RemoteTask to_wire(const RemoteTask &value);
RemoteTask from_wire(const wire::RemoteTask &value);
wire::RemoteStatus to_wire(const RemoteStatus &value);
RemoteStatus from_wire(const wire::RemoteStatus &value);
wire::WorkerResourceConfig to_wire(const WorkerResourceConfig &value);
WorkerResourceConfig from_wire(const wire::WorkerResourceConfig &value);
wire::WorkerResourceStatus to_wire(const WorkerResourceStatus &value);
WorkerResourceStatus from_wire(const wire::WorkerResourceStatus &value);
wire::WorkerCapacity to_wire(const WorkerCapacity &value);
WorkerCapacity from_wire(const wire::WorkerCapacity &value);
wire::WorkerInventory to_wire(const WorkerInventory &value);
WorkerInventory from_wire(const wire::WorkerInventory &value);
wire::TaskStatusUpdate to_wire(const TaskStatusUpdate &value);
TaskStatusUpdate from_wire(const wire::TaskStatusUpdate &value);
} // namespace lemo::protobuf
