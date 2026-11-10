#pragma once
#include "../transport/value_wire.hpp"
#include "cspark/protocol/remote_task.hpp"
namespace cspark::protobuf {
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
wire::TaskSpec to_wire(const TaskSpec &value);
TaskSpec from_wire(const wire::TaskSpec &value);
wire::OutputFile to_wire(const OutputFile &value);
OutputFile from_wire(const wire::OutputFile &value);
wire::ResultManifest to_wire(const ResultManifest &value);
ResultManifest from_wire(const wire::ResultManifest &value);
wire::RemoteFile to_wire(const RemoteFile &value);
RemoteFile from_wire(const wire::RemoteFile &value);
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
} // namespace cspark::protobuf
