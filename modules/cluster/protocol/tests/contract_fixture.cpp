#include "lemo/protocol/remote_task.hpp"
#include <type_traits>
namespace google::protobuf { class Message; }
template<class T, class = void> struct Complete : std::false_type {};
template<class T> struct Complete<T, std::void_t<decltype(sizeof(T))>> : std::true_type {};
static_assert(!Complete<google::protobuf::Message>::value, "Task values must not expose protobuf");
static_assert(!Complete<lemo::SharedBroadcastDescription>::value, "Task values retain only an opaque wire attachment");
int main() {
    const auto endpoint = lemo::Endpoint::parse("localhost:1234");
    const lemo::TaskIdentity task{"contract", 1, 2, 3};
    const lemo::WorkerResourceConfig resources;
    return endpoint.port != 1234 || lemo::task_name(task).empty() ||
        lemo::decode_worker_resources(lemo::encode_worker_resources(resources)) != resources;
}
