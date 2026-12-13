#pragma once
namespace grpc {
class ClientContext {
public:
    unsigned cancellations = 0;
    void TryCancel() { ++cancellations; }
};
}
