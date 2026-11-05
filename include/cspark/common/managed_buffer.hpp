#pragma once
#include <cstdint>
#include <cstring>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>

namespace cspark {
// Immutable logical bytes, independent of residency and encoding. Implementations
// must support concurrent bounded reads; shared ownership pins their contents.
// This contract transports already encoded data, never engine object pointers.
class ManagedBuffer {
public:
    virtual ~ManagedBuffer() = default;
    virtual uint64_t size() const = 0;
    virtual void read(uint64_t offset, void *destination, uint64_t bytes) const = 0;
};
class MemoryManagedBuffer final : public ManagedBuffer {
public:
    explicit MemoryManagedBuffer(std::string bytes, std::shared_ptr<void> reservation = {})
        : reservation_(std::move(reservation)), bytes_(std::move(bytes)) {}
    uint64_t size() const override { return bytes_.size(); }
    void read(uint64_t offset, void *destination, uint64_t bytes) const override {
        if (offset > bytes_.size() || bytes > bytes_.size() - offset)
            throw std::out_of_range("managed buffer read outside logical block");
        if (bytes) {
            if (!destination) throw std::invalid_argument("managed buffer read has no destination");
            std::memcpy(destination, bytes_.data() + offset, static_cast<size_t>(bytes));
        }
    }
private:
    // Destroy the byte allocation before returning its residency reservation.
    std::shared_ptr<void> reservation_;
    const std::string bytes_;
};
} // namespace cspark
