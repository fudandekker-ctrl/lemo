#pragma once
#include "cspark/execution/planning_heap.hpp"
#include <iterator>
#include <vector>
#include <stdexcept>

namespace cspark::execution {
template<class T> class PlanningMemberView {
    using Storage = std::vector<cppgc::Member<T>>;
public:
    using Ptr = PlanningBorrow<T>;
    class const_iterator {
    public:
        using iterator_category = std::forward_iterator_tag;
        using value_type = Ptr;
        using reference = Ptr;
        using pointer = void;
        using difference_type = std::ptrdiff_t;
        const_iterator() = default;
        Ptr operator*() const { check(); return CurrentAccess::get().local(storage_->at(index_)); }
        const_iterator &operator++() { check(); if (index_ >= storage_->size()) throw std::out_of_range("planning child iterator"); ++index_; return *this; }
        const_iterator operator++(int) { auto old = *this; ++*this; return old; }
        bool operator==(const const_iterator &other) const {
            if (!storage_ && !other.storage_) return true;
            check(); other.check();
            if (storage_ != other.storage_) throw std::logic_error("planning child iterator storage mismatch");
            return index_ == other.index_;
        }
        bool operator!=(const const_iterator &other) const { return !(*this == other); }
    private:
        friend class PlanningMemberView;
        const_iterator(PlanningBorrow<const PlanningHeapObject> parent, const Storage *storage, size_t index)
            : parent_(std::move(parent)), storage_(storage), index_(index) {}
        void check() const { if (!parent_ || !storage_) throw std::logic_error("empty planning child iterator"); (void)parent_.operator->(); }
        PlanningBorrow<const PlanningHeapObject> parent_;
        const Storage *storage_ = nullptr;
        size_t index_ = 0;
    };
    size_t size() const { check(); return storage_->size(); }
    bool empty() const { return size() == 0; }
    Ptr operator[](size_t index) const { check(); return CurrentAccess::get().local(storage_->at(index)); }
    std::vector<Ptr> to_vector() const { check(); return std::vector<Ptr>(begin(), end()); }
    Ptr front() const { return (*this)[0]; }
    Ptr back() const { return (*this)[size() - 1]; }
    const_iterator begin() const { check(); return {parent_, storage_, 0}; }
    const_iterator end() const { check(); return {parent_, storage_, storage_->size()}; }
private:
    friend class PlanningHeapObject;
    PlanningMemberView(PlanningBorrow<const PlanningHeapObject> parent, const Storage &storage)
        : parent_(std::move(parent)), storage_(&storage) { check(); }
    void check() const { if (!parent_ || !storage_) throw std::logic_error("empty planning children view"); (void)parent_.operator->(); }
    PlanningBorrow<const PlanningHeapObject> parent_;
    const Storage *storage_;
};
}

namespace cspark::execution {
template<class T> PlanningMemberView<T> PlanningHeapObject::member_view(const std::vector<cppgc::Member<T>> &storage) const {
    return PlanningMemberView<T>(local_self<PlanningHeapObject>(), storage);
}
}
