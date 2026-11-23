#pragma once
#include "cspark/rdd/rdd_base.hpp"
namespace cspark::test {
// Explicit source metadata for RDD fixtures. No production TLS or stack capture
// is supplied here; these immutable values keep tests on their own contracts.
class RDDProvenanceContext : public SparkContext {
public:
    RDDProvenanceContext() { set_call_site(util::CallSite{"RDD fixture", "RDD fixture source"}); }
    std::shared_ptr<LocalProperties> get_local_properties() const override { return properties_; }
    void set_local_properties(std::shared_ptr<LocalProperties> value) override { properties_ = std::move(value); }
private:
    std::shared_ptr<LocalProperties> properties_ = std::make_shared<LocalProperties>();
};
}
