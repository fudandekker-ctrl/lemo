#pragma once
#include "lemo/catalog/catalog_model.hpp"
#include "lemo/common/wire_namespace.hpp"
#include <transport.pb.h>
#include <optional>

namespace lemo::catalog_wire_detail {
wire::CatalogCommit convert(const CatalogCommit &);
CatalogCommit convert(const wire::CatalogCommit &);
wire::CatalogSnapshot convert(const CatalogSnapshot &);
CatalogSnapshot convert(const wire::CatalogSnapshot &);
wire::PublishedFile convert(const PublishedFile &);
PublishedFile convert(const wire::PublishedFile &);
wire::ReferenceIndex convert(const ReferenceIndex &);
ReferenceIndex convert(const wire::ReferenceIndex &);
wire::CatalogState state(std::optional<WriteState>);
std::optional<WriteState> state(const wire::CatalogState &);
WriteState present_state(const wire::CatalogState &);
} // namespace lemo::catalog_wire_detail
