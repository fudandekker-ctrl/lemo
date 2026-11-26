#pragma once
// The protobuf package remains stable across the product rename.
namespace cspark { namespace wire { class ResultBatch; class ResultRow; class ArchivedResultRecord; } }
namespace lemo { namespace wire = ::cspark::wire; }
