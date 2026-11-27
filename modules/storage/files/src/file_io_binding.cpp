#include "lemo/storage/file_io_engine.hpp"
namespace lemo {
void configure_file_io_engine(const FileIO &io, DuckDBExecutor &executor) {
    if (const auto *native = dynamic_cast<const DuckDBFileIO *>(&io)) {
        native->configure(executor);
        return;
    }
    if (dynamic_cast<const LocalFileIO *>(&io)) return;
    throw std::invalid_argument("FileIO requires an explicit DuckDB scan adapter");
}
} // namespace lemo
