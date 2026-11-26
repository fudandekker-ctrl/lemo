# Included from the project root; source paths remain root-relative.
lemo_module(lemo_transaction modules/data/transaction/src/internal.cpp modules/data/transaction/src/file_publication.cpp)
target_link_libraries(lemo_transaction PUBLIC lemo_table)
target_include_directories(lemo_transaction PUBLIC modules/data/transaction/include)
