# Included from the project root; source paths remain root-relative.
lemo_module(lemo_transaction modules/catalog/transaction/src/internal.cpp modules/catalog/transaction/src/file_publication.cpp)
target_link_libraries(lemo_transaction PUBLIC lemo_internal_metadata lemo_protocol lemo_endpoint
  PRIVATE lemo_catalog_client lemo_storage lemo_executor)
target_include_directories(lemo_transaction PUBLIC modules/catalog/transaction/include)
