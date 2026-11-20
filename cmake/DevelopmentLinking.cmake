# Keep full debug information. This only skips the optional identical-function
# folding pass in Apple's linker; Release links retain their usual behavior.
option(LEMO_FAST_DEBUG_LINK "Skip identical-function folding in Apple Debug links" OFF)
if(DEFINED ENV{LEMO_FAST_DEBUG_LINK})
  set(LEMO_FAST_DEBUG_LINK "$ENV{LEMO_FAST_DEBUG_LINK}" CACHE BOOL "Fast Debug linking" FORCE)
endif()
if(APPLE AND LEMO_FAST_DEBUG_LINK)
  add_link_options("$<$<CONFIG:Debug>:-Wl,-no_deduplicate>")
endif()
