set(bring_project_version 0.1.0)

# Both the repository root and cpp/ are supported CMake entry points. The
# first Bring directory sets the defaults for its entire subtree.
macro(bring_development_options)
  if(PROJECT_IS_TOP_LEVEL)
    include(CTest)
  endif()
  option(BRING_BUILD_TESTS "Build Bring unit tests when testing is enabled" ${PROJECT_IS_TOP_LEVEL})
  option(BRING_ENABLE_WARNINGS "Enable warnings for Bring development targets" ${PROJECT_IS_TOP_LEVEL})
endmacro()
