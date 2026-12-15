option(JMD_DEBUG_MODE "Enable debug mode." OFF)
if(JMD_DEBUG_MODE)
  add_definitions(-DJMD_DEBUG=1)
endif()

option(JMD_VERBOSE "Enable verbose mode." OFF)
if(JMD_VERBOSE)
  add_definitions(-DJMD_VERBOSE=1)
endif()

set(TOOLS_EXT_INCLUDE "")
set(TOOLS_EXT_LIB "")

# *************************************************
# *  MERCURY
# *************************************************
if(NOT CMAKE_PREFIX_PATH)
  set(CMAKE_PREFIX_PATH ${CMAKE_INSTALL_PREFIX})
endif()
# MERCURY
set(CMAKE_PREFIX_PATH ${CMAKE_PREFIX_PATH} $ENV{MERCURY_DIR})
find_package(MERCURY REQUIRED)
if(MERCURY_FOUND)
  set(TOOLS_EXT_INCLUDE ${MERCURY_INCLUDE_DIRS}
    ${TOOLS_EXT_INCLUDE}
    )
  set(TOOLS_EXT_LIB ${MERCURY_LIBRARIES} ${TOOLS_EXT_LIB})
endif()
include_directories(
    ${TOOLS_EXT_INCLUDE}
)

# HDF5
# Prefer serial HDF5: with CMAKE_C_COMPILER=mpicc, FindHDF5 may probe parallel
# HDF5 via MPI and hang on some CI runners (e.g. GitHub AWS).
if(NOT DEFINED HDF5_PREFER_PARALLEL)
  set(HDF5_PREFER_PARALLEL OFF)
endif()
if(NOT HDF5_ROOT AND NOT DEFINED ENV{HDF5_ROOT})
  if(EXISTS "/usr/lib/x86_64-linux-gnu/hdf5/serial")
    set(HDF5_ROOT "/usr/lib/x86_64-linux-gnu/hdf5/serial")
  endif()
endif()
find_package(HDF5 MODULE COMPONENTS C)
  if(NOT HDF5_FOUND)
    message(STATUS "Could not find HDF5, fallback to NO_MODULE mode.")
    find_package(HDF5 NO_MODULE NAMES hdf5 COMPONENTS C shared)
    if(NOT HDF5_FOUND)
      message(FATAL_ERROR "Could not find HDF5, please check HDF5_DIR or make sure that HDF5 has ben compiled with shared libraries enabled.")
    else()
      set(HDF5_LIBRARIES ${HDF5_LIBRARIES} hdf5-shared)
      set(HDF5_INCLUDE_DIRS ${HDF5_INCLUDE_DIRS} ${HDF5_INCLUDE_DIR})
    endif()
  endif()

if (HDF5_FOUND)
  set(TOOLS_EXT_INCLUDE
    ${TOOLS_EXT_INCLUDE}
    ${HDF5_INCLUDE_DIRS}
  )
  set(TOOLS_EXT_LIB
    ${TOOLS_EXT_LIB}
    ${HDF5_LIBRARIES}
  )
endif()

# option(USE_SYSTEM_HDF5 "Use system-installed HDF5." ON)
# if(USE_SYSTEM_HDF5)
#   find_package(HDF5 NO_MODULE NAMES hdf5 COMPONENTS C shared)
#   if(HDF5_FOUND)
#     set(HDF5_C_SHARED_LIBRARY hdf5-shared)
#   #    if(NOT TARGET ${HDF5_C_SHARED_LIBRARY})
#   #      message(FATAL_ERROR "Could not find hdf5 shared target, please make "
#   #"sure that HDF5 has ben compiled with shared libraries enabled.")
#   #    endif()
#     set(TOOLS_EXT_INCLUDE
#         ${TOOLS_EXT_INCLUDE}
#         ${HDF5_INCLUDE_DIR}
#       )
#     set(TOOLS_EXT_LIB
#       ${TOOLS_EXT_LIB}
#       ${HDF5_C_SHARED_LIBRARY}
#     )
#   endif()
# else()
#   # Allow for HDF5 autotools builds
#   find_package(HDF5 MODULE REQUIRED)
#   if(HDF5_FOUND)
#     set(TOOLS_EXT_INCLUDE
#       ${TOOLS_EXT_INCLUDE}
#       ${HDF5_INCLUDE_DIRS}
#     )
#     set(TOOLS_EXT_LIB
#       ${TOOLS_EXT_LIB}
#       ${HDF5_LIBRARIES}
#     )
#   else()
#     message(FATAL_ERROR "Could not find HDF5, please check HDF5_DIR.")
#   endif()
# endif()

include_directories(
  ${CMAKE_CURRENT_SOURCE_DIR}
  ${CMAKE_CURRENT_BINARY_DIR}
  ${PDC_INCLUDES_BUILD_TIME}
  ${PROJECT_BINARY_DIR}
  ${PDC_SOURCE_DIR}
  ${PDC_SOURCE_DIR}/src/api/include
  ${PDC_SOURCE_DIR}/src/commons/include
  ${PDC_SOURCE_DIR}/src/commons/generic/include
  ${PDC_SOURCE_DIR}/src/api/pdc_obj/include
  ${PDC_SOURCE_DIR}/src/commons/logging/include
  ${PDC_SOURCE_DIR}/src/server/include
  ${PDC_SOURCE_DIR}/src/commons/utils/include
  ${PDC_SOURCE_DIR}/src/api/pdc_query/include
  ${PDC_SOURCE_DIR}/src/api/pdc_tf/include
  ${PDC_SOURCE_DIR}/src/server/transform/include
  ${PDC_SOURCE_DIR}/src/server/pdc_server_region/include
  ${PDC_SOURCE_DIR}/src/commons/collections/include
  ${PDC_SOURCE_DIR}/src/commons/index/dart/include
  ${PDC_SOURCE_DIR}/src/api/pdc_region/include
  ${PDC_SOURCE_DIR}/src/commons/profiling/include
  ${PDC_SOURCE_DIR}/src/commons/collections/libhl/include
  ${PDC_SOURCE_DIR}/src/commons/file/include
  ${PDC_SOURCE_DIR}/build
  ${PDC_SOURCE_DIR}/src/client_api/include
  $ENV{HOME}/Sandbox/c-blosc/blosc
  $ENV{HOME}/include
  ${TOOLS_EXT_INCLUDE}
)

set(PROGRAMS
  pdc_import
  pdc_export
  pdc_ls
  )

# eqsim tools call H5Pset_fapl_mpio / H5Pset_dxpl_mpio (parallel HDF5 only).
# FindHDF5 MODULE sets HDF5_IS_PARALLEL; if unset (NO_MODULE path), skip eqsim.
if(HDF5_IS_PARALLEL)
  list(APPEND PROGRAMS
    pdc_import_eqsim
    pdc_access_eqsim
    pdc_query_eqsim
    hdf5_access_eqsim
  )
  message(STATUS "Parallel HDF5 detected; building eqsim tools")
else()
  message(STATUS "Parallel HDF5 not detected; skipping eqsim tools")
endif()

add_library(pdc_offline_checkpoint STATIC pdc_offline_checkpoint.c)
target_include_directories(pdc_offline_checkpoint PUBLIC
  ${CMAKE_CURRENT_SOURCE_DIR}
  ${PDC_INCLUDES_BUILD_TIME}
  ${PROJECT_BINARY_DIR}
  ${PDC_SOURCE_DIR}
  ${PDC_SOURCE_DIR}/src/server/include
)
target_link_libraries(pdc_offline_checkpoint PUBLIC pdc)

foreach(program ${PROGRAMS})
  add_executable(${program} ${program}.c)
  target_link_libraries(${program} pdc pdc_commons m ${TOOLS_EXT_LIB})
endforeach(program)

# Link offline BULKI checkpoint reader into tools that consume metadata checkpoints.
target_link_libraries(pdc_ls pdc_offline_checkpoint)
target_link_libraries(pdc_export pdc_offline_checkpoint)


add_executable(metadata_json_loader 
            metadata_json_loader.c 
            meta_json/metadata_json_processor.h 
            meta_json/metadata_json_printer.c 
            meta_json/metadata_json_printer.h 
            meta_json/metadata_json_importer.c 
            meta_json/metadata_json_importer.h
            fs/fs_ops.c
            fs/fs_ops.h)
target_link_libraries(metadata_json_loader ${PDC_EXT_LIB_DEPENDENCIES} pdc ${TOOLS_EXT_LIB})
target_include_directories(metadata_json_loader PUBLIC ${PDC_EXT_INCLUDE_DEPENDENCIES})
