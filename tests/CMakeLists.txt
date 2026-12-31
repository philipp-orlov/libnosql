add_library(nosql_testmain STATIC test_main.cpp)
target_link_libraries(nosql_testmain PUBLIC nosql)
target_compile_definitions(nosql_testmain PUBLIC
    $<$<BOOL:${NOSQL_WITH_BLOB}>:NOSQL_HAS_BLOB=1>
    $<$<BOOL:${NOSQL_WITH_MQ}>:NOSQL_HAS_MQ=1>
    $<$<BOOL:${NOSQL_WITH_REPLICATION}>:NOSQL_HAS_REPLICATION=1>)

# name:file pairs; the ctest name stays a single lowercased word (e.g. "mqsteady")
# even where the snake_case source file needs an underscore ("test_mq_steady.cpp").
set(NOSQL_TEST_LIST Basic:basic Env:env Cursor:cursor Named:named Nested:nested
    Overflow:overflow Reclaim:reclaim Steady:steady Memory:memory
    Mvcc:mvcc Torture:torture Format:format Checksum:checksum Hardening:hardening
    AllocBudget:alloc_budget Optimistic:optimistic Separators:separators Pipeline:pipeline
    Power:power Spill:spill Prefix:prefix Corrupt:corrupt Stress:stress Inspect:inspect)
# The thread sanitizer brings its own allocator, and slows the store enough to
# move when its containers reach their high-water marks: the suites that count
# allocations measure neither concurrency nor anything true of a normal build.
if(NOSQL_ENABLE_TSAN)
    list(REMOVE_ITEM NOSQL_TEST_LIST Memory:memory AllocBudget:alloc_budget)
endif()
# Windows: the hardening suite tests POSIX file modes, symlinks and
# close-on-exec, and the allocation budget reads glibc's heap statistics.
if(WIN32)
    list(REMOVE_ITEM NOSQL_TEST_LIST Hardening:hardening AllocBudget:alloc_budget)
endif()
if(NOSQL_WITH_MQ)
    list(APPEND NOSQL_TEST_LIST Mq:mq MqSteady:mq_steady)
endif()
if(NOSQL_WITH_REPLICATION)
    list(APPEND NOSQL_TEST_LIST Replication:replication ReplicationTorture:replication_torture
         Fault:fault)
endif()
foreach(entry ${NOSQL_TEST_LIST})
    string(REPLACE ":" ";" pair ${entry})
    list(GET pair 0 t)
    list(GET pair 1 stem)
    string(TOLOWER ${t} name)
    add_executable(test_${name} test_${stem}.cpp)
    target_link_libraries(test_${name} PRIVATE nosql_testmain)
    add_test(NAME ${name} COMMAND test_${name})
    set_tests_properties(${name} PROPERTIES TIMEOUT 900)
endforeach()
target_sources(test_checksum PRIVATE checksum_reference.cpp)

if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND NOT BUILD_SHARED_LIBS AND NOT NOSQL_ENABLE_TSAN)
    target_compile_definitions(test_memory PRIVATE NOSQL_TEST_WRAP_ALLOCATIONS)
    target_link_options(test_memory PRIVATE
        "LINKER:--wrap=aligned_alloc" "LINKER:--wrap=free"
        "LINKER:--wrap=mmap" "LINKER:--wrap=munmap")
    target_compile_definitions(test_allocbudget PRIVATE NOSQL_TEST_WRAP_ALLOCATIONS)
    target_link_options(test_allocbudget PRIVATE "LINKER:--wrap=aligned_alloc")
endif()

if(NOSQL_WITH_BLOB)
    add_executable(test_tar test_blob_storage.cpp)
    target_link_libraries(test_tar PRIVATE nosql_testmain)
    add_test(NAME tar COMMAND test_tar)
    set_tests_properties(tar PROPERTIES TIMEOUT 900)
else()
    target_compile_definitions(test_hardening PRIVATE NOSQL_TEST_NO_BLOB=1)
endif()

# The installed package builds and links for a consumer that finds it with find_package(nosql).
add_test(NAME installed_consumer
         COMMAND ${CMAKE_COMMAND} -DBUILD_DIR=${CMAKE_BINARY_DIR} -DSOURCE_DIR=${PROJECT_SOURCE_DIR}
                 -DWORK_DIR=${CMAKE_BINARY_DIR}/installed-consumer -P ${CMAKE_CURRENT_SOURCE_DIR}/installed_consumer.cmake)
set_tests_properties(installed_consumer PROPERTIES TIMEOUT 600)

if(NOT WIN32 AND EXISTS "${NOSQL_LIBCORE_DIR}/buildkit/scripts/check_no_dups.sh")
    add_test(NAME no_dups
             COMMAND bash "${NOSQL_LIBCORE_DIR}/buildkit/scripts/check_no_dups.sh"
                     "${PROJECT_SOURCE_DIR}/include" "${PROJECT_SOURCE_DIR}/src")
endif()
