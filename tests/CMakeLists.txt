set(SC_TEST_LINK_LIBRARIES sc-tracker)

add_sc_test(stats LABELS unit)
add_sc_test(listener LABELS unit TIMEOUT 60)
add_sc_test(service LABELS unit TIMEOUT 90)
