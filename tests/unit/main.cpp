#define CATCH_CONFIG_MAIN
#include "catch.hpp"

#include <cstdint>

TEST_CASE("sanity", "[sanity]") {
  REQUIRE((1 + 1) == 2);
}
