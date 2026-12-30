#include "Logger.hpp"
#include <gtest/gtest.h>

#include <iostream>
#include <sstream>
#include <string>

TEST(LoggerTest, EachMessageIsALineWithTheTime)
{
    const std::ostringstream written;
    auto* const console = std::cout.rdbuf(written.rdbuf());
    for (int i = 0; i < 10; i++) {
        LOGGER() << i << " " << 123 << "Test Message";
    }
    std::cout.rdbuf(console);

    std::istringstream lines(written.str());
    std::string line;
    int count = 0;
    while (std::getline(lines, line)) {
        EXPECT_TRUE(line.starts_with('['));
        EXPECT_TRUE(line.ends_with("] " + std::to_string(count) + " 123Test Message")) << line;
        ++count;
    }
    EXPECT_EQ(count, 10);
}
