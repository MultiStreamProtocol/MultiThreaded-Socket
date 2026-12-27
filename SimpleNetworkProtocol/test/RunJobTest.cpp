#include "RunJob.hpp"
#include <gtest/gtest.h>

#include <exception>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>

#include "Job.hpp"

namespace FastTransport::TaskQueue {

namespace {
    class NamedTestJob : public Job {
    public:
        void Accept(ITaskScheduler& /*scheduler*/, std::unique_ptr<Job>&& /*job*/) override { } // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
    };

    template <class Fn>
    std::string GetError(Fn&& run)
    {
        const NamedTestJob job;
        try {
            RunJob(job, std::forward<Fn>(run));
        } catch (const std::exception& e) {
            return e.what();
        }
        return "no exception";
    }
} // namespace

TEST(RunJobTest, ExceptionNamesTheJob)
{
    const auto error = GetError([] { throw std::runtime_error("disk is full"); });
    EXPECT_NE(error.find("NamedTestJob: disk is full"), std::string::npos) << error;
}

TEST(RunJobTest, UnknownExceptionNamesTheJob)
{
    const auto error = GetError([] { throw 5; }); // NOLINT(bugprone-std-exception-baseclass,hicpp-exception-baseclass)
    EXPECT_NE(error.find("NamedTestJob: unknown exception"), std::string::npos) << error;
}

TEST(RunJobTest, ResultIsPassedOn)
{
    const NamedTestJob job;
    const std::unique_ptr<int> result = RunJob(job, [] { return std::make_unique<int>(5); });
    ASSERT_NE(result, nullptr);
    EXPECT_EQ(*result, 5);
}

} // namespace FastTransport::TaskQueue
