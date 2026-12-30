// Regression tests of the calls that Batsim delivers slightly before their date (decision.cpp).
#include "decision.hpp"

#include <iostream>
#include <stdexcept>
#include <string>

static void check(bool condition, const std::string &message)
{
    if (!condition)
        throw std::runtime_error(message);
}

/** What batsched would send at this date, after the message in which it asked for the calls. */
static std::string answer_call(SchedulingDecision &decision, double date, bool expected_early)
{
    decision.clear();
    check(decision.ask_again_if_early(date) == expected_early, "Wrong answer at " + std::to_string(date));
    return decision.content(date);
}

static void asks_again_when_the_call_comes_a_microsecond_early()
{
    SchedulingDecision decision;
    decision.add_call_me_later(3600, 0);
    const std::string message = answer_call(decision, 3599.999999, true);
    check(message.find(R"("type":"CALL_ME_LATER","data":{"timestamp":3600.0})") != std::string::npos,
        "Expected the same date again, got " + message);
}

static void accepts_the_call_asked_again()
{
    SchedulingDecision decision;
    decision.add_call_me_later(3600, 0);
    answer_call(decision, 3599.999999, true);
    answer_call(decision, 3600.000009, false);
}

static void accepts_a_call_on_time_before_a_later_one()
{
    SchedulingDecision decision;
    decision.add_call_me_later(3600, 0);
    decision.add_call_me_later(7200, 0);
    answer_call(decision, 3600, false);
}

static void asks_again_for_each_of_two_early_calls_at_one_date()
{
    SchedulingDecision decision;
    decision.add_call_me_later(3600, 0);
    decision.add_call_me_later(3600, 0);
    answer_call(decision, 3599.999999, true);
    answer_call(decision, 3599.999999, true);
}

int main()
{
    try
    {
        asks_again_when_the_call_comes_a_microsecond_early();
        accepts_the_call_asked_again();
        accepts_a_call_on_time_before_a_later_one();
        asks_again_for_each_of_two_early_calls_at_one_date();
    }
    catch (const std::exception &error)
    {
        std::cerr << error.what() << std::endl;
        return 1;
    }
    return 0;
}
