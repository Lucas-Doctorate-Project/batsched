#include "green_window_scheduling.hpp"

#include <cmath>

#include "../pempek_assert.hpp"

namespace
{
const double JOULES_PER_KWH = 3600000.0;
const double SECONDS_PER_HOUR = 3600.0;
}

GreenWindowScheduling::WindowCandidate GreenWindowScheduling::find_best_window(const Job *job, Rational date)
{
    _intensity->issue_at(static_cast<double>(date));
    const Rational t0 = _displacement_origins.emplace(job, date).first->second;
    _queue_backlog_seconds = _includes_queue_delay ? compute_queue_backlog_seconds(job, date) : 0.0;
    // The current runnable date remains a candidate off-grid and at an expired deadline.
    // b46671e renewed the horizon here, allowing successive searches to drift.
    WindowCandidate now;
    consider_window(job, t0, date, now);

    WindowCandidate lowest = find_lowest_score_window(job, t0, date, now);
    WindowCandidate chosen = apply_minimum_gain(now, lowest);
    log_window_choice(job, date, t0, now, lowest, chosen);
    return chosen;
}

GreenWindowScheduling::WindowCandidate GreenWindowScheduling::find_lowest_score_window(
    const Job *job, Rational t0, Rational date, const WindowCandidate &now) const
{
    WindowCandidate lowest = now;
    const Rational horizon_end = t0 + _planning_horizon;
    // Every later grid point within the maximum displacement. dm bounds where
    // the job may start, not where it must finish, so its window can run past
    // horizon_end.
    for (Rational begin = first_grid_point_after(date); begin <= horizon_end; begin += _window_step)
    {
        consider_window(job, t0, begin, lowest);
    }
    return lowest;
}

// Displace only when the window cuts the score of starting now by at least
// _min_relative_gain. With the default of 0, any lower score displaces.
GreenWindowScheduling::WindowCandidate GreenWindowScheduling::apply_minimum_gain(
    const WindowCandidate &now, const WindowCandidate &lowest) const
{
    if (!now.found)
        return lowest;

    bool worth_displacing = lowest.score <= (1.0 - _min_relative_gain) * now.score;
    return worth_displacing ? lowest : now;
}

Rational GreenWindowScheduling::first_grid_point_after(Rational date) const
{
    PPK_ASSERT_ERROR(date >= 0, "Negative date %g", (double)date);

    // Truncating the quotient is a floor here, since the date is non-negative.
    Rational quotient = date / _window_step;
    boost::multiprecision::mpz_int index = numerator(quotient) / denominator(quotient);
    Rational grid_point = Rational(index) * _window_step;

    if (grid_point <= date)
        grid_point += _window_step;

    return grid_point;
}

void GreenWindowScheduling::consider_window(const Job *job, Rational t0, Rational begin, WindowCandidate &best) const
{
    Rational end = begin + job->walltime;
    IntervalSet machines;

    if (!find_exact_allocation(job, begin, end, machines))
        return;

    // On a tie the window already picked wins. Candidates are visited in
    // increasing start date, so that is the earliest one.
    double score = compute_window_score(job, t0, begin, end);
    if (best.found && score >= best.score - 1e-9)
        return;

    best.found = true;
    best.begin = begin;
    best.end = end;
    best.score = score;
    best.machines = machines;
}

// Nodes for the job over the whole interval, outside the held nodes and the ones in `taken`.
bool GreenWindowScheduling::find_exact_allocation(
    const Job *job, Rational begin, Rational end, IntervalSet &machines, const IntervalSet &taken) const
{
    IntervalSet available_machines = available_machines_during_period(begin, end) - taken;
    // Keep the displaced allocations idle, including for jobs that finish before their start.
    available_machines -= machines_held_at(begin);
    return _selector->fit(job, available_machines, machines);
}

IntervalSet GreenWindowScheduling::available_machines_during_period(Rational begin, Rational end) const
{
    PPK_ASSERT_ERROR(begin < end, "Invalid interval [%g,%g), expected begin < end", (double)begin, (double)end);
    IntervalSet available_machines = _schedule.begin()->available_machines;
    bool initialized = false;
    for (const Schedule::TimeSlice &slice : _schedule)
    {
        if (slice.end <= begin)
            continue;
        if (slice.begin >= end)
            break;
        available_machines = initialized ? available_machines & slice.available_machines : slice.available_machines;
        initialized = true;
    }
    return initialized ? available_machines : IntervalSet::empty_interval_set();
}

// The environmental impact of holding the job's nodes from t0 to the end of its
// run: they idle from t0 until begin, then compute until end. Returned in the
// signal's own unit (gCO2eq for carbon, litres for water).
double GreenWindowScheduling::compute_window_score(const Job *job, Rational t0, Rational begin, Rational end) const
{
    if (_prices_delay)
        return compute_priced_window_score(job, t0, begin, end);

    double computing_impact = _computing_watts * intensity_sum(begin, end);
    double idle_impact = (begin > t0) ? _idle_watts * intensity_sum(t0, begin) : 0.0;

    return (double)job->nb_requested_resources * (computing_impact + idle_impact) / JOULES_PER_KWH;
}

// What running in the window adds to the footprint, plus a price for the delay,
// in the signal's own unit:
//
//   nodes x (computing - idle watts) x (intensity sum + delay_price x delayed x delay)
//
// The nodes are on whether the job runs or not, so only the power above idle
// moves with it, and the idle of the hole costs nothing. Each hour of delay
// costs as much as running the job at an intensity delay_price higher.
//
// `delayed` is the job's walltime, so the price grows by area, as in the
// area-weighted response time (AWRT). AWRT weighs by the actual run time, which
// the scheduler cannot know. The requested walltime is an approximation, often
// far above it.
//
// With include_queue_delay, `delayed` adds the queue's backlog. The held nodes
// idle, so each job waiting for capacity waits about nodes x delay / machine
// nodes longer. Over a backlog of B node-seconds, the area-weighted wait grows by
// nodes x delay x B / machine nodes, the job's own term with B / machine nodes in
// place of its walltime.
double GreenWindowScheduling::compute_priced_window_score(
    const Job *job, Rational t0, Rational begin, Rational end) const
{
    double delay_hours = (double)(begin - t0) / SECONDS_PER_HOUR;
    double delayed_seconds = (double)job->walltime + _queue_backlog_seconds;
    double priced_intensity_sum = intensity_sum(begin, end) + _delay_price * delayed_seconds * delay_hours;

    return (double)job->nb_requested_resources * (_computing_watts - _idle_watts) * priced_intensity_sum
        / JOULES_PER_KWH;
}

// The queued work that a hold of the scored job would make wait longer, in
// seconds of the whole machine: nodes x walltime of the queued jobs that would
// not start now beside it, over the machine's nodes. The queue is walked as the
// backfill walks it. The scored job takes its nodes first, then each job that
// fits takes its own from the ones behind. Those jobs start whatever the scored
// job does, so they do not count, and neither do the displaced ones, which
// already hold their nodes. 0 when nobody waits for capacity, where holding
// costs the others nothing.
double GreenWindowScheduling::compute_queue_backlog_seconds(const Job *scored, Rational date) const
{
    IntervalSet taken;
    find_exact_allocation(scored, date, date + scored->walltime, taken);

    double backlog_node_seconds = 0.0;
    for (std::list<SortableJob *>::const_iterator job_it = _queue->begin(); job_it != _queue->end(); ++job_it)
    {
        const Job *queued = (*job_it)->job;
        if (queued == scored || is_displaced(queued))
            continue;

        IntervalSet machines;
        if (find_exact_allocation(queued, date, date + queued->walltime, machines, taken))
            taken += machines;
        else
            backlog_node_seconds += queued->nb_requested_resources * (double)queued->walltime;
    }
    return backlog_node_seconds / _nb_machines;
}

double GreenWindowScheduling::intensity_sum(Rational begin, Rational end) const
{
    double sum = _intensity->integral(_signal_property, (double)begin, (double)end);

    PPK_ASSERT_ERROR(!std::isnan(sum), "Intensity trace '%s' has no '%s' data for zone '%s' over [%g,%g)",
        _intensity_trace.c_str(), _signal_property.c_str(), _intensity_zone.c_str(), (double)begin, (double)end);

    return sum;
}
