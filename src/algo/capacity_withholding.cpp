#include "capacity_withholding.hpp"
#include "decision_signal.hpp"
#include "forecast_mode.hpp"

#include <algorithm>
#include <cmath>
#include <limits>
#include <loguru.hpp>
#include <numeric>
#include <stdexcept>

namespace
{
constexpr double day = 86400;
constexpr double contrast_horizon = 6 * 3600;

std::string required_string(const rapidjson::Document &options, const char *name)
{
    if (!options.HasMember(name) || !options[name].IsString())
        throw std::invalid_argument(std::string("capacity_withholding requires a string ") + name);
    return options[name].GetString();
}

int withheld_nodes_option(const rapidjson::Document &options)
{
    if (!options.HasMember("withheld_nodes"))
        return 0;
    if (!options["withheld_nodes"].IsUint())
        throw std::invalid_argument("capacity_withholding requires a nonnegative integer withheld_nodes");
    return options["withheld_nodes"].GetUint();
}

double dirty_fraction_option(const rapidjson::Document &options)
{
    if (!options.HasMember("dirty_fraction"))
        return 0.25;
    const auto &value = options["dirty_fraction"];
    if (!value.IsNumber() || !(value.GetDouble() > 0) || value.GetDouble() > 1)
        throw std::invalid_argument("capacity_withholding requires dirty_fraction in (0, 1]");
    return value.GetDouble();
}

bool plan_ahead_option(const rapidjson::Document &options)
{
    if (!options.HasMember("plan_ahead"))
        return true;
    if (!options["plan_ahead"].IsBool())
        throw std::invalid_argument("capacity_withholding requires a boolean plan_ahead");
    return options["plan_ahead"].GetBool();
}

/** min_dirty_premium or block_contrast_sigma, or -1 when it is absent. */
double adaptive_option(const rapidjson::Document &options, const char *name)
{
    if (!options.HasMember(name))
        return -1;
    const auto &value = options[name];
    if (!value.IsNumber() || !std::isfinite(value.GetDouble()) || value.GetDouble() < 0)
        throw std::invalid_argument(std::string("capacity_withholding requires a finite nonnegative ") + name);
    return value.GetDouble();
}

double start_of_day(double date)
{
    return std::floor(date / day) * day;
}

/** The round(dirty_fraction * n) slots with the highest forecast. The earliest of equal slots is dirtier. */
std::vector<bool> find_dirty_slots(const std::vector<double> &forecast, double dirty_fraction)
{
    std::vector<size_t> order(forecast.size());
    std::iota(order.begin(), order.end(), 0);
    std::stable_sort(order.begin(), order.end(), [&](size_t a, size_t b) { return forecast[a] > forecast[b]; });

    std::vector<bool> dirty(forecast.size(), false);
    const auto nb_dirty = std::lround(dirty_fraction * forecast.size());
    for (long i = 0; i < nb_dirty; ++i)
        dirty[order[i]] = true;
    return dirty;
}

/** How far the mean of the dirty slots is above the mean of the day, as a fraction of the latter. */
double compute_dirty_premium(const std::vector<double> &forecast, const std::vector<bool> &dirty)
{
    const long double day_sum = std::accumulate(forecast.begin(), forecast.end(), 0.0L);
    const auto nb_dirty = std::count(dirty.begin(), dirty.end(), true);
    if (day_sum <= 0 || nb_dirty == 0)
        return 0;

    long double dirty_sum = 0;
    for (size_t slot = 0; slot < dirty.size(); ++slot)
        if (dirty[slot])
            dirty_sum += forecast[slot];
    return std::max(0.0, double(dirty_sum * forecast.size() / (day_sum * nb_dirty) - 1));
}

/** The mean forecast of the slots in [first, stop). */
long double compute_mean(const std::vector<double> &forecast, size_t first, size_t stop)
{
    return std::accumulate(forecast.begin() + first, forecast.begin() + stop, 0.0L) / (stop - first);
}

/** How far the mean of the slots in [first, stop) is above the mean of the day, as a fraction of the latter. */
double compute_block_premium(const std::vector<double> &forecast, size_t first, size_t stop)
{
    const long double day_mean = compute_mean(forecast, 0, forecast.size());
    return day_mean <= 0 ? 0 : double(compute_mean(forecast, first, stop) / day_mean - 1);
}

/** The first clean slot after the dirty stretch that starts at first, or the end of the day. */
size_t find_stretch_end(const std::vector<bool> &dirty, size_t first)
{
    size_t stop = first;
    while (stop < dirty.size() && dirty[stop])
        ++stop;
    return stop;
}
}

CapacityWithholding::CapacityWithholding(Workload *workload, SchedulingDecision *decision, Queue *queue,
    ResourceSelector *selector, double rjms_delay, rapidjson::Document *options)
    : EasyBackfilling(workload, decision, queue, selector, rjms_delay, options)
    , _plan_ahead(plan_ahead_option(*options))
    , _trace(required_string(*options, "intensity_trace"), required_string(*options, "intensity_zone"))
    , _property(select_decision_signal(*options, _trace))
    , _previous_day(uses_previous_day(*options, false))
    , _withheld_nodes(withheld_nodes_option(*options))
    , _dirty_fraction(dirty_fraction_option(*options))
    , _min_dirty_premium(adaptive_option(*options, "min_dirty_premium"))
    , _block_contrast_sigma(adaptive_option(*options, "block_contrast_sigma"))
    , _step(_trace.get_sampling_period(_property))
    , _issued(std::numeric_limits<double>::quiet_NaN())
{
    check_trace_grid();
    check_adaptive_options();
}

void CapacityWithholding::check_trace_grid() const
{
    if (!std::isfinite(_step) || _step <= 0 || std::fmod(day, _step) != 0)
        throw std::invalid_argument("capacity_withholding requires a regular " + _property + " grid dividing 24 hours");
}

void CapacityWithholding::check_adaptive_options() const
{
    if (gates_days() && scales_blocks())
        throw std::invalid_argument("choose either min_dirty_premium or block_contrast_sigma");
    if (scales_blocks() && std::fmod(contrast_horizon, _step) != 0)
        throw std::invalid_argument("block_contrast_sigma requires a trace step dividing six hours");
}

bool CapacityWithholding::gates_days() const
{
    return _min_dirty_premium >= 0;
}

bool CapacityWithholding::scales_blocks() const
{
    return _block_contrast_sigma >= 0;
}

// ---------------------------------------------------------------------------------------------------------------
// The event: clear the last withholding, plan the day if it is new, and let EASY run (it calls back below).

void CapacityWithholding::make_decisions(
    double date, SortableJobOrder::UpdateInformation *update_info, SortableJobOrder::CompareInformation *compare_info)
{
    if (_withheld_nodes == 0)
        return EasyBackfilling::make_decisions(date, update_info, compare_info);

    remove_fake_jobs();
    drop_reservations();
    const bool block_ended = forget_passed_block_ends(date);
    const bool plan_issued = issue_plan_on_new_day(date);
    // capacity that came back without a job ending: EASY would only try the new arrivals otherwise
    _capacity_returned = block_ended || plan_issued;
    EasyBackfilling::make_decisions(date, update_info, compare_info);
}

/** Fake jobs are rebuilt at every event. update_first_slice rejects a first slice that ended in the past, as an
 * old fake job's may have. */
void CapacityWithholding::remove_fake_jobs()
{
    for (const auto &job : _fake_jobs)
        _schedule.remove_job(job.get());
    _fake_jobs.clear();
}

/** Whether a block ended since the last event, which returns its withheld nodes to the waiting jobs. */
bool CapacityWithholding::forget_passed_block_ends(double date)
{
    const auto passed = _pending_block_ends.upper_bound(date);
    const bool any_passed = passed != _pending_block_ends.begin();
    _pending_block_ends.erase(_pending_block_ends.begin(), passed);
    return any_passed;
}

/** The head is placed again at every event, after the fake jobs. They take the lowest-numbered free nodes of each
 * slice, so a reservation still in the schedule would push them to other nodes while it lasts. The head needs the same
 * nodes throughout, and would lose both groups. */
void CapacityWithholding::drop_reservations()
{
    for (auto it = _queue->begin(); it != _queue->end(); ++it)
        _schedule.remove_job_if_exists((*it)->job);
}

// ---------------------------------------------------------------------------------------------------------------
// The day-ahead plan: at the first event of each day, the dirty blocks of that day and the next.

bool CapacityWithholding::issue_plan_on_new_day(double date)
{
    const double today = start_of_day(date);
    if (today == _issued)
        return false;
    _issued = today;
    _blocks.clear();
    plan_day(today);
    plan_day(today + day);
    log_plan();
    return true;
}

/** Appends the dirty blocks of one day. Only a known-future plan for tomorrow may run past the trace's end. */
void CapacityWithholding::plan_day(double day_begin)
{
    const auto forecast = forecast_day(day_begin);
    if (forecast.empty())
    {
        if (_previous_day || day_begin == _issued)
            throw std::runtime_error(
                "capacity_withholding: no " + _property + " forecast for the day at " + std::to_string(day_begin));
        LOG_F(WARNING, "capacity_withholding: trace ends before %.17g, no plan for that day", day_begin);
        return;
    }
    const auto dirty = find_dirty_slots(forecast, _dirty_fraction);
    if (is_day_worth_withholding(forecast, dirty))
        append_dirty_blocks(forecast, dirty, day_begin);
}

/** One value per trace step of the day, or none if the trace does not cover it. The known future reads the day itself.
 * The previous day repeats the 24 h of complete samples before the issue, for today and for tomorrow. */
std::vector<double> CapacityWithholding::forecast_day(double day_begin) const
{
    const double source = _previous_day ? _issued - day : day_begin;
    if (!_trace.covers(_property, source, source + day))
        return {};
    std::vector<double> forecast;
    for (double offset = 0; offset < day; offset += _step)
        forecast.push_back(_trace.get_value(source + offset, _property));
    return forecast;
}

/** With min_dirty_premium, a day whose dirty slots barely stand out gets no block. */
bool CapacityWithholding::is_day_worth_withholding(
    const std::vector<double> &forecast, const std::vector<bool> &dirty) const
{
    return !gates_days() || compute_dirty_premium(forecast, dirty) >= _min_dirty_premium;
}

/** Each stretch of contiguous dirty slots makes one block, unless it asks for no node. */
void CapacityWithholding::append_dirty_blocks(
    const std::vector<double> &forecast, const std::vector<bool> &dirty, double day_begin)
{
    for (size_t slot = 0; slot < dirty.size(); ++slot)
    {
        if (!dirty[slot])
            continue;
        const size_t stop = find_stretch_end(dirty, slot);
        const double block_end = day_begin + stop * _step;
        const int nodes = compute_block_nodes(forecast, slot, stop, block_end);
        if (nodes > 0)
            append_block({ day_begin + slot * _step, block_end, nodes, compute_block_premium(forecast, slot, stop) });
        slot = stop; // clean, or the end of the day
    }
}

/** A block that starts where the last one ends, at midnight, extends it if both ask for the same nodes. */
void CapacityWithholding::append_block(const Block &block)
{
    if (_blocks.empty() || _blocks.back().end != block.begin || _blocks.back().nodes != block.nodes)
    {
        _blocks.push_back(block);
        return;
    }
    Block &last = _blocks.back();
    const double premium_sum = last.premium * (last.end - last.begin) + block.premium * (block.end - block.begin);
    last.end = block.end;
    last.premium = premium_sum / (last.end - last.begin);
}

/** withheld_nodes, or a share of it with block_contrast_sigma. The contrast is how much the forecast falls, on average,
 * from the block to the six hours after it, when the withheld work tends to run. */
int CapacityWithholding::compute_block_nodes(
    const std::vector<double> &forecast, size_t first, size_t stop, double block_end) const
{
    if (!scales_blocks())
        return _withheld_nodes;
    const long double block_mean = compute_mean(forecast, first, stop);
    return scale_nodes_by_contrast(block_mean - forecast_mean_after_block(forecast, stop, block_end));
}

/** The previous-day forecast goes on repeating the same 24 h past midnight. */
long double CapacityWithholding::forecast_mean_after_block(
    const std::vector<double> &forecast, size_t stop, double block_end) const
{
    if (!_previous_day && !_trace.covers(_property, block_end, block_end + contrast_horizon))
        throw std::runtime_error("block_contrast_sigma needs six hours of known future after each block");
    const size_t nb_steps = size_t(contrast_horizon / _step);
    long double sum = 0;
    for (size_t i = 0; i < nb_steps; ++i)
        sum += _previous_day ? forecast[(stop + i) % forecast.size()]
                             : _trace.get_value(block_end + i * _step, _property);
    return sum / nb_steps;
}

/** No node without contrast, half of them at one standard deviation and all of them from two. A standard deviation of
 * 0 asks for all the nodes at any contrast. */
int CapacityWithholding::scale_nodes_by_contrast(double contrast) const
{
    if (contrast <= 0)
        return 0;
    if (_block_contrast_sigma == 0)
        return _withheld_nodes;
    return std::lround(_withheld_nodes * std::min(1.0, contrast / (2 * _block_contrast_sigma)));
}

// ---------------------------------------------------------------------------------------------------------------
// The plan log: one JSON record per plan, which the analysis reads.

/** [[begin,end],...] in whole seconds. */
std::string CapacityWithholding::format_blocks_json() const
{
    std::string json;
    for (const auto &block : _blocks)
        json += (json.empty() ? "[" : ",[") + std::to_string(static_cast<long long>(block.begin)) + ","
            + std::to_string(static_cast<long long>(block.end)) + "]";
    return "[" + json + "]";
}

/** [nodes,...], in the order of the blocks. */
std::string CapacityWithholding::format_block_nodes_json() const
{
    std::string json;
    for (const auto &block : _blocks)
        json += (json.empty() ? "" : ",") + std::to_string(block.nodes);
    return "[" + json + "]";
}

/** An adaptive plan has its own event name and also lists the nodes of each block, as "targets". */
void CapacityWithholding::log_plan() const
{
    const bool adaptive = gates_days() || scales_blocks();
    const char *event = adaptive ? "capacity_plan" : "capacity_blocks";
    const std::string targets = adaptive ? ",\"targets\":" + format_block_nodes_json() : "";
    const char *mode = _plan_ahead ? "" : R"(,"plan_ahead":false)";
    LOG_F(INFO, R"({"event":"%s","issued":%.17g,"withheld_nodes":%d,"blocks":%s%s%s})", event, _issued,
        _withheld_nodes, format_blocks_json().c_str(), targets.c_str(), mode);
}

// ---------------------------------------------------------------------------------------------------------------
// Inside EASY, right after it moved the schedule's present: fake jobs fill the withheld nodes of the blocks in force.

void CapacityWithholding::on_schedule_present_updated(double date)
{
    if (_withheld_nodes == 0)
        return;
    const int nodes = update_withheld_nodes();
    if (nodes == 0)
        return;
    for (const auto &block : _blocks)
    {
        if (!is_withheld_at(block, date))
            continue;
        withhold(Rational(std::max(block.begin, date)), Rational(block.end), std::min(nodes, block.nodes));
        // with none waiting, no wake-ups past the workload
        if (!_queue->is_empty())
            request_wake_up_at_block_end(block.end, date);
    }
}

/** Every block ahead counts, so that walltimes plan around it, or only the one in progress without plan_ahead. */
bool CapacityWithholding::is_withheld_at(const Block &block, double date) const
{
    const bool in_progress = block.begin <= date;
    return block.end > date && (in_progress || _plan_ahead);
}

/** The block that contains this date, or null. */
const CapacityWithholding::Block *CapacityWithholding::find_block_in_progress(double date) const
{
    for (const auto &block : _blocks)
        if (block.begin <= date && date < block.end)
            return &block;
    return nullptr;
}

/** The first block that begins after this date, or null. */
const CapacityWithholding::Block *CapacityWithholding::find_next_block(double date) const
{
    for (const auto &block : _blocks)
        if (block.begin > date)
            return &block;
    return nullptr;
}

/** r_eff for this event. Fewer withheld nodes than at the last event return capacity to the waiting jobs. */
int CapacityWithholding::update_withheld_nodes()
{
    const int nodes = compute_withheld_nodes();
    _capacity_returned = _capacity_returned || nodes < _last_withheld;
    _last_withheld = nodes;
    return nodes;
}

/** r_eff = min(r, N - head nodes), or none while a non-deferrable job waits. A head wider than N - r shrinks the
 * cap, so it can always start once the running jobs end. */
int CapacityWithholding::compute_withheld_nodes() const
{
    const Job *head = _queue->first_job_or_nullptr();
    if (head == nullptr)
        return std::min(_withheld_nodes, _nb_machines);
    if (has_non_deferrable_job_waiting())
        return 0;
    return std::max(0, std::min(_withheld_nodes, _nb_machines - head->nb_requested_resources));
}

/** r_eff in one block, which may ask for fewer nodes than withheld_nodes. */
int CapacityWithholding::compute_withheld_nodes(const Block &block) const
{
    return std::min(compute_withheld_nodes(), block.nodes);
}

bool CapacityWithholding::has_non_deferrable_job_waiting() const
{
    for (auto it = _queue->begin(); it != _queue->end(); ++it)
        if (!(*it)->job->deferrable)
            return true;
    return false;
}

/** Takes up to nodes free nodes in [begin, end), with one fake job per slice of the schedule, since a job keeps the
 * same machines in every slice it spans. Where running jobs leave fewer free, it takes what is free. */
void CapacityWithholding::withhold(Rational begin, Rational end, int nodes)
{
    for (auto slice = _schedule.begin(); slice != _schedule.end() && slice->begin < end; ++slice)
    {
        const int free_nodes = std::min(nodes, slice->nb_available_machines);
        // a split without a fake job would outlive it, and update_first_slice cannot pass a stale boundary
        if (slice->end <= begin || free_nodes == 0)
            continue;
        slice = isolate_slice_part(slice, begin, end);
        fill_with_fake_job(slice, free_nodes);
    }
}

/** Splits the slice at begin and end, when they fall inside it, and returns the part between them. */
Schedule::TimeSliceIterator CapacityWithholding::isolate_slice_part(
    Schedule::TimeSliceIterator slice, Rational begin, Rational end)
{
    Schedule::TimeSliceIterator before, after;
    _schedule.split_slice(slice, begin, before, slice);
    _schedule.split_slice(slice, end, slice, after);
    return slice;
}

/** A fake job on the lowest-numbered free nodes of the slice. The schedule orders jobs by id, hence a unique one. */
void CapacityWithholding::fill_with_fake_job(Schedule::TimeSliceIterator slice, int nodes)
{
    auto job = std::make_unique<Job>();
    job->id = "fakejob_capacity_" + std::to_string(_fake_job_count++);
    job->nb_requested_resources = nodes;
    job->walltime = slice->length;
    const IntervalSet machines = slice->available_machines.left(nodes);
    slice->available_machines -= machines;
    slice->nb_available_machines -= nodes;
    slice->allocated_jobs[job.get()] = machines;
    _fake_jobs.push_back(std::move(job));
}

/** Withheld capacity only reaches waiting jobs at an event. */
void CapacityWithholding::request_wake_up_at_block_end(double block_end, double date)
{
    if (_pending_block_ends.insert(block_end).second)
        _decision->add_call_me_later(block_end, date);
}

// ---------------------------------------------------------------------------------------------------------------
// While EASY runs: whether the jobs blocked at earlier events get another chance.

bool CapacityWithholding::must_traverse_whole_queue() const
{
    return EasyBackfilling::must_traverse_whole_queue() || _capacity_returned || head_lacks_reservation();
}

/** A head whose reservation was dropped must be placed again before anything backfills. */
bool CapacityWithholding::head_lacks_reservation() const
{
    const Job *head = _queue->first_job_or_nullptr();
    return head != nullptr && !_schedule.contains_job(head);
}
