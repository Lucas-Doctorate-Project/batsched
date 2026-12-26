#pragma once

#include "csv_parser.hpp"
#include <stdexcept>

class GreenWindowIntensity
{
public:
    virtual ~GreenWindowIntensity() = default;

    /** Add the column joint_intensity, with this weight on carbon. Sources without two series refuse it. */
    virtual void add_joint_intensity(double)
    {
        throw std::logic_error("intensity source does not support joint signals");
    }
    virtual void issue_at(double) {}
    /** Integrate a signal for scoring. Example: integral("carbon_intensity", 0, 3600). */
    virtual double integral(const std::string &property, double begin, double end) const = 0;
    /** Supply the trace grid when no step is configured. Example: sampling_period("carbon_intensity"). */
    virtual double sampling_period(const std::string &property) const = 0;
};

class CsvGreenWindowIntensity : public GreenWindowIntensity
{
public:
    /** Isolate CSV input from scheduling. Example: CsvGreenWindowIntensity("trace.csv", "FR"). */
    CsvGreenWindowIntensity(const std::string &filename, const std::string &zone, bool previous_day = false)
        : _csv_parser(filename, zone), _previous_day(previous_day)
    {
    }

    void add_joint_intensity(double weight) override { _csv_parser.add_joint_intensity(weight); }
    void issue_at(double date) override { _issued = date; }

    /** Preserve the parser's integral semantics. Example: integral("water_intensity", 0, 3600). */
    double integral(const std::string &property, double begin, double end) const override
    {
        return _previous_day ? _csv_parser.previous_day_sum(property, _issued, begin, end)
                             : _csv_parser.get_sum(property, begin, end);
    }

    /** Preserve the parser's detected grid. Example: sampling_period("water_intensity"). */
    double sampling_period(const std::string &property) const override
    {
        return _csv_parser.get_sampling_period(property);
    }

private:
    CSV_Parser _csv_parser;
    bool _previous_day;
    double _issued = 0;
};
