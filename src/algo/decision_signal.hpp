#pragma once

#include <cmath>
#include <rapidjson/document.h>
#include <stdexcept>
#include <string>

// The "signal" option, common to the environmental policies: which column of the trace drives their decisions.
//
//   carbon   carbon_intensity
//   water    water_intensity
//   joint    joint_intensity = w * carbon_intensity + (1 - w) * water_intensity, a column built here
//
// The joint signal takes three more options. alpha in [0, 1] is the weight of carbon once each column is divided by
// its own standard deviation, carbon_sigma or water_sigma. They come from outside, so that nobody estimates them from
// the future in the trace. At 0 and 1 the signal is plain water or carbon, and the deviations are not needed.

/** A number that the joint signal requires. */
inline double joint_signal_option(const rapidjson::Document &options, const char *name)
{
    if (!options.HasMember(name) || !options[name].IsNumber() || !std::isfinite(options[name].GetDouble()))
        throw std::invalid_argument(std::string("joint signal requires a finite ") + name);
    return options[name].GetDouble();
}

/** w: the weight that alpha gives to the raw carbon column, before any division by a standard deviation. */
inline double joint_carbon_weight(const rapidjson::Document &options, double alpha)
{
    const double carbon_sigma = joint_signal_option(options, "carbon_sigma");
    const double water_sigma = joint_signal_option(options, "water_sigma");
    if (carbon_sigma <= 0 || water_sigma <= 0)
        throw std::invalid_argument("joint signal requires positive carbon_sigma and water_sigma");
    return alpha * water_sigma / (alpha * water_sigma + (1 - alpha) * carbon_sigma);
}

/** Builds the joint column in the source, unless alpha picks a single signal, and returns the column to read. */
template<class Source>
std::string select_joint_signal(const rapidjson::Document &options, Source &source)
{
    const double alpha = joint_signal_option(options, "alpha");
    if (alpha < 0 || alpha > 1)
        throw std::invalid_argument("joint signal requires alpha in [0, 1]");
    if (alpha == 0)
        return "water_intensity";
    if (alpha == 1)
        return "carbon_intensity";
    source.add_joint_intensity(joint_carbon_weight(options, alpha));
    return "joint_intensity";
}

/** The column that drives the decisions. Source is the policy's trace, a CSV_Parser or a GreenWindowIntensity. */
template<class Source>
std::string select_decision_signal(const rapidjson::Document &options, Source &source, bool default_carbon = false)
{
    if (default_carbon && !options.HasMember("signal"))
        return "carbon_intensity";
    const std::string signal
        = options.HasMember("signal") && options["signal"].IsString() ? options["signal"].GetString() : "";
    if (signal == "carbon" || signal == "water")
        return signal + "_intensity";
    if (signal == "joint")
        return select_joint_signal(options, source);
    throw std::invalid_argument("signal must be carbon, water or joint");
}
