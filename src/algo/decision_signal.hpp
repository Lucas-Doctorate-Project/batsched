#pragma once

#include <cmath>
#include <rapidjson/document.h>
#include <stdexcept>
#include <string>

// Both CSV_Parser and GreenWindowIntensity implement add_joint_intensity.
// Keep existing property names at the endpoints, including single-column traces.
template<class Source>
std::string select_decision_signal(const rapidjson::Document &options, Source &source, bool default_carbon = false)
{
    if (default_carbon && !options.HasMember("signal"))
        return "carbon_intensity";
    if (!options.HasMember("signal") || !options["signal"].IsString())
        throw std::invalid_argument("signal must be carbon, water or joint");
    const std::string name = options["signal"].GetString();
    if (name == "carbon" || name == "water")
        return name + "_intensity";
    if (name != "joint")
        throw std::invalid_argument("signal must be carbon, water or joint");

    auto number = [&](const char *key) {
        if (!options.HasMember(key) || !options[key].IsNumber() || !std::isfinite(options[key].GetDouble()))
            throw std::invalid_argument(std::string("joint signal requires a finite ") + key);
        return options[key].GetDouble();
    };
    const double alpha = number("alpha");
    if (alpha < 0 || alpha > 1)
        throw std::invalid_argument("joint signal requires alpha in [0, 1]");
    if (alpha == 0 || alpha == 1)
        return alpha == 0 ? "water_intensity" : "carbon_intensity";

    // External calibration keeps the scheduling window out of the normalization.
    const double carbon = number("carbon_sigma");
    const double water = number("water_sigma");
    if (carbon <= 0 || water <= 0)
        throw std::invalid_argument("joint signal requires positive carbon_sigma and water_sigma");
    const double weight = alpha * water / (alpha * water + (1 - alpha) * carbon);
    source.add_joint_intensity(weight);
    return "joint_intensity";
}
