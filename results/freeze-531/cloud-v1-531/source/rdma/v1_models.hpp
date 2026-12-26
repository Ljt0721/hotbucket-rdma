#pragma once
#include <cstdint>
#include <string>
#include <vector>
// Forecast models of the v1 ten-minute trial, evaluated natively on the coordinator.
struct V1Models {
    std::vector<double> ridge;                                  // 72 weights + intercept
    std::vector<float> w1, b1, w2, b2, w3, b3;                  // feed-forward 72-128-128-1
    struct Layer { int in{}, hidden{}; std::vector<float> wi, wh, b; };  // PyTorch gate order: i, f, g, o
    std::vector<Layer> lstm; std::vector<float> ow; float ob{};
    void Load(const std::string& path);
    // history: 8 windows x 256 read counts, oldest first. x: 256 buckets x 8 steps x 9 channels.
    static void Features(const std::int32_t* history, std::vector<float>& x);
    void Ridge(const std::vector<float>& x, std::vector<double>& out) const;   // all three return relative demand
    void FeedForward(const std::vector<float>& x, std::vector<double>& out) const;
    void Lstm(const std::vector<float>& x, std::vector<double>& out) const;
};
