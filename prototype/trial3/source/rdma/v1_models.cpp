#include "v1_models.hpp"
#include <algorithm>
#include <cmath>
#include <cstring>
#include <fstream>
#include <stdexcept>
namespace {
constexpr int B = 256, L = 8, C = 9, G = 16;
template <class T> std::vector<T> Block(std::ifstream& in, std::size_t expected) {
    std::uint64_t n = 0; in.read(reinterpret_cast<char*>(&n), 8);
    if (!in || n != expected) throw std::runtime_error("unexpected model block");
    std::vector<T> v(n); in.read(reinterpret_cast<char*>(v.data()), static_cast<std::streamsize>(n * sizeof(T)));
    if (!in) throw std::runtime_error("truncated model file");
    return v;
}
// Cephes-style exp, written so that the compiler can vectorise the calling loops.
inline float Exp(float x) {
    x = std::min(88.0f, std::max(-87.0f, x));
    const float n = std::floor(x * 1.44269504088896341f + 0.5f);
    x -= n * 0.693359375f; x -= n * -2.12194440e-4f;
    float y = 1.9875691500E-4f;
    y = y * x + 1.3981999507E-3f; y = y * x + 8.3334519073E-3f; y = y * x + 4.1665795894E-2f;
    y = y * x + 1.6666665459E-1f; y = y * x + 5.0000001201E-1f; y = y * x * x + x + 1.0f;
    const std::int32_t bits = (static_cast<std::int32_t>(n) + 127) << 23;
    float scale; std::memcpy(&scale, &bits, 4);
    return y * scale;
}
// out[r][:] = bias[r] + sum_k w[r][k] * x[k][:]; one column block of 32 buckets at a time, four rows per pass,
// so that the running sums stay in registers and the inputs stay in the first-level cache.
typedef float V __attribute__((vector_size(64), aligned(4), may_alias));
constexpr int S = 32;   // bucket columns per block
inline void Multiply(const float* w, const float* bias, const float* x, int rows, int cols, float* out, bool add) {
    for (int r = 0; r < rows; r += 4) {
        const int m = std::min(4, rows - r); V a[4], c[4];
        for (int i = 0; i < m; ++i) {
            if (add) { a[i] = *reinterpret_cast<const V*>(out + (r + i) * S); c[i] = *reinterpret_cast<const V*>(out + (r + i) * S + 16); }
            else { a[i] = V{} + (bias ? bias[r + i] : 0.0f); c[i] = a[i]; }
        }
        if (m == 4) {
            V a0 = a[0], a1 = a[1], a2 = a[2], a3 = a[3], c0 = c[0], c1 = c[1], c2 = c[2], c3 = c[3];
            const float *w0 = w + r * cols, *w1 = w0 + cols, *w2 = w1 + cols, *w3 = w2 + cols;
            for (int k = 0; k < cols; ++k) {
                const V p = *reinterpret_cast<const V*>(x + k * S), q = *reinterpret_cast<const V*>(x + k * S + 16);
                a0 += w0[k] * p; c0 += w0[k] * q; a1 += w1[k] * p; c1 += w1[k] * q; a2 += w2[k] * p; c2 += w2[k] * q; a3 += w3[k] * p; c3 += w3[k] * q;
            }
            a[0] = a0; a[1] = a1; a[2] = a2; a[3] = a3; c[0] = c0; c[1] = c1; c[2] = c2; c[3] = c3;
        } else for (int i = 0; i < m; ++i) for (int k = 0; k < cols; ++k) {
            a[i] += w[(r + i) * cols + k] * *reinterpret_cast<const V*>(x + k * S); c[i] += w[(r + i) * cols + k] * *reinterpret_cast<const V*>(x + k * S + 16);
        }
        for (int i = 0; i < m; ++i) { *reinterpret_cast<V*>(out + (r + i) * S) = a[i]; *reinterpret_cast<V*>(out + (r + i) * S + 16) = c[i]; }
    }
}
struct Neighbours {
    int id[B][8];
    Neighbours() {
        for (int c = 0; c < B; ++c) {
            const int x = c / G, y = c % G; int j = 0;
            for (int dx = -1; dx <= 1; ++dx) for (int dy = -1; dy <= 1; ++dy) {
                if (!dx && !dy) continue;
                id[c][j++] = (x + dx >= 0 && x + dx < G && y + dy >= 0 && y + dy < G) ? (x + dx) * G + y + dy : -1;
            }
        }
    }
};
}
void V1Models::Load(const std::string& path) {
    std::ifstream in(path, std::ios::binary); if (!in) throw std::runtime_error("cannot open models");
    ridge = Block<double>(in, 73);
    w1 = Block<float>(in, 128 * 72); b1 = Block<float>(in, 128); w2 = Block<float>(in, 128 * 128); b2 = Block<float>(in, 128);
    w3 = Block<float>(in, 128); b3 = Block<float>(in, 1);
    lstm.resize(2);
    for (int l = 0; l < 2; ++l) {
        auto& q = lstm[static_cast<std::size_t>(l)]; q.in = l ? 64 : C; q.hidden = 64;
        q.wi = Block<float>(in, static_cast<std::size_t>(256 * q.in)); q.wh = Block<float>(in, 256 * 64); q.b = Block<float>(in, 256);
    }
    ow = Block<float>(in, 64); ob = Block<float>(in, 1)[0];
}
void V1Models::Features(const std::int32_t* history, std::vector<float>& x) {
    static const Neighbours nb;
    x.resize(B * L * C);
    double r[B + 1]; r[B] = 0;
    for (int t = 0; t < L; ++t) {
        const std::int32_t* h = history + t * B; double mean = 0;
        for (int b = 0; b < B; ++b) mean += h[b];
        mean = std::max(mean / B, 1e-9);
        for (int b = 0; b < B; ++b) r[b] = std::log1p(h[b] / mean);
        for (int b = 0; b < B; ++b) {
            float* o = x.data() + (b * L + t) * C; o[0] = static_cast<float>(r[b]);
            for (int j = 0; j < 8; ++j) { const int n = nb.id[b][j]; o[j + 1] = static_cast<float>(n < 0 ? r[B] : r[n]); }
        }
    }
}
void V1Models::Ridge(const std::vector<float>& x, std::vector<double>& out) const {
    out.resize(B);
    for (int b = 0; b < B; ++b) {
        double s = ridge[72]; const float* p = x.data() + b * L * C;
        for (int k = 0; k < L * C; ++k) s += ridge[static_cast<std::size_t>(k)] * p[k];
        out[static_cast<std::size_t>(b)] = std::expm1(s);
    }
}
void V1Models::FeedForward(const std::vector<float>& x, std::vector<double>& out) const {
    alignas(64) static float t[72 * S], a[128 * S], c[128 * S], o[S];
    out.resize(B);
    for (int at = 0; at < B; at += S) {
        for (int b = 0; b < S; ++b) for (int k = 0; k < 72; ++k) t[k * S + b] = x[static_cast<std::size_t>((at + b) * 72 + k)];
        Multiply(w1.data(), b1.data(), t, 128, 72, a, false); for (auto& v : a) v = std::max(v, 0.0f);
        Multiply(w2.data(), b2.data(), a, 128, 128, c, false); for (auto& v : c) v = std::max(v, 0.0f);
        Multiply(w3.data(), b3.data(), c, 1, 128, o, false);
        for (int b = 0; b < S; ++b) out[static_cast<std::size_t>(at + b)] = std::expm1(static_cast<double>(o[b]));
    }
}
void V1Models::Lstm(const std::vector<float>& x, std::vector<double>& out) const {
    constexpr int H = 64;
    alignas(64) static float in[C * S], gate[4 * H * S], h[2][H * S], c[2][H * S], o[S];
    out.resize(B);
    for (int at = 0; at < B; at += S) {
        std::memset(h, 0, sizeof h); std::memset(c, 0, sizeof c);
        for (int t = 0; t < L; ++t) {
            for (int k = 0; k < C; ++k) for (int b = 0; b < S; ++b) in[k * S + b] = x[static_cast<std::size_t>(((at + b) * L + t) * C + k)];
            for (int l = 0; l < 2; ++l) {
                const auto& q = lstm[static_cast<std::size_t>(l)];
                Multiply(q.wi.data(), q.b.data(), l ? h[0] : in, 4 * H, q.in, gate, false);
                Multiply(q.wh.data(), nullptr, h[l], 4 * H, H, gate, true);
                const float *gi = gate, *gf = gi + H * S, *gg = gf + H * S, *go = gg + H * S; float *hl = h[l], *cl = c[l];
#pragma GCC ivdep
                for (int n = 0; n < H * S; ++n) {
                    const float i = 1.0f / (1.0f + Exp(-gi[n])), f = 1.0f / (1.0f + Exp(-gf[n])), u = 1.0f / (1.0f + Exp(-go[n]));
                    const float g = 1.0f - 2.0f / (1.0f + Exp(2.0f * gg[n]));
                    cl[n] = f * cl[n] + i * g;
                    hl[n] = u * (1.0f - 2.0f / (1.0f + Exp(2.0f * cl[n])));
                }
            }
        }
        Multiply(ow.data(), &ob, h[1], 1, H, o, false);
        for (int b = 0; b < S; ++b) out[static_cast<std::size_t>(at + b)] = std::expm1(static_cast<double>(o[b]));
    }
}
