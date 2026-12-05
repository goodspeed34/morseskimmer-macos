// SPDX-License-Identifier: GPL-3.0-or-later
#include "../src/receiver.h"

#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/websocket.hpp>

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstring>
#include <future>
#include <iostream>
#include <stdexcept>
#include <thread>

namespace {
namespace net = boost::asio;
namespace beast = boost::beast;
namespace ws = beast::websocket;
using tcp = net::ip::tcp;
using namespace std::chrono_literals;

constexpr int initialDial = 14030000, initialDds = 14031000, inBandDial = 14032000;
constexpr int shiftedDial = 14035127, shiftedDds = initialDds + 3127;
constexpr int nextDial = 7020000, nextDds = 7021000;
constexpr int wideRate = 250000, nextRate = 192000, wideTone = -75000;

void require(bool condition, const char* message) {
    if (!condition) throw std::runtime_error(message);
}

enum class SpotTest { None, ConnectOnly, Send };

class MockTci {
public:
    MockTci(unsigned short port, bool test, SpotTest spotMode = SpotTest::None)
        : scripted(test), spotMode(spotMode), listener(io, {net::ip::address_v4::loopback(), port}) {}
    unsigned short port() const { return listener.local_endpoint().port(); }

    void serveOne() {
        io.restart();
        stopped = mono = formatSet = gotSpot = false;
        rate = 0;
        toneOffset = 0;
        phase = 0;
        socket = std::make_unique<ws::stream<tcp::socket>>(listener.accept());
        socket->accept();
        send("protocol:ExpertSDR3,2.1;device:Mock SunSDR2;ready;");
        read();
        io.run();
        socket.reset();
        if (scripted) {
            if (spotMode == SpotTest::None) require(stopped, "Client did not send the selected stream stop command.");
            require(gotSpot == (spotMode != SpotTest::ConnectOnly), "Unexpected TCI spot delivery.");
        }
    }

private:
    void send(const std::string& text) {
        socket->text(true);
        socket->write(net::buffer(text));
    }

    void read() {
        socket->async_read(incoming, [this](auto error, std::size_t size) {
            if (error == ws::error::closed || error == net::error::eof || error == net::error::connection_reset) {
                timer.cancel();
                return;
            }
            if (error) throw boost::system::system_error(error);
            const auto command = beast::buffers_to_string(incoming.data());
            incoming.consume(size);
            if (!scripted) std::cout << command << std::endl;
            handle(command);
            read();
        });
    }

    void handle(const std::string& command) {
        const auto colon = command.find(':');
        const auto name = command.substr(0, colon);
        const auto args = command.substr(colon + 1, command.size() - colon - 2);
        if (spotMode != SpotTest::None)
            require(spotMode == SpotTest::Send && name == "SPOT", "A spots-only connection sent an unexpected command.");
        if (name == "VFO") {
            if (const auto split = args.find(',', 2); split != std::string::npos) {
                dial = std::stoi(args.substr(split + 1));
                send("VFO:" + args + ";");
                if (scripted && iq && dial == nextDial) {
                    send("DDS:" + args.substr(0, 1) + "," + std::to_string(nextDds) + ";");
                    rate = nextRate;
                    toneOffset = 0;
                } else if (scripted && iq && dial == shiftedDial) {
                    send("DDS:" + args.substr(0, 1) + "," + std::to_string(shiftedDds) + ";");
                    toneOffset = initialDds - shiftedDds;
                }
            } else {
                send("VFO:" + args + "," + std::to_string(dial) + ";");
            }
        } else if (name == "SPOT") {
            if (scripted) {
                require(!gotSpot && args == "W1AW/4,CW,14030123,4294951271,18 dB 24 WPM CQ",
                        "TCI spot had incorrect fields, invalid data, or was repeated.");
                gotSpot = true;
            }
        } else if (name == "DDS") {
            send("DDS:" + args + "," + std::to_string(initialDds) + ";");
        } else if (name == "MODULATION") {
            send("MODULATION:" + args + ",CW;");
        } else if (name == "AUDIO_STREAM_CHANNELS") {
            require(args == "1", "AF did not request mono.");
            mono = true;
            send("AUDIO_STREAM_CHANNELS:1;");
        } else if (name == "AUDIO_STREAM_SAMPLE_TYPE") {
            require(args == "float32", "AF did not configure the sample format.");
            formatSet = true;
        } else if (name == "IQ_SAMPLERATE" || name == "AUDIO_SAMPLERATE") {
            rate = std::stoi(args);
            if (scripted && name == "AUDIO_SAMPLERATE") {
                require(rate == 24000, "Wrong requested AF sample rate.");
                rate = 12000; // exercise the server returning a different supported rate
            } else if (scripted) {
                require(rate == 384000, "Wrong requested I/Q sample rate.");
                rate = wideRate;
            }
            send(name + ":" + std::to_string(rate) + ";");
        } else if (name == "IQ_START" || name == "AUDIO_START") {
            iq = name == "IQ_START";
            receiver = std::stoi(args);
            require(rate && (iq || (mono && formatSet)), "Stream started before configuration.");
            if (scripted) {
                require(receiver == (iq ? 1 : 0), "Wrong receiver number.");
                // Inject traffic for a different receiver, a different stream type and a truncated packet.
                writePacket(1 - receiver, iq ? 0 : 1, 2, false, 0);
                writePacket(receiver, iq ? 1 : 0, 2, false, 0);
                writePacket(receiver, iq ? 0 : 1, 2, true, 0);
            }
            tick();
        } else if (name == "IQ_STOP" || name == "AUDIO_STOP") {
            require(name == (iq ? "IQ_STOP" : "AUDIO_STOP") && args == std::to_string(receiver),
                    "Wrong stream stop command.");
            stopped = true;
            timer.cancel();
        } else {
            throw std::runtime_error("Unexpected command: " + command);
        }
    }

    void tick() {
        for (int remaining = rate / 100; remaining > 0;) {
            const int frames = std::min(remaining, 2048);
            writePacket(receiver, iq ? 0 : 1, iq ? 2 : 1, false, phase, frames);
            remaining -= frames;
        }
        timer.expires_after(10ms);
        timer.async_wait([this](auto error) { if (!error) tick(); });
    }

    void writePacket(int rx, int type, int channels, bool truncated, double initialPhase, int frames = 128) {
        const bool legacy = scripted && iq && rx == receiver && type == 0;
        const bool int16 = scripted && !iq;
        const int width = int16 ? 2 : 4;
        const auto length = frames * channels;
        const auto payload = truncated ? 0 : (int16 ? 16384 : width * length);
        std::vector<unsigned char> packet(64 + payload);
        const auto write = [&](int index, unsigned value, int bytes) {
            for (int i = 0; i < bytes; ++i) packet[index + i] = (value >> (8 * i)) & 255;
        };
        write(0, rx, 4);
        write(4, rate, 4);
        write(8, int16 ? 0 : 3, 4);
        write(20, legacy ? frames : length, 4);
        write(24, type, 4);
        write(28, legacy ? 0 : channels, 4);
        if (!truncated) {
            const auto step = 6.283185307179586 * (iq ? (scripted ? wideTone + toneOffset : -1800) : 700) / rate;
            for (int i = 0; i < frames; ++i) {
                const auto angle = initialPhase + i * step;
                for (int ch = 0; ch < channels; ++ch) {
                    const float value = 0.3f * (ch == 0 ? std::cos(angle) : std::sin(angle));
                    unsigned bits;
                    if (int16) bits = static_cast<unsigned>(std::lround(value * 32768));
                    else std::memcpy(&bits, &value, sizeof(bits));
                    write(64 + width * (i * channels + ch), bits, width);
                }
            }
            if (rx == receiver && type == (iq ? 0 : 1))
                phase = std::remainder(initialPhase + frames * step, 6.283185307179586);
        }
        socket->binary(true);
        socket->write(net::buffer(packet));
    }

    const bool scripted;
    const SpotTest spotMode;
    net::io_context io;
    tcp::acceptor listener;
    net::steady_timer timer{io};
    std::unique_ptr<ws::stream<tcp::socket>> socket;
    beast::flat_buffer incoming;
    int rate = 0, receiver = 0, dial = initialDial, toneOffset = 0;
    double phase = 0;
    bool iq = false, mono = false, formatSet = false, stopped = false, gotSpot = false;
};

template <typename Poll>
void waitFor(Poll poll, const char* message, std::chrono::seconds timeout = 2s) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (poll()) return;
        std::this_thread::sleep_for(2ms);
    }
    throw std::runtime_error(message);
}

void testCapture(bool iq) {
    MockTci mock(0, true);
    auto server = std::async(std::launch::async, [&] { mock.serveOne(); });
    TciSettings settings;
    settings.port = mock.port();
    settings.receiver = iq ? 1 : 0;
    settings.iqSampleRate = 384000;
    settings.afSampleRate = 24000;
    auto capture = std::make_unique<TciCapture>(settings, iq);
    waitFor([&] {
        capture->service();
        return capture->ready();
    }, "TCI capture did not start.");
    const int rate = capture->sampleRate();
    require(rate == (iq ? wideRate : 12000), "Wrong actual sample rate.");
    require(capture->dialFrequency() == initialDial, "Initial VFO was not read.");
    if (iq) require(capture->centerFrequency() == initialDds, "I/Q did not use DDS as its RF center.");
    else require(capture->modulation() == "CW", "AF modulation was not read.");

    auto receiver = std::make_unique<Receiver>();
    const auto mode = iq ? ReceiverMode::TciIq : ReceiverMode::TciAf;
    const auto band = receiverBand(mode, rate);
    receiver->start(-1, mode, {{band.low, band.high}}, decoderCapacity, AudioSource::Recording,
                    {}, rate, std::move(capture));

    waitFor([&] {
        receiver->tci()->service();
        return receiver->poll() && !receiver->spectrumFrames().empty();
    }, "Receiver did not produce a spectrum.");
    const auto verifySpectrum = [&](int expectedRate, int tone) {
        const auto coverage = receiver->band();
        if (iq) require(coverage.low == -expectedRate / 2 && coverage.high == expectedRate / 2,
                        "I/Q coverage did not follow the sample rate.");
        const auto& spectrum = receiver->spectrum();
        const auto peak = std::max_element(spectrum.begin(), spectrum.end() - 1) - spectrum.begin();
        const auto rowHz = (coverage.high - coverage.low) / static_cast<double>(spectrum.size() - 1);
        require(spectrum[peak] > .9f && std::abs(coverage.low + rowHz * peak - tone) < rowHz / 2 + 20,
                "The spectrum lost the carrier or displayed it at the wrong frequency.");
        const auto bins = receiver->waterfallBins();
        const auto& waterfall = receiver->waterfallFrames();
        require(bins.count > 0 && waterfall.size() == bins.count * receiver->spectrumFrames().size(),
                "The waterfall did not receive a full FFT for each frame.");
        const auto start = waterfall.end() - bins.count;
        const auto waterfallPeak = std::max_element(start, waterfall.end());
        require(*waterfallPeak > 230 && std::abs((bins.first + (waterfallPeak - start)) * bins.hzPerBin - tone) <=
                bins.hzPerBin, "The waterfall FFT lost or misplaced the carrier.");
    };
    verifySpectrum(rate, iq ? wideTone : 700);
    const auto generation = receiver->decoderGeneration();
    const int pinHz = iq ? -1000 : 1300;
    const auto pinned = receiver->pinDecoder(pinHz);
    require(pinned != 0, "Could not pin a frequency with no carrier.");
    const auto hasPin = [&] {
        const auto channels = receiver->channels();
        return std::any_of(channels.begin(), channels.end(), [&](const Channel& channel) {
            return channel.id == pinned && std::abs(channel.hz - pinHz) < 20 &&
                   (channel.state == MORSEDEC_STATE_LOCKED_PAUSE || channel.state == MORSEDEC_STATE_LOCKED_DECODING);
        });
    };
    require(hasPin(), "The empty frequency did not acquire a pinned decoder.");
    receiver->unpinDecoder();
    require(!hasPin(), "Unpinning left the decoder locked.");
    receiver->resetDecoders();
    require(receiver->decoderGeneration() != generation && receiver->pinDecoder(pinHz) != 0,
            "Reset did not allow a new decoder to be pinned.");
    receiver->unpinDecoder();

    auto* tci = receiver->tci();
    tci->sendSpot("W1AW/4", 0, 18, 24, true, false);
    tci->sendSpot("W1AW;READY", 14030123, 18, 24, true, false);
    tci->sendSpot("W1AW/4", 14030123, 18, 24, true, false);
    if (iq) {
        const auto revision = tci->tuningRevision();
        tci->requestFrequency(inBandDial);
        waitFor([&] {
            tci->service();
            return tci->dialFrequency() == inBandDial;
        }, "In-band tuning did not move the VFO.");
        require(tci->centerFrequency() == initialDds && tci->tuningRevision() == revision,
                "Moving the VFO changed the I/Q center or reset the stream.");

        const auto carrierId = receiver->pinDecoder(wideTone);
        const auto beforeShift = receiver->decoderGeneration();
        require(carrierId != 0, "Could not pin the carrier before the DDS shift.");
        tci->requestFrequency(shiftedDial);
        waitFor([&] {
            tci->service();
            return tci->centerFrequency() == shiftedDds && tci->tuningRevision() != revision;
        }, "DDS did not shift within the I/Q band.");
        require(tci->sampleRate() == rate, "DDS shift unexpectedly changed the sample rate.");
        receiver->updateCaptureSpectrum({shiftedDds, rate});
        receiver->configureDecoder({{band.low, band.high}}, decoderCapacity, initialDds - shiftedDds);
        require(receiver->decoderGeneration() == beforeShift, "DDS shift reset the decoder generation.");
        const int shiftedTone = wideTone + initialDds - shiftedDds;
        waitFor([&] {
            tci->service();
            return receiver->poll() && !receiver->spectrumFrames().empty();
        }, "No spectrum after the DDS shift.");
        verifySpectrum(rate, shiftedTone);
        const auto channels = receiver->channels();
        require(std::any_of(channels.begin(), channels.end(), [&](const Channel& channel) {
            return channel.id == carrierId && std::abs(channel.hz - shiftedTone) < 20 &&
                   (channel.state == MORSEDEC_STATE_LOCKED_PAUSE || channel.state == MORSEDEC_STATE_LOCKED_DECODING);
        }), "DDS shift did not preserve the pinned carrier at the same RF frequency.");
    }
    const auto revision = tci->tuningRevision();
    tci->requestFrequency(nextDial);
    waitFor([&] {
        tci->service();
        return tci->dialFrequency() == nextDial && tci->tuningRevision() != revision;
    }, "Tuning did not update the stream metadata.");
    if (iq) {
        require(tci->centerFrequency() == nextDds, "DDS update did not move the I/Q center.");
        waitFor([&] {
            tci->service();
            return tci->sampleRate() == nextRate;
        }, "The I/Q rate change was not read.");
        receiver->updateCaptureSpectrum({nextDds, nextRate});
        const auto coverage = receiver->band();
        receiver->setWaterfallRange({wideTone - 120, wideTone + 120});
        receiver->configureDecoder({{coverage.low, coverage.high}}, decoderCapacity);
        waitFor([&] {
            tci->service();
            return receiver->poll() && !receiver->spectrumFrames().empty();
        }, "No spectrum after the I/Q rate changed.");
        verifySpectrum(nextRate, wideTone);
        const auto cropped = receiver->waterfallBins();
        require(cropped.count < 32 && cropped.first * cropped.hzPerBin <= wideTone - 120 &&
                (cropped.first + cropped.count - 1) * cropped.hzPerBin >= wideTone + 120,
                "The waterfall did not crop its FFT bins to the visible span.");
        waitFor([&] {
            tci->service();
            receiver->poll();
            const auto channels = receiver->channels();
            return std::any_of(channels.begin(), channels.end(),
                               [](const Channel& channel) { return std::abs(channel.hz - wideTone) < 20; });
        }, "The decoder did not acquire a carrier outside the old 24 kHz span.");
    }

    receiver->stop();
    server.get();
}

void testSpotEndpoint(SpotTest spotMode) {
    MockTci mock(0, true, spotMode);
    auto server = std::async(std::launch::async, [&] { mock.serveOne(); });
    {
        TciSpotClient client({"127.0.0.1", mock.port()});
        require(!client.ready(), "The spot endpoint reported ready before connecting.");
        if (spotMode == SpotTest::Send) client.sendSpot("W1AW/4", 14030123, 18, 24, true, false);
        waitFor([&] {
            client.service();
            return client.ready();
        }, "The TCI spot server did not become ready.");
    }
    server.get();
}

template <typename Client>
void verifyConnectionError(Client& client, const std::string& address, const std::string& reason) {
    try {
        waitFor([&] {
            client.service();
            return client.ready();
        }, "No connection diagnostic was reported.", 5s);
    } catch (const std::runtime_error& error) {
        const std::string message = error.what();
        if (message.find(address) == std::string::npos || message.find(reason) == std::string::npos)
            throw std::runtime_error("Unexpected TCI diagnostic: " + message);
        return;
    }
    throw std::runtime_error("The invalid TCI endpoint unexpectedly connected.");
}

void testConnectionDiagnostics() {
    net::io_context io;
    tcp::socket bound(io, tcp::v4());
    bound.bind({net::ip::address_v4::loopback(), 0});
    TciSettings settings;
    settings.port = bound.local_endpoint().port();
    // A bound socket can silently drop SYNs on macOS until it is closed.
    bound.close();
    TciCapture capture(settings, false);
    verifyConnectionError(capture, "127.0.0.1:" + std::to_string(settings.port), "connection was refused");

    TciSpotClient unknownHost({"[::gg]", 40001});
    verifyConnectionError(unknownHost, "[::gg]:40001", "host name could not be resolved");
}
}

int main(int argc, char** argv) {
    try {
        if (argc >= 2 && std::string(argv[1]) == "--serve") {
            const int port = argc >= 3 ? std::stoi(argv[2]) : 40001;
            require(port > 0 && port <= 65535, "Invalid mock server port.");
            MockTci mock(static_cast<unsigned short>(port), false);
            std::cout << "Mock TCI listening on 127.0.0.1:" << mock.port() << std::endl;
            while (true) mock.serveOne();
        }
        testCapture(false);
        testCapture(true);
        testSpotEndpoint(SpotTest::ConnectOnly);
        testSpotEndpoint(SpotTest::Send);
        testConnectionDiagnostics();
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
