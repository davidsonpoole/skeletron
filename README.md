# skeletron

A small topic-based publish/subscribe message broker written in C++17, plus an
ESP32-CAM firmware that publishes camera frames to it over WiFi.

## What's in here

| Path | What it is |
| --- | --- |
| `src/manager.cpp` | The broker. Listens on a Unix socket (`/tmp/my_socket`) for local clients and on TCP port `7001` for network clients, and forwards each published message to every client subscribed to its topic. |
| `src/publisher.cpp` | Example client: publishes `"Hello from the publisher N"` to topic `/abc` once a second. |
| `src/subscriber.cpp` | Example client: subscribes to `/abc` and prints every message it receives. |
| `src/camera_subscriber.cpp` | Subscribes to `/abc` and writes each message to disk as `frame_N.raw` (pair with the ESP32 publisher; the frames are JPEGs). |
| `src/messaging.h` | Wire format and socket read/write helpers shared by all clients. |
| `src/pubsub.h` | An in-process pub/sub `Manager` backed by a thread pool, exercised by the tests. |
| `test/` | Tests for the in-process `Manager` (a plain-assert test plus GoogleTest concurrency and timing suites). |
| `runner.py` | Launches manager, publisher, and subscriber together, logging to `logs/`. |
| `esp32-publisher/` | PlatformIO project for an AI-Thinker ESP32-CAM that captures JPEG frames and publishes them to the manager over TCP. |

### Wire format

Every message on the socket is:

```
1 byte   msgType   'P' publish | 'S' subscribe | 'U' unsubscribe
12 bytes topic     null-padded (TOPIC_LENGTH)
4 bytes  msgLen    little-endian int; must be 0 for subscribe/unsubscribe
msgLen   payload
```

The manager forwards publishes to subscribers in the same format.

## Building the broker and clients

Requirements: CMake 3.10+, Ninja, a C++17 compiler, and
[vcpkg](https://github.com/microsoft/vcpkg) (for GoogleTest) with `VCPKG_ROOT`
set in your environment.

```sh
export VCPKG_ROOT=/path/to/vcpkg
cmake --preset default        # configures into build/ (Debug, exports compile_commands.json)
cmake --build build
```

This produces `build/manager`, `build/publisher`, `build/subscriber`, and the
test binaries.

`camera_subscriber` isn't in `CMakeLists.txt` yet; build it directly:

```sh
c++ -std=c++17 src/camera_subscriber.cpp -o build/camera_subscriber
```

## Running

Start the manager first, then any clients, each in its own terminal:

```sh
./build/manager
./build/subscriber
./build/publisher
```

In CLion, open the project folder and pick a run configuration from the
toolbar: `manager`, `publisher`, `subscriber`, or
`manager + publisher + subscriber` to start all three together (each gets its
own Run tab). The clients retry connecting for up to 5 seconds, so they can
start alongside the manager. Without vcpkg, the GoogleTest suites are skipped
and everything else still builds.

Or run all three at once with output logged to `logs/manager.txt`,
`logs/publisher.txt`, and `logs/subscriber.txt`:

```sh
python3 runner.py
```

## Tests

```sh
ctest --test-dir build
```

or run a binary directly, e.g. `./build/pubsub_test_concurrency`. The VS Code
launch config ("Debug GTest") builds and debugs the concurrency suite under LLDB.

## ESP32-CAM publisher

Requirements: [PlatformIO](https://platformio.org/), an AI-Thinker ESP32-CAM,
and a USB-TTL adapter (the board has no onboard USB-serial).

1. Set `upload_port` / `monitor_port` in `esp32-publisher/platformio.ini` to
   your adapter (`ls /dev/cu.*` on macOS).
2. Create your WiFi/manager config:

   ```sh
   cp esp32-publisher/src/wifi_secrets.h.example esp32-publisher/src/wifi_secrets.h
   ```

   Fill in your WiFi credentials and your computer's LAN IP
   (`ipconfig getifaddr en0` on macOS). `wifi_secrets.h` is git-ignored.
3. Start the manager on your computer (`./build/manager`), then flash and watch
   the serial output:

   ```sh
   cd esp32-publisher
   pio run -e esp32cam -t upload
   pio device monitor -e esp32cam
   ```

The board publishes one JPEG frame per second to `/abc`. Run
`./build/camera_subscriber` to save them as `frame_N.raw` files (open them as
`.jpg`).

### Hardware check without WiFi

The `esp32cam_serial_test` environment streams frames straight over serial so
you can check the camera without the network or manager:

```sh
cd esp32-publisher
pio run -e esp32cam_serial_test -t upload
pip install pyserial opencv-python numpy
python3 tools/live_viewer.py [serial-port]
```

Press `q` in the video window to quit.
