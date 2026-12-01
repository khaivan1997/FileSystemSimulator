# SimGrid Template Project using S4U and cmake

This project contains all the cmake configuration that you need to
start your own project using the S4U interface of SimGrid, along with
several small example applications.

## How to proceed
1. Fork this repository. 
1. Remove the fork relationship. Go to **Settings (⚙)** >
   **Edit Project** and click the **"Remove fork relationship"** button.
1. Rename the repository in GitLab to match the name you want.
1. Change the project name on top of `CMakeLists.txt`.
1. (optional) copy cpp code of another S4U example, that correspond to
   what you want to build.
1. Start editing the source code. If you add more files, list them in
   the `add_executable` line of your `CMakeLists.txt` file.
   
## Dependencies
- SimGrid version 3.22 or better is required
- cmake, g++ or clang++, libboost-dev

## ElastiSim source
CMake will clone ElastiSim into `external/elastisim` if it is missing (network access required).

## Running integrated mode (ElastiSim + LustreSim)
1. Build:
   ```
   cmake -S . -B build
   cmake --build build -j 8
   cmake -S . -B cmake-build-debug
   cmake --build cmake-build-debug -j4
   ```
2. Start the scheduler (requires `elastisim-python` + `pyzmq`):
   ```
   python3 -m pip install pyzmq
   PYTHONPATH=external/elastisim-python/src python3 external/elastisim-example/algorithm/algorithm.py
   ```
3. Run the simulator (from another terminal):
   ```
   ./build/FileSystemSimulator config/elastisim_config.json integrated --log=root.threshold:info
   
   Fileoutput clion
   ./cmake-build-debug/FileSystemSimulator config/elastisim_config.json > output/runninglog 2>&1



   ```

Note: The simulator blocks on scheduling events until the scheduler connects to
the `zmq_url` specified in `config/elastisim_config.json`.

### Logging levels

Logging is configured at runtime with SimGrid's `--log` option; it is intentionally
not part of `elastisim_config.json`.

Use concise output with:

```
./build/FileSystemSimulator config/elastisim_config.json integrated --log=root.threshold:info
```

Enable detailed DEBUG output when diagnosing a request:

```
./build/FileSystemSimulator config/elastisim_config.json integrated --log=root.threshold:debug
```

To enable DEBUG only for Lustre clients, use:

```
--log=fs_client.threshold:debug
```
