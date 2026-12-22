# Async Web Server

A small, single-threaded HTTP file server for Linux, written in C. It multiplexes connections with `epoll` and serves files in two ways: **zero-copy** with `sendfile(2)`, or through **Linux native asynchronous I/O** (`libaio`) with `eventfd` notifications.

It is a learning project about advanced I/O on Linux, not a production web server. See [Known limitations](#known-limitations) before exposing it to a network.

## Features

- Event loop built on `epoll`, with non-blocking sockets
- Static files sent with `sendfile`, without copying them through user space
- Dynamic files read in chunks with `io_submit` / `io_getevents`, then sent from a buffer
- Explicit state machine for each connection
- `404 Not Found` for missing files and paths outside the served categories
- Request parsing with the bundled `http-parser` library

## Requirements

- Linux (`epoll`, `eventfd`, `sendfile` and `libaio` are Linux-specific)
- GCC and Make
- The `libaio` development package

On Debian or Ubuntu:

```bash
sudo apt install build-essential libaio-dev
```

## Quick start

```bash
git clone https://github.com/kaannasurla/Async-Web-Server.git
cd Async-Web-Server
make

# The served folders are not part of the repository, so create them
mkdir -p static dynamic
echo "Hello from sendfile" > static/hello.txt
echo "Hello from libaio" > dynamic/hello.txt

./aws
```

From a second terminal:

```bash
curl -i http://localhost:8888/static/hello.txt
curl -i http://localhost:8888/dynamic/hello.txt
```

The first request returns:

```http
HTTP/1.0 200 OK
Content-Length: 20
Connection: close

Hello from sendfile
```

Files are looked up relative to the directory you start `aws` from. Stop the server with `Ctrl+C`.

## How requests are served

| Request path contains | How the file is sent |
| --- | --- |
| `static` | `sendfile` from the file to the socket |
| `dynamic` | Asynchronous reads of up to `BUFSIZ` bytes (8 KiB with glibc), each followed by `send` |
| Neither | `404 Not Found` |

If a path contains both words, `static` wins. "Dynamic" refers only to the I/O method: the file is sent unchanged and nothing is executed or generated.

Each connection carries one request and is closed after the response.

### Connection flow

```text
accept
  └─ receive and parse request
       ├─ no valid file ──> SENDING_404 ──> close
       └─ file opened ────> SENDING_HEADER
                              ├─ static ───> SENDING_DATA (sendfile) ──> close
                              └─ dynamic ──> ASYNC_ONGOING <──> SENDING_DATA ──> close
```

Every connection has its own `eventfd`, registered in the same `epoll` instance as its socket. When an asynchronous read completes, the kernel signals the `eventfd` and the event loop sends the chunk that was read.

## Configuration

Settings are compile-time constants. Run `make clean && make` after changing them.

| Setting | Location | Default |
| --- | --- | --- |
| Listening port | `AWS_LISTEN_PORT` in `aws.h` | `8888` |
| Listen backlog | `DEFAULT_LISTEN_BACKLOG` in `utils/sock_util.h` | `5` |
| Debug output | `CPPFLAGS` in `Makefile` | Enabled (`LOG_DEBUG`) |

`AWS_DOCUMENT_ROOT` and the folder constants in `aws.h` are defined but not currently used by the server, so changing them has no effect.

## Make targets

| Command | Result |
| --- | --- |
| `make` | Builds the `aws` executable |
| `make clean` | Removes the executable, object files and `../src.zip` |
| `make pack` | Runs `clean`, then archives the sources as `../src.zip` (requires `zip`) |

## Project structure

```text
.
├── aws.c            Server: event loop, connection handling, file transfer
├── aws.h            Constants, connection states and structure
├── Makefile
├── http-parser/     Bundled HTTP parser
├── samples/         Standalone example programs
└── utils/
    ├── debug.h      Logging macros
    ├── sock_util.*  TCP socket helpers
    ├── util.h       Error-handling macros
    └── w_epoll.h    Wrappers over epoll
```

## Samples

Build the main project first, because the samples link against its `sock_util.o`:

```bash
make
make -C samples
```

| Program | Port | Description |
| --- | --- | --- |
| `samples/epoll_echo_server` | 42424 | Echoes back whatever a client sends |
| `samples/http_reply_once` | 28282 | Answers a single HTTP request, then exits |

See [`samples/README`](samples/README) for usage.

## Known limitations

**Security:** the server listens on all network interfaces and does not sanitize paths. A request such as `/static/../aws.c` can read files outside `static/`, potentially anywhere the server process has access. Run it only on a trusted machine or network.

- **Dynamic serving is unreliable under load.** Files of several megabytes may arrive incomplete, and after a few hundred requests `io_submit` can start failing for every dynamic request until the server is restarted. Static files are not affected.
- **Requests must arrive in one piece.** A request whose path is split across several packets may receive a `404`.
- **The HTTP method is ignored.** `POST` is handled like `GET`, and `HEAD` responses include a body.
- **Minimal headers.** There is no `Content-Type`, keep-alive, range request or TLS support.

## License

The server, utility and header files carry `SPDX-License-Identifier: BSD-3-Clause`. The bundled `http-parser` is distributed under the MIT license; see [`http-parser/LICENSE-MIT`](http-parser/LICENSE-MIT).
