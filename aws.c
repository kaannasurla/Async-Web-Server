// SPDX-License-Identifier: BSD-3-Clause

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <assert.h>
#include <sys/types.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <sys/sendfile.h>
#include <sys/eventfd.h>
#include <libaio.h>
#include <errno.h>

#include "aws.h"
#include "utils/util.h"
#include "utils/debug.h"
#include "utils/sock_util.h"
#include "utils/w_epoll.h"

static int listenfd;

static int epollfd;

static io_context_t ctx;

static int aws_on_path_cb(http_parser *p, const char *buf, size_t len)
{
	struct connection *conn = (struct connection *)p->data;

	if (!p || !p->data || !buf) {
		ERR("Invalid parameters in path callback\n");
		return -1;
	}

	if (len >= BUFSIZ) {
		ERR("Path length exceeds buffer size\n");
		return -1;
	}

	memcpy(conn->request_path, buf, len);
	conn->request_path[len] = '\0';
	conn->have_path = 1;

	return 0;
}

static void connection_prepare_send_reply_header(struct connection *conn)
{
	if (!conn) {
		ERR("NULL connection in prepare_send_reply_header\n");
		return;
	}

	if (conn->file_size < 0) {
		ERR("Invalid file size\n");
		return;
	}

	size_t offset = 0;

	offset += snprintf(conn->send_buffer + offset,
				sizeof(conn->send_buffer) - offset,
				"HTTP/1.0 200 OK\r\n");

	offset += snprintf(conn->send_buffer + offset,
				sizeof(conn->send_buffer) - offset,
				"Content-Length: %zu\r\n",
				conn->file_size);

	offset += snprintf(conn->send_buffer + offset,
				sizeof(conn->send_buffer) - offset,
				"Connection: close\r\n\r\n");

	conn->send_len = offset;
	conn->send_pos = 0;
}

static void connection_prepare_send_404(struct connection *conn)
{
	if (!conn) {
		ERR("NULL connection in prepare_send_404\n");
		return;
	}

	size_t off = 0;

	off += snprintf(conn->send_buffer + off,
					sizeof(conn->send_buffer) - off,
					"HTTP/1.1 404 Not Found\r\n");

	off += snprintf(conn->send_buffer + off,
					sizeof(conn->send_buffer) - off,
					"Content-Length: 0\r\n");

	off += snprintf(conn->send_buffer + off,
					sizeof(conn->send_buffer) - off,
					"Connection: close\r\n\r\n");

	conn->send_len = off;
	conn->send_pos = 0;
}

static enum resource_type connection_get_resource_type(struct connection *conn)
{
	if (!conn) {
		ERR("NULL connection in get_resource_type\n");
		return RESOURCE_TYPE_NONE;
	}

	if (!conn->have_path || strlen(conn->request_path) == 0) {
		ERR("No request path available\n");
		return RESOURCE_TYPE_NONE;
	}

	char *p;

	p = strstr(conn->request_path, "static");
	if (p != NULL)
		return RESOURCE_TYPE_STATIC;

	p = strstr(conn->request_path, "dynamic");
	if (p != NULL)
		return RESOURCE_TYPE_DYNAMIC;

	return RESOURCE_TYPE_NONE;
}

struct connection *connection_create(int sockfd)
{
	if (sockfd < 0)
		return NULL;

	struct connection *conn = malloc(sizeof(struct connection));

	if (!conn)
		return NULL;

	conn->sockfd = sockfd;
	conn->state = STATE_NO_STATE;
	conn->have_path = 0;

	conn->recv_len = conn->send_len = 0;
	conn->send_pos = conn->file_pos = 0;
	conn->async_read_len = 0;
	conn->file_size = 0;

	conn->fd = conn->eventfd = -1;

	size_t sizes[] = {
		sizeof(conn->request_path),
		sizeof(conn->recv_buffer),
		sizeof(conn->send_buffer)
	};


	memset(conn->request_path, 0, sizes[0]);
	memset(conn->recv_buffer, 0, sizes[1]);
	memset(conn->send_buffer, 0, sizes[2]);

	struct iocb *iocb_ptr = &conn->iocb;

	conn->ctx = ctx;

	iocb_ptr->data = conn;

	conn->piocb[0] = iocb_ptr;



	conn->eventfd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
	if (conn->eventfd < 0) {
		ERR("Failed to create eventfd\n");
		free(conn);
		return NULL;
	}

	if (w_epoll_add_ptr_in(epollfd, conn->eventfd, conn) < 0) {
		ERR("Failed to add eventfd to epoll\n");
		close(conn->eventfd);
		free(conn);
		return NULL;
	}

	http_parser_init(&conn->request_parser, HTTP_REQUEST);
	conn->request_parser.data = conn;

	return conn;
}

static size_t calculate_async_read_size(struct connection *conn)
{
	size_t remaining;

	if (!conn)
		return 0;


	if (conn->file_pos < 0 || conn->file_pos >= conn->file_size)
		return 0;

	remaining = conn->file_size - conn->file_pos;
	return (remaining < BUFSIZ) ? remaining : BUFSIZ;
}

static int submit_async_read(struct connection *conn, size_t read_size)
{
	int ret;

	if (!conn || read_size == 0 || read_size > BUFSIZ)
		return -1;


	if (conn->fd < 0) {
		ERR("Invalid file descriptor\n");
		return -1;
	}

	io_prep_pread(&conn->iocb, conn->fd, conn->send_buffer, read_size, conn->file_pos);
	io_set_eventfd(&conn->iocb, conn->eventfd);

	ret = io_submit(conn->ctx, 1, conn->piocb);
	if (ret < 0) {
		ERR("io_submit failed\n");
		return -1;
	}

	return 0;
}

void connection_start_async_io(struct connection *conn)
{
	size_t read_size;

	if (!conn) {
		ERR("NULL connection in start_async_io\n");
		return;
	}

	if (conn->file_pos >= conn->file_size) {
		ERR("Already at end of file\n");
		return;
	}

	read_size = calculate_async_read_size(conn);
	if (read_size == 0) {
		ERR("Invalid read size\n");
		return;
	}

	if (submit_async_read(conn, read_size) < 0) {
		connection_remove(conn);
		return;
	}

	conn->state = STATE_ASYNC_ONGOING;
}

static void close_connection_resources(struct connection *conn)
{
	if (!conn)
		return;


	int fds[] = { conn->sockfd, conn->fd, conn->eventfd };

	for (int i = 0; i < 3; i++) {
		if (fds[i] < 0)
			continue;

		if (fds[i] == conn->sockfd || fds[i] == conn->eventfd)
			w_epoll_remove_ptr(epollfd, fds[i], conn);

		close(fds[i]);
	}

	conn->sockfd  = -1;
	conn->fd      = -1;
	conn->eventfd = -1;
}

void connection_remove(struct connection *conn)
{
	if (!conn)
		return;


	if (conn->state == STATE_CONNECTION_CLOSED) {
		ERR("Connection already closed\n");
		return;
	}

	close_connection_resources(conn);
	conn->state = STATE_CONNECTION_CLOSED;
	free(conn);
}

static int set_nonblocking(int sockfd)
{
	int flags;

	if (sockfd < 0) {
		ERR("Invalid socket descriptor\n");
		return -1;
	}

	flags = fcntl(sockfd, F_GETFL, 0);
	if (flags < 0) {
		ERR("fcntl F_GETFL failed\n");
		return -1;
	}

	if (fcntl(sockfd, F_SETFL, flags | O_NONBLOCK) < 0) {
		ERR("fcntl F_SETFL failed\n");
		return -1;
	}

	return 0;
}

void handle_new_connection(void)
{
	socklen_t addrlen = sizeof(struct sockaddr_in);
	struct sockaddr_in addr;
	int connectfd;
	struct connection *conn;

	connectfd = accept(listenfd, (SSA *)&addr, &addrlen);
	if (connectfd < 0) {
		ERR("accept failed\n");
		return;
	}

	if (set_nonblocking(connectfd) < 0) {
		close(connectfd);
		return;
	}

	conn = connection_create(connectfd);
	if (!conn) {
		close(connectfd);
		return;
	}

	if (w_epoll_add_ptr_in(epollfd, connectfd, conn) < 0) {
		ERR("Failed to add socket to epoll\n");
		close(connectfd);
		free(conn);
		return;
	}

	http_parser_init(&conn->request_parser, HTTP_REQUEST);
}

static ssize_t recv_from_socket(struct connection *conn)
{
	ssize_t len;

	if (!conn)
		return -1;


	if (conn->sockfd < 0) {
		ERR("Invalid socket\n");
		return -1;
	}

	if (conn->recv_len >= BUFSIZ) {
		ERR("Receive buffer full\n");
		return -1;
	}

	len = recv(conn->sockfd, conn->recv_buffer + conn->recv_len, BUFSIZ - conn->recv_len, 0);
	return len;
}

void receive_data(struct connection *conn)
{
	ssize_t len = 0;

	if (!conn)
		return;


	while ((len = recv_from_socket(conn)) > 0) {
		conn->recv_len += len;

		if (conn->recv_len >= BUFSIZ) {
			ERR("Receive buffer overflow\n");
			break;
		}
	}

	conn->recv_buffer[conn->recv_len] = '\0';

	if (len < 0) {
		if (errno == EAGAIN || errno == EWOULDBLOCK)
			return;

		ERR("Error receiving data\n");
		connection_remove(conn);
		return;
	}

	conn->state = STATE_REQUEST_RECEIVED;
}

int connection_open_file(struct connection *conn)
{
	const char *relative_path;
	char path[2 * BUFSIZ];
	struct stat st;

	if (!conn) {
		ERR("NULL connection in open_file\n");
		return -1;
	}

	if (conn->fd >= 0) {
		ERR("File already open\n");
		close(conn->fd);
	}

	relative_path = conn->request_path;

	if (strlen(relative_path) >= BUFSIZ) {
		ERR("Path too long\n");
		return -1;
	}

	snprintf(path, sizeof(path), ".%s", relative_path);

	conn->fd = open(path, O_RDONLY);
	if (conn->fd < 0)
		return -1;

	if (fstat(conn->fd, &st) < 0) {
		close(conn->fd);
		conn->fd = -1;
		return -1;
	}

	if (!S_ISREG(st.st_mode)) {
		ERR("Not a regular file\n");
		close(conn->fd);
		conn->fd = -1;
		return -1;
	}

	conn->file_size = st.st_size;
	return 0;
}

static ssize_t read_async_event(struct connection *conn)
{
	uint64_t event_count;
	struct io_event events[1];
	ssize_t s;
	int ret;

	if (!conn)
		return -1;


	if (conn->eventfd < 0) {
		ERR("Invalid eventfd\n");
		return -1;
	}

	s = read(conn->eventfd, &event_count, sizeof(event_count));
	if (s != sizeof(event_count)) {
		ERR("Failed to read eventfd\n");
		return -1;
	}

	ret = io_getevents(conn->ctx, 1, 1, events, NULL);
	if (ret < 0) {
		ERR("io_getevents failed\n");
		return -1;
	}

	if (events[0].res < 0) {
		ERR("Async read failed\n");
		return -1;
	}

	return events[0].res;
}

void connection_complete_async_io(struct connection *conn)
{
	ssize_t bytes_read;

	if (!conn) {
		ERR("NULL connection in complete_async_io\n");
		return;
	}

	if (conn->state != STATE_ASYNC_ONGOING) {
		ERR("Invalid state for async completion\n");
		return;
	}

	bytes_read = read_async_event(conn);
	if (bytes_read < 0) {
		connection_remove(conn);
		return;
	}

	if (bytes_read > BUFSIZ) {
		ERR("Read more than buffer size\n");
		connection_remove(conn);
		return;
	}

	size_t chunk_size = bytes_read;

	conn->send_len = chunk_size;
	conn->send_pos = 0;
	conn->file_pos += chunk_size;

	conn->state = STATE_SENDING_DATA;
}

int parse_header(struct connection *conn)
{
	http_parser_settings settings_on_path;

	memset(&settings_on_path, 0, sizeof(settings_on_path));
	settings_on_path.on_path = aws_on_path_cb;


	if (!conn)
		return -1;


	if (conn->recv_len == 0)
		return -1;


	conn->request_parser.data = conn;
	http_parser_execute(&conn->request_parser, &settings_on_path,
						conn->recv_buffer, conn->recv_len);

	return 0;
}

static enum connection_state send_static_chunk(struct connection *conn)
{
	off_t offset = conn->file_pos;
	ssize_t sent;

	if (!conn)
		return STATE_CONNECTION_CLOSED;


	if (conn->fd < 0) {
		ERR("Invalid file descriptor\n");
		return STATE_CONNECTION_CLOSED;
	}

	while (conn->send_len > 0) {
		sent = sendfile(conn->sockfd, conn->fd, &offset, conn->send_len);

		if (sent < 0) {
			if (errno == EAGAIN || errno == EWOULDBLOCK)
				return STATE_SENDING_DATA;

			connection_remove(conn);
			return STATE_CONNECTION_CLOSED;
		}

		size_t new_pos = conn->file_pos + sent;

		conn->file_pos = new_pos;

		conn->send_len -= sent;

		if (new_pos >= conn->file_size) {
			close(conn->fd);
			conn->fd = -1;
			return STATE_DATA_SENT;
		}
	}

	return STATE_DATA_SENT;
}

enum connection_state connection_send_static(struct connection *conn)
{
	if (!conn) {
		ERR("NULL connection in send_static\n");
		return STATE_CONNECTION_CLOSED;
	}

	if (conn->res_type != RESOURCE_TYPE_STATIC) {
		ERR("Invalid resource type for send_static\n");
		return STATE_CONNECTION_CLOSED;
	}

	return send_static_chunk(conn);
}

int connection_send_data(struct connection *conn)
{
	enum connection_state state;

	if (!conn) {
		ERR("NULL connection in send_data\n");
		return -1;
	}

	if (conn->res_type == RESOURCE_TYPE_STATIC) {
		state = connection_send_static(conn);
		int ret;

		if (state == STATE_DATA_SENT)
			ret = 0;      /* success */
		else if (state == STATE_SENDING_DATA)
			ret = 1;      /* partially */
		else
			ret = -1;     /* error */

		return ret;


	} else if (conn->res_type == RESOURCE_TYPE_DYNAMIC) {
		state = connection_send_dynamic(conn);

		if (state == STATE_DATA_SENT)
			return 0; /* success */
		else if (state == STATE_SENDING_DATA || state == STATE_ASYNC_ONGOING)
			return 1; /* partially */

		return -1; /* error */
	}

	return -1;
}

static ssize_t send_buffer_data(struct connection *conn)
{
	ssize_t sent;

	if (!conn)
		return -1;


	if (conn->sockfd < 0) {
		ERR("Invalid socket\n");
		return -1;
	}

	if (conn->send_pos >= conn->send_len)
		return 0;

	sent = send(conn->sockfd,
				conn->send_buffer + conn->send_pos,
				conn->send_len - conn->send_pos,
				0);

	return sent;
}

int connection_send_dynamic(struct connection *conn)
{
	ssize_t sent;

	if (!conn) {
		ERR("NULL connection in send_dynamic\n");
		return STATE_CONNECTION_CLOSED;
	}

	if (conn->res_type != RESOURCE_TYPE_DYNAMIC) {
		ERR("Invalid resource type for send_dynamic\n");
		return STATE_CONNECTION_CLOSED;
	}

	while (conn->send_pos < conn->send_len) {
		sent = send_buffer_data(conn);

		if (sent < 0) {
			if (errno == EAGAIN || errno == EWOULDBLOCK)
				return STATE_SENDING_DATA; /* partial */

			connection_remove(conn);
			return STATE_CONNECTION_CLOSED;
		}

		conn->send_pos += sent;
	}

	if (conn->file_pos < conn->file_size) {
		/* Reading the next chunk */
		connection_start_async_io(conn);
		return STATE_ASYNC_ONGOING;
	}

	return STATE_DATA_SENT;
}

static void process_request(struct connection *conn)
{
	if (!conn)
		return;


	int valid = 1;

	conn->res_type = connection_get_resource_type(conn);

	if (connection_open_file(conn) < 0)
		valid = 0;

	if (conn->res_type != RESOURCE_TYPE_STATIC &&
		conn->res_type != RESOURCE_TYPE_DYNAMIC)
		valid = 0;

	if (!valid) {
		connection_prepare_send_404(conn);
		conn->state = STATE_SENDING_404;
	} else {
		connection_prepare_send_reply_header(conn);
		conn->state = STATE_SENDING_HEADER;
	}

	w_epoll_update_ptr_out(epollfd, conn->sockfd, conn);
}

void handle_input(struct connection *conn)
{
	if (!conn)
		return;


	receive_data(conn);

	if (conn->have_path)
		return;

	parse_header(conn);

	int path_found = conn->have_path;

	if (!path_found) {
		connection_prepare_send_404(conn);
		w_epoll_update_ptr_out(epollfd, conn->sockfd, conn);
		conn->state = STATE_SENDING_404;
		return;
	}

	process_request(conn);
}

static void send_header_data(struct connection *conn)
{
	ssize_t len;

	if (!conn)
		return;


	len = send(conn->sockfd,
				conn->send_buffer + conn->send_pos,
				conn->send_len - conn->send_pos,
				0);

	if (len < 0) {
		if (errno == EAGAIN || errno == EWOULDBLOCK)
			return;
		ERR("Error sending data\n");
		connection_remove(conn);
		return;
	}

	conn->send_pos += len;
	if (conn->send_pos != conn->send_len)
		return;

	switch (conn->res_type) {
	case RESOURCE_TYPE_STATIC:
		conn->send_len = conn->file_size;
		conn->send_pos = 0;
		conn->state = STATE_SENDING_DATA;
		w_epoll_update_ptr_out(epollfd, conn->sockfd, conn);
		break;

	case RESOURCE_TYPE_DYNAMIC:
		connection_start_async_io(conn);
		conn->state = STATE_SENDING_DATA;
		w_epoll_update_ptr_out(epollfd, conn->sockfd, conn);
		break;

	default:
		connection_remove(conn);
		break;
	}
}

static void handle_sending_data_state(struct connection *conn)
{
	int ret;

	if (!conn)
		return;


	if (conn->sockfd < 0) {
		ERR("Invalid socket file descriptor");
		connection_remove(conn);
		return;
	}

	ret = connection_send_data(conn);

	if (ret < 0) {
		ERR("Data send error");
		connection_remove(conn);

	} else if (ret == 0) {
		connection_remove(conn);

	} else {
		if (!conn)
			return;

		if (conn->state == STATE_ASYNC_ONGOING)
			return;

		if (epollfd < 0) {
			ERR("Invalid epollfd");
			return;
		}

		w_epoll_update_ptr_out(epollfd, conn->sockfd, conn);
	}
}

static void send_404_data(struct connection *conn)
{
	if (!conn)
		return;

	/* Send 404 buffer */
		ssize_t sent = send(conn->sockfd,
						conn->send_buffer + conn->send_pos,
						conn->send_len - conn->send_pos,
						0);

	if (sent <= 0) {
		if (sent < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
			return;

		ERR("Error sending data\n");
		connection_remove(conn);
		return;
	}

	conn->send_pos += sent;
	if (conn->send_pos != conn->send_len)
		return;

	connection_remove(conn);
}

void handle_output(struct connection *conn)
{
	if (!conn)
		return;

	switch (conn->state) {
	case STATE_SENDING_HEADER:
		send_header_data(conn);
		break;

	case STATE_SENDING_DATA:
		handle_sending_data_state(conn);
		break;

	case STATE_SENDING_404:
		send_404_data(conn);
		break;

	default:
		connection_remove(conn);
		break;
	}
}

void handle_client(uint32_t event, struct connection *conn)
{
	if (!conn)
		return;

	if (event == 0) {
		ERR("No events to handle\n");
		return;
	}

	int can_continue = 1;

	if ((event & EPOLLIN) && conn->state == STATE_ASYNC_ONGOING) {
		connection_complete_async_io(conn);
		can_continue = (conn->sockfd != -1);
	}

	if (!can_continue)
		return;

	if (event & EPOLLIN)
		handle_input(conn);

	if (event & EPOLLOUT)
		handle_output(conn);
}

static int init_async_context(void)
{
	int rc = io_setup(128, &ctx);

	if (rc < 0)
		return -1;

	return 0;
}

static int create_server_socket(void)
{
	int flags;

	listenfd = tcp_create_listener(AWS_LISTEN_PORT, DEFAULT_LISTEN_BACKLOG);
	if (listenfd < 0) {
		ERR("tcp_create_listener failed\n");
		return -1;
	}

	flags = fcntl(listenfd, F_GETFL, 0);
	if (flags < 0) {
		ERR("fcntl F_GETFL failed\n");
		return -1;
	}

	flags |= O_NONBLOCK;
	if (fcntl(listenfd, F_SETFL, flags) < 0) {
		ERR("fcntl F_SETFL failed\n");
		return -1;
	}

	return 0;
}

static int initialize_server(void)
{
	if (init_async_context() < 0)
		return -1;

	epollfd = w_epoll_create();
	if (epollfd < 0) {
		ERR("w_epoll_create failed\n");
		return -1;
	}

	if (create_server_socket() < 0)
		return -1;

	if (w_epoll_add_fd_in(epollfd, listenfd) < 0) {
		ERR("w_epoll_add_fd_in failed\n");
		return -1;
	}

	return 0;
}

static void process_epoll_event(struct epoll_event *rev)
{
	struct connection *conn;

	if (!rev)
		return;

	if (rev->data.fd == listenfd) {
		handle_new_connection();
	} else {
		conn = rev->data.ptr;
		handle_client(rev->events, conn);
	}
}

int main(void)
{
	int rc;
	struct epoll_event rev;

	if (initialize_server() < 0) {
		ERR("Server initialization failed\n");
		return 1;
	}

	dlog(LOG_INFO, "Server waiting for connections on port %d\n", AWS_LISTEN_PORT);

	while (1) {
		rc = w_epoll_wait_infinite(epollfd, &rev);
		if (rc < 0) {
			ERR("w_epoll_wait_infinite failed\n");
			continue;
		}

		process_epoll_event(&rev);
	}

	close(epollfd);
	close(listenfd);
	io_destroy(ctx);

	return 0;
}
