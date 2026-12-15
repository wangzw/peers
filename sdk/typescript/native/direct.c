/*
 * The peers native addon's direct-copy socket functions: listen, accept, connect,
 * send and receive length-prefixed frames with an SCM_RIGHTS descriptor, report
 * the peer uid and check a received descriptor is read-only.
 */

#if defined(__linux__) && !defined(_GNU_SOURCE)
#define _GNU_SOURCE
#endif

#define NAPI_VERSION 8

#include <node_api.h>
#include <uv.h>

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <poll.h>
#include <pthread.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/un.h>

#if defined(__APPLE__)
#include <sys/ucred.h>
#endif

#ifndef MSG_NOSIGNAL
#define MSG_NOSIGNAL 0
#endif

#define DIRECT_SLOTS 1024
#define DIRECT_MAX_FRAME (256u << 20)

typedef struct {
  int fd;
  int closed;
  int refs;
} fd_slot;

static fd_slot slots[DIRECT_SLOTS];
static int recv_fd_seen[DIRECT_SLOTS];
static bool slots_ready = false;
static pthread_mutex_t slots_mu = PTHREAD_MUTEX_INITIALIZER;

static void slots_ensure_locked(void) {
  if (slots_ready) {
    return;
  }
  for (int i = 0; i < DIRECT_SLOTS; i++) {
    slots[i].fd = -1;
    slots[i].closed = 0;
    slots[i].refs = 0;
    recv_fd_seen[i] = 0;
  }
  slots_ready = true;
}

static int slot_register(int fd) {
  pthread_mutex_lock(&slots_mu);
  slots_ensure_locked();
  int index = -1;
  for (int i = 0; i < DIRECT_SLOTS; i++) {
    if (slots[i].fd == -1) {
      slots[i].fd = fd;
      slots[i].closed = 0;
      slots[i].refs = 0;
      recv_fd_seen[i] = 0;
      index = i;
      break;
    }
  }
  pthread_mutex_unlock(&slots_mu);
  return index;
}

static int slot_acquire(int fd) {
  pthread_mutex_lock(&slots_mu);
  slots_ensure_locked();
  int index = -1;
  for (int i = 0; i < DIRECT_SLOTS; i++) {
    if (slots[i].fd == fd && !slots[i].closed) {
      slots[i].refs++;
      index = i;
      break;
    }
  }
  pthread_mutex_unlock(&slots_mu);
  if (index < 0) {
    errno = ECANCELED;
  }
  return index;
}

static bool slot_active_locked(int index, int fd) {
  return index >= 0 && index < DIRECT_SLOTS && slots[index].fd == fd && !slots[index].closed;
}

static void slot_release(int index) {
  if (index < 0) {
    return;
  }
  pthread_mutex_lock(&slots_mu);
  if (index < DIRECT_SLOTS) {
    if (slots[index].refs > 0) {
      slots[index].refs--;
    }
    if (slots[index].closed && slots[index].refs == 0) {
      slots[index].fd = -1;
    }
  }
  pthread_mutex_unlock(&slots_mu);
}

static void close_registered(int fd) {
  if (fd < 0) {
    return;
  }
  pthread_mutex_lock(&slots_mu);
  slots_ensure_locked();
  for (int i = 0; i < DIRECT_SLOTS; i++) {
    if (slots[i].fd == fd && !slots[i].closed) {
      slots[i].closed = 1;
      recv_fd_seen[i] = 0;
      shutdown(fd, SHUT_RDWR);
      close(fd);
      if (slots[i].refs == 0) {
        slots[i].fd = -1;
      }
      break;
    }
  }
  pthread_mutex_unlock(&slots_mu);
}

static const char *errno_name(int err) {
  const char *name = uv_err_name(uv_translate_sys_error(err));
  return name == NULL ? "EUNKNOWN" : name;
}

static napi_value make_error(napi_env env, int err) {
  napi_value code;
  napi_value message;
  napi_value error;
  napi_create_string_utf8(env, errno_name(err), NAPI_AUTO_LENGTH, &code);
  napi_create_string_utf8(env, strerror(err), NAPI_AUTO_LENGTH, &message);
  napi_create_error(env, code, message, &error);
  return error;
}

static void throw_errno(napi_env env, int err) {
  napi_throw(env, make_error(env, err));
}

static int64_t now_ms(void) {
  struct timespec ts;
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static int open_socket(void) {
#if defined(__linux__)
  int fd = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
#else
  int fd = socket(AF_UNIX, SOCK_STREAM, 0);
  if (fd < 0) {
    return -1;
  }
  if (fcntl(fd, F_SETFD, FD_CLOEXEC) < 0) {
    int err = errno;
    close(fd);
    errno = err;
    return -1;
  }
  int one = 1;
  setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof(one));
#endif
  return fd;
}

static int set_nonblocking(int fd) {
  int flags = fcntl(fd, F_GETFL, 0);
  if (flags < 0) {
    return -1;
  }
  return fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

static bool fd_read_only(int fd) {
  int flags = fcntl(fd, F_GETFL, 0);
  if (flags < 0) {
    return false;
  }
  return (flags & O_ACCMODE) == O_RDONLY;
}

static int peer_uid_of(int fd, uint32_t *uid) {
#if defined(__APPLE__)
  struct xucred cred;
  socklen_t len = sizeof(cred);
  if (getsockopt(fd, SOL_LOCAL, LOCAL_PEERCRED, &cred, &len) < 0) {
    return -1;
  }
  if (cred.cr_version != XUCRED_VERSION) {
    errno = EPROTO;
    return -1;
  }
  *uid = (uint32_t)cred.cr_uid;
  return 0;
#else
  struct ucred cred;
  socklen_t len = sizeof(cred);
  if (getsockopt(fd, SOL_SOCKET, SO_PEERCRED, &cred, &len) < 0) {
    return -1;
  }
  *uid = (uint32_t)cred.uid;
  return 0;
#endif
}

/* wait_fd polls fd for events until deadline (monotonic ms), or forever at -1. */
static int wait_fd(int fd, short events, int64_t deadline) {
  for (;;) {
    int timeout = -1;
    if (deadline >= 0) {
      int64_t remaining = deadline - now_ms();
      if (remaining < 0) {
        remaining = 0;
      }
      timeout = remaining > INT_MAX ? INT_MAX : (int)remaining;
    }
    struct pollfd pfd;
    pfd.fd = fd;
    pfd.events = events;
    pfd.revents = 0;
    int rc = poll(&pfd, 1, timeout);
    if (rc < 0 && errno == EINTR) {
      continue;
    }
    if (rc < 0) {
      return -1;
    }
    if (rc == 0) {
      errno = ETIMEDOUT;
      return -1;
    }
    return 0;
  }
}

/* wait_slot_fd polls in short slices so close_registered wakes a wait. */
static int wait_slot_fd(int slot, int fd, short events, int64_t deadline) {
  const int64_t slice_ms = 50;
  for (;;) {
    pthread_mutex_lock(&slots_mu);
    if (!slot_active_locked(slot, fd)) {
      pthread_mutex_unlock(&slots_mu);
      errno = ECANCELED;
      return -1;
    }
    pthread_mutex_unlock(&slots_mu);
    int64_t now = now_ms();
    int64_t until = now + slice_ms;
    if (deadline >= 0 && deadline < until) {
      until = deadline;
    }
    if (wait_fd(fd, events, until) < 0) {
      if (errno != ETIMEDOUT) {
        return -1;
      }
      if (deadline >= 0 && now_ms() >= deadline) {
        errno = ETIMEDOUT;
        return -1;
      }
      continue;
    }
    return 0;
  }
}

static int64_t deadline_for(int timeout_ms) {
  if (timeout_ms < 0) {
    return -1;
  }
  return now_ms() + timeout_ms;
}

/* -- directListen ------------------------------------------------------- */

static napi_value direct_listen(napi_env env, napi_callback_info info) {
  size_t argc = 1;
  napi_value argv[1];
  napi_get_cb_info(env, info, &argc, argv, NULL, NULL);
  if (argc < 1) {
    napi_throw_type_error(env, NULL, "directListen requires (path)");
    return NULL;
  }
  size_t length = 0;
  napi_valuetype type;
  napi_typeof(env, argv[0], &type);
  if (type != napi_string || napi_get_value_string_utf8(env, argv[0], NULL, 0, &length) != napi_ok) {
    napi_throw_type_error(env, NULL, "path must be a string");
    return NULL;
  }
  if (length >= sizeof(((struct sockaddr_un *)0)->sun_path)) {
    napi_throw_error(env, errno_name(ENAMETOOLONG), strerror(ENAMETOOLONG));
    return NULL;
  }
  char *path = malloc(length + 1);
  if (path == NULL) {
    napi_throw_error(env, "ENOMEM", "out of memory");
    return NULL;
  }
  napi_get_value_string_utf8(env, argv[0], path, length + 1, &length);
  int fd = open_socket();
  if (fd < 0) {
    int err = errno;
    free(path);
    throw_errno(env, err);
    return NULL;
  }
  struct sockaddr_un addr;
  memset(&addr, 0, sizeof(addr));
  addr.sun_family = AF_UNIX;
  memcpy(addr.sun_path, path, length);
  if (set_nonblocking(fd) < 0 || bind(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0 ||
      chmod(path, 0600) < 0 || listen(fd, 16) < 0) {
    int err = errno;
    close(fd);
    unlink(path);
    free(path);
    throw_errno(env, err);
    return NULL;
  }
  if (slot_register(fd) < 0) {
    close(fd);
    unlink(path);
    free(path);
    throw_errno(env, ENFILE);
    return NULL;
  }
  free(path);
  napi_value result;
  napi_create_int32(env, fd, &result);
  return result;
}

/* -- directClose -------------------------------------------------------- */

static napi_value direct_close(napi_env env, napi_callback_info info) {
  size_t argc = 1;
  napi_value argv[1];
  napi_get_cb_info(env, info, &argc, argv, NULL, NULL);
  int32_t fd = -1;
  if (argc < 1 || napi_get_value_int32(env, argv[0], &fd) != napi_ok) {
    napi_throw_type_error(env, NULL, "directClose requires (fd)");
    return NULL;
  }
  close_registered(fd);
  napi_value undefined;
  napi_get_undefined(env, &undefined);
  return undefined;
}

/* -- directIsReadOnly --------------------------------------------------- */

static napi_value direct_is_read_only(napi_env env, napi_callback_info info) {
  size_t argc = 1;
  napi_value argv[1];
  napi_get_cb_info(env, info, &argc, argv, NULL, NULL);
  int32_t fd = -1;
  if (argc < 1 || napi_get_value_int32(env, argv[0], &fd) != napi_ok) {
    napi_throw_type_error(env, NULL, "directIsReadOnly requires (fd)");
    return NULL;
  }
  napi_value result;
  napi_get_boolean(env, fd_read_only(fd), &result);
  return result;
}

/* -- directAccept ------------------------------------------------------- */

typedef struct {
  int listen_fd;
  int timeout_ms;
  int fd;
  uint32_t uid;
  int error;
  napi_ref callback;
  napi_async_work work;
} accept_args;

static void accept_execute(napi_env env, void *data) {
  (void)env;
  accept_args *args = data;
  int slot = slot_acquire(args->listen_fd);
  if (slot < 0) {
    args->error = errno;
    return;
  }
  int64_t deadline = deadline_for(args->timeout_ms);
  for (;;) {
    if (wait_slot_fd(slot, args->listen_fd, POLLIN, deadline) < 0) {
      args->error = errno;
      break;
    }
    pthread_mutex_lock(&slots_mu);
    if (!slot_active_locked(slot, args->listen_fd)) {
      pthread_mutex_unlock(&slots_mu);
      args->error = ECANCELED;
      break;
    }
    int fd = accept(args->listen_fd, NULL, NULL);
    int err = fd < 0 ? errno : 0;
    pthread_mutex_unlock(&slots_mu);
    if (fd < 0) {
      if (err == EAGAIN || err == EWOULDBLOCK || err == EINTR) {
        continue;
      }
      args->error = err;
      break;
    }
    if (fcntl(fd, F_SETFD, FD_CLOEXEC) < 0 || set_nonblocking(fd) < 0) {
      args->error = errno;
      close(fd);
      break;
    }
#if defined(__APPLE__)
    int one = 1;
    setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof(one));
#endif
    if (peer_uid_of(fd, &args->uid) < 0) {
      args->error = errno;
      close(fd);
      break;
    }
    if (slot_register(fd) < 0) {
      args->error = ENFILE;
      close(fd);
      break;
    }
    args->fd = fd;
    break;
  }
  slot_release(slot);
}

static void accept_complete(napi_env env, napi_status status, void *data) {
  accept_args *args = data;
  napi_value callback;
  napi_value global;
  napi_value argv[2];
  napi_value ignored;
  int err = status == napi_ok ? args->error : ECANCELED;
  napi_get_undefined(env, &argv[1]);
  if (err == 0) {
    napi_value result;
    napi_value fd;
    napi_value uid;
    napi_create_object(env, &result);
    napi_create_int32(env, args->fd, &fd);
    napi_set_named_property(env, result, "fd", fd);
    napi_create_uint32(env, args->uid, &uid);
    napi_set_named_property(env, result, "uid", uid);
    napi_get_undefined(env, &argv[0]);
    argv[1] = result;
  } else {
    argv[0] = make_error(env, err);
  }
  if (napi_get_reference_value(env, args->callback, &callback) == napi_ok &&
      napi_get_global(env, &global) == napi_ok) {
    napi_call_function(env, global, callback, 2, argv, &ignored);
  } else if (err == 0) {
    close_registered(args->fd);
  }
  napi_delete_reference(env, args->callback);
  napi_delete_async_work(env, args->work);
  free(args);
}

static napi_value direct_accept(napi_env env, napi_callback_info info) {
  size_t argc = 3;
  napi_value argv[3];
  napi_get_cb_info(env, info, &argc, argv, NULL, NULL);
  if (argc < 3) {
    napi_throw_type_error(env, NULL, "directAccept requires (listenFd, timeoutMs, callback)");
    return NULL;
  }
  int32_t fd = 0;
  int64_t timeout = 0;
  napi_valuetype type;
  if (napi_get_value_int32(env, argv[0], &fd) != napi_ok || fd < 0) {
    napi_throw_type_error(env, NULL, "listenFd must be a non-negative number");
    return NULL;
  }
  napi_typeof(env, argv[1], &type);
  if (type != napi_number || napi_get_value_int64(env, argv[1], &timeout) != napi_ok) {
    napi_throw_type_error(env, NULL, "timeoutMs must be a number");
    return NULL;
  }
  napi_typeof(env, argv[2], &type);
  if (type != napi_function) {
    napi_throw_type_error(env, NULL, "callback must be a function");
    return NULL;
  }
  accept_args *args = calloc(1, sizeof(*args));
  if (args == NULL) {
    napi_throw_error(env, "ENOMEM", "out of memory");
    return NULL;
  }
  args->listen_fd = fd;
  args->timeout_ms = timeout > INT_MAX ? INT_MAX : (int)timeout;
  args->fd = -1;
  if (napi_create_reference(env, argv[2], 1, &args->callback) != napi_ok) {
    free(args);
    napi_throw_error(env, NULL, "cannot retain the callback");
    return NULL;
  }
  napi_value name;
  napi_create_string_utf8(env, "direct.accept", NAPI_AUTO_LENGTH, &name);
  if (napi_create_async_work(env, NULL, name, accept_execute, accept_complete, args, &args->work) != napi_ok ||
      napi_queue_async_work(env, args->work) != napi_ok) {
    napi_delete_reference(env, args->callback);
    free(args);
    napi_throw_error(env, NULL, "cannot start the accept");
    return NULL;
  }
  napi_value undefined;
  napi_get_undefined(env, &undefined);
  return undefined;
}

/* -- directConnect ------------------------------------------------------ */

typedef struct {
  char *path;
  int timeout_ms;
  int fd;
  uint32_t uid;
  int error;
  napi_ref callback;
  napi_async_work work;
} connect_args;

static int connect_with_deadline(int fd, const struct sockaddr *addr, socklen_t len, int timeout_ms) {
  if (set_nonblocking(fd) < 0) {
    return -1;
  }
  if (connect(fd, addr, len) == 0) {
    return 0;
  }
  if (errno != EINPROGRESS && errno != EINTR) {
    return -1;
  }
  if (wait_fd(fd, POLLOUT, deadline_for(timeout_ms)) < 0) {
    return -1;
  }
  int so_error = 0;
  socklen_t so_len = sizeof(so_error);
  if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &so_error, &so_len) < 0) {
    return -1;
  }
  if (so_error != 0) {
    errno = so_error;
    return -1;
  }
  return 0;
}

static void connect_execute(napi_env env, void *data) {
  (void)env;
  connect_args *args = data;
  size_t length = strlen(args->path);
  if (length >= sizeof(((struct sockaddr_un *)0)->sun_path)) {
    args->error = ENAMETOOLONG;
    return;
  }
  struct sockaddr_un addr;
  memset(&addr, 0, sizeof(addr));
  addr.sun_family = AF_UNIX;
  memcpy(addr.sun_path, args->path, length);
  int fd = open_socket();
  if (fd < 0) {
    args->error = errno;
    return;
  }
  if (connect_with_deadline(fd, (struct sockaddr *)&addr, sizeof(addr), args->timeout_ms) < 0) {
    args->error = errno;
    close(fd);
    return;
  }
  if (peer_uid_of(fd, &args->uid) < 0) {
    args->error = errno;
    close(fd);
    return;
  }
  if (slot_register(fd) < 0) {
    args->error = ENFILE;
    close(fd);
    return;
  }
  args->fd = fd;
}

static void connect_complete(napi_env env, napi_status status, void *data) {
  connect_args *args = data;
  napi_value callback;
  napi_value global;
  napi_value argv[2];
  napi_value ignored;
  int err = status == napi_ok ? args->error : ECANCELED;
  napi_get_undefined(env, &argv[1]);
  if (err == 0) {
    napi_value result;
    napi_value fd;
    napi_value uid;
    napi_create_object(env, &result);
    napi_create_int32(env, args->fd, &fd);
    napi_set_named_property(env, result, "fd", fd);
    napi_create_uint32(env, args->uid, &uid);
    napi_set_named_property(env, result, "uid", uid);
    napi_get_undefined(env, &argv[0]);
    argv[1] = result;
  } else {
    argv[0] = make_error(env, err);
  }
  if (napi_get_reference_value(env, args->callback, &callback) == napi_ok &&
      napi_get_global(env, &global) == napi_ok) {
    napi_call_function(env, global, callback, 2, argv, &ignored);
  } else if (err == 0) {
    close_registered(args->fd);
  }
  napi_delete_reference(env, args->callback);
  napi_delete_async_work(env, args->work);
  free(args->path);
  free(args);
}

static napi_value direct_connect(napi_env env, napi_callback_info info) {
  size_t argc = 3;
  napi_value argv[3];
  napi_get_cb_info(env, info, &argc, argv, NULL, NULL);
  if (argc < 3) {
    napi_throw_type_error(env, NULL, "directConnect requires (path, timeoutMs, callback)");
    return NULL;
  }
  napi_valuetype type;
  napi_typeof(env, argv[0], &type);
  if (type != napi_string) {
    napi_throw_type_error(env, NULL, "path must be a string");
    return NULL;
  }
  int64_t timeout = 0;
  napi_typeof(env, argv[1], &type);
  if (type != napi_number || napi_get_value_int64(env, argv[1], &timeout) != napi_ok) {
    napi_throw_type_error(env, NULL, "timeoutMs must be a number");
    return NULL;
  }
  napi_typeof(env, argv[2], &type);
  if (type != napi_function) {
    napi_throw_type_error(env, NULL, "callback must be a function");
    return NULL;
  }
  size_t path_len = 0;
  napi_get_value_string_utf8(env, argv[0], NULL, 0, &path_len);
  connect_args *args = calloc(1, sizeof(*args));
  if (args == NULL) {
    napi_throw_error(env, "ENOMEM", "out of memory");
    return NULL;
  }
  args->path = malloc(path_len + 1);
  if (args->path == NULL) {
    free(args);
    napi_throw_error(env, "ENOMEM", "out of memory");
    return NULL;
  }
  napi_get_value_string_utf8(env, argv[0], args->path, path_len + 1, &path_len);
  args->timeout_ms = timeout > INT_MAX ? INT_MAX : (int)timeout;
  args->fd = -1;
  if (napi_create_reference(env, argv[2], 1, &args->callback) != napi_ok) {
    free(args->path);
    free(args);
    napi_throw_error(env, NULL, "cannot retain the callback");
    return NULL;
  }
  napi_value name;
  napi_create_string_utf8(env, "direct.connect", NAPI_AUTO_LENGTH, &name);
  if (napi_create_async_work(env, NULL, name, connect_execute, connect_complete, args, &args->work) != napi_ok ||
      napi_queue_async_work(env, args->work) != napi_ok) {
    napi_delete_reference(env, args->callback);
    free(args->path);
    free(args);
    napi_throw_error(env, NULL, "cannot start the connection");
    return NULL;
  }
  napi_value undefined;
  napi_get_undefined(env, &undefined);
  return undefined;
}

/* -- directSendFrame ---------------------------------------------------- */

typedef struct {
  int fd;
  unsigned char *data;
  size_t len;
  size_t sent;
  int pass_fd;
  int timeout_ms;
  int error;
  napi_ref callback;
  napi_async_work work;
} send_args;

static ssize_t send_chunk(int fd, const unsigned char *data, size_t len, int pass_fd) {
  if (pass_fd < 0) {
    return send(fd, data, len, MSG_NOSIGNAL | MSG_DONTWAIT);
  }
  struct msghdr msg;
  memset(&msg, 0, sizeof(msg));
  struct iovec iov;
  iov.iov_base = (void *)data;
  iov.iov_len = len;
  msg.msg_iov = &iov;
  msg.msg_iovlen = 1;
  char control[CMSG_SPACE(sizeof(int))];
  memset(control, 0, sizeof(control));
  msg.msg_control = control;
  msg.msg_controllen = sizeof(control);
  struct cmsghdr *cmsg = CMSG_FIRSTHDR(&msg);
  cmsg->cmsg_level = SOL_SOCKET;
  cmsg->cmsg_type = SCM_RIGHTS;
  cmsg->cmsg_len = CMSG_LEN(sizeof(int));
  memcpy(CMSG_DATA(cmsg), &pass_fd, sizeof(int));
  return sendmsg(fd, &msg, MSG_NOSIGNAL | MSG_DONTWAIT);
}

static void send_execute(napi_env env, void *data) {
  (void)env;
  send_args *args = data;
  int slot = slot_acquire(args->fd);
  if (slot < 0) {
    args->error = errno;
    return;
  }
  int64_t deadline = deadline_for(args->timeout_ms);
  int pass_fd = args->pass_fd;
  for (;;) {
    if (args->sent >= args->len) {
      break;
    }
    if (wait_slot_fd(slot, args->fd, POLLOUT, deadline) < 0) {
      args->error = errno;
      break;
    }
    pthread_mutex_lock(&slots_mu);
    if (!slot_active_locked(slot, args->fd)) {
      pthread_mutex_unlock(&slots_mu);
      args->error = ECANCELED;
      break;
    }
    ssize_t n = send_chunk(args->fd, args->data + args->sent, args->len - args->sent, pass_fd);
    int err = n < 0 ? errno : 0;
    pthread_mutex_unlock(&slots_mu);
    if (n > 0) {
      args->sent += (size_t)n;
      if (pass_fd >= 0) {
        pass_fd = -1;
      }
      continue;
    }
    if (n < 0 && (err == EAGAIN || err == EWOULDBLOCK || err == EINTR)) {
      continue;
    }
    args->error = n < 0 ? err : EIO;
    break;
  }
  slot_release(slot);
}

static void send_complete(napi_env env, napi_status status, void *data) {
  send_args *args = data;
  napi_value callback;
  napi_value global;
  napi_value argv[2];
  napi_value ignored;
  int err = status == napi_ok ? args->error : ECANCELED;
  if (err == 0) {
    napi_get_null(env, &argv[0]);
  } else {
    argv[0] = make_error(env, err);
  }
  napi_get_undefined(env, &argv[1]);
  if (napi_get_reference_value(env, args->callback, &callback) == napi_ok &&
      napi_get_global(env, &global) == napi_ok) {
    napi_call_function(env, global, callback, 2, argv, &ignored);
  }
  napi_delete_reference(env, args->callback);
  napi_delete_async_work(env, args->work);
  free(args->data);
  free(args);
}

static napi_value direct_send_frame(napi_env env, napi_callback_info info) {
  size_t argc = 5;
  napi_value argv[5];
  napi_get_cb_info(env, info, &argc, argv, NULL, NULL);
  if (argc < 5) {
    napi_throw_type_error(env, NULL, "directSendFrame requires (fd, data, passFd, timeoutMs, callback)");
    return NULL;
  }
  int32_t fd = 0;
  int32_t pass_fd = -1;
  int64_t timeout = 0;
  napi_valuetype type;
  if (napi_get_value_int32(env, argv[0], &fd) != napi_ok || fd < 0) {
    napi_throw_type_error(env, NULL, "fd must be a non-negative number");
    return NULL;
  }
  bool is_buffer = false;
  napi_is_buffer(env, argv[1], &is_buffer);
  napi_typedarray_type array_type;
  void *raw = NULL;
  size_t raw_len = 0;
  if (!is_buffer) {
    size_t byte_offset = 0;
    napi_value arraybuffer;
    if (napi_get_typedarray_info(env, argv[1], &array_type, &raw_len, &raw, &arraybuffer, &byte_offset) != napi_ok ||
        array_type != napi_uint8_array) {
      napi_throw_type_error(env, NULL, "data must be a Buffer or Uint8Array");
      return NULL;
    }
  } else if (napi_get_buffer_info(env, argv[1], &raw, &raw_len) != napi_ok) {
    napi_throw_type_error(env, NULL, "data must be a Buffer or Uint8Array");
    return NULL;
  }
  if (napi_get_value_int32(env, argv[2], &pass_fd) != napi_ok || pass_fd < -1) {
    napi_throw_type_error(env, NULL, "passFd must be a number");
    return NULL;
  }
  napi_typeof(env, argv[3], &type);
  if (type != napi_number || napi_get_value_int64(env, argv[3], &timeout) != napi_ok) {
    napi_throw_type_error(env, NULL, "timeoutMs must be a number");
    return NULL;
  }
  napi_typeof(env, argv[4], &type);
  if (type != napi_function) {
    napi_throw_type_error(env, NULL, "callback must be a function");
    return NULL;
  }
  send_args *args = calloc(1, sizeof(*args));
  if (args == NULL) {
    napi_throw_error(env, "ENOMEM", "out of memory");
    return NULL;
  }
  args->data = malloc(raw_len == 0 ? 1 : raw_len);
  if (args->data == NULL) {
    free(args);
    napi_throw_error(env, "ENOMEM", "out of memory");
    return NULL;
  }
  if (raw_len > 0) {
    memcpy(args->data, raw, raw_len);
  }
  args->fd = fd;
  args->len = raw_len;
  args->pass_fd = pass_fd;
  args->timeout_ms = timeout > INT_MAX ? INT_MAX : (int)timeout;
  if (napi_create_reference(env, argv[4], 1, &args->callback) != napi_ok) {
    free(args->data);
    free(args);
    napi_throw_error(env, NULL, "cannot retain the callback");
    return NULL;
  }
  napi_value name;
  napi_create_string_utf8(env, "direct.sendFrame", NAPI_AUTO_LENGTH, &name);
  if (napi_create_async_work(env, NULL, name, send_execute, send_complete, args, &args->work) != napi_ok ||
      napi_queue_async_work(env, args->work) != napi_ok) {
    napi_delete_reference(env, args->callback);
    free(args->data);
    free(args);
    napi_throw_error(env, NULL, "cannot start the send");
    return NULL;
  }
  napi_value undefined;
  napi_get_undefined(env, &undefined);
  return undefined;
}

/* -- directRecvFrame ---------------------------------------------------- */

typedef struct {
  int fd;
  int timeout_ms;
  int hard_timeout_ms;
  uint32_t max_frame;
  unsigned char *data;
  size_t len;
  int out_fd;
  int saw_fd;
  int error;
  napi_ref callback;
  napi_async_work work;
} recv_args;

/*
 * recv_exact reads want bytes. Before the first byte arrives, *deadline bounds
 * the wait; once any byte has arrived, the wait is unbounded unless the caller
 * set hard_deadline, which bounds the whole frame until it is complete, the
 * slot closes or the socket fails, so a frame is never left half-read.
 */
static int recv_exact(int slot, int fd, unsigned char *buf, size_t want, int64_t *deadline, int64_t hard_deadline, bool *started, int *out_fd) {
  size_t got = 0;
  while (got < want) {
    int64_t wait_deadline = *deadline;
    if (hard_deadline >= 0 && (wait_deadline < 0 || hard_deadline < wait_deadline)) {
      wait_deadline = hard_deadline;
    }
    if (wait_slot_fd(slot, fd, POLLIN, wait_deadline) < 0) {
      return errno;
    }
    pthread_mutex_lock(&slots_mu);
    if (!slot_active_locked(slot, fd)) {
      pthread_mutex_unlock(&slots_mu);
      return ECANCELED;
    }
    char control[CMSG_SPACE(sizeof(int) * 4)];
    struct iovec iov;
    iov.iov_base = buf + got;
    iov.iov_len = want - got;
    struct msghdr msg;
    memset(&msg, 0, sizeof(msg));
    msg.msg_iov = &iov;
    msg.msg_iovlen = 1;
    msg.msg_control = control;
    msg.msg_controllen = sizeof(control);
    ssize_t n = recvmsg(fd, &msg, MSG_DONTWAIT);
    int err = n < 0 ? errno : 0;
    if (n > 0) {
      for (struct cmsghdr *cmsg = CMSG_FIRSTHDR(&msg); cmsg != NULL; cmsg = CMSG_NXTHDR(&msg, cmsg)) {
        if (cmsg->cmsg_level == SOL_SOCKET && cmsg->cmsg_type == SCM_RIGHTS &&
            cmsg->cmsg_len >= CMSG_LEN(sizeof(int))) {
          size_t count = (cmsg->cmsg_len - CMSG_LEN(0)) / sizeof(int);
          if (count > 0 && slot >= 0 && slot < DIRECT_SLOTS) {
            recv_fd_seen[slot] = 1;
          }
          int *fds = (int *)CMSG_DATA(cmsg);
          for (size_t i = 0; i < count; i++) {
            if (*out_fd < 0) {
              *out_fd = fds[i];
              fcntl(fds[i], F_SETFD, FD_CLOEXEC);
            } else {
              close(fds[i]);
            }
          }
        }
      }
    }
    pthread_mutex_unlock(&slots_mu);
    if (n > 0) {
      got += (size_t)n;
      if (!*started) {
        *started = true;
        *deadline = -1;
      }
      continue;
    }
    if (n == 0) {
      return ECONNRESET;
    }
    if (err == EAGAIN || err == EWOULDBLOCK || err == EINTR) {
      continue;
    }
    return err;
  }
  return 0;
}

static void recv_close_fd(recv_args *args, int *out_fd) {
  if (*out_fd >= 0) {
    args->saw_fd = 1;
    close(*out_fd);
    *out_fd = -1;
  }
}

static void recv_execute(napi_env env, void *work_data) {
  (void)env;
  recv_args *args = work_data;
  int slot = slot_acquire(args->fd);
  if (slot < 0) {
    args->error = errno;
    return;
  }
  pthread_mutex_lock(&slots_mu);
  if (slot < DIRECT_SLOTS) {
    recv_fd_seen[slot] = 0;
  }
  pthread_mutex_unlock(&slots_mu);
  int64_t deadline = deadline_for(args->timeout_ms);
  int64_t hard_deadline = deadline_for(args->hard_timeout_ms);
  bool started = false;
  int out_fd = -1;
  unsigned char header[4];
  int err = recv_exact(slot, args->fd, header, sizeof(header), &deadline, hard_deadline, &started, &out_fd);
  if (err != 0) {
    recv_close_fd(args, &out_fd);
    slot_release(slot);
    args->error = err;
    return;
  }
  uint32_t length = ((uint32_t)header[0] << 24) | ((uint32_t)header[1] << 16) |
                    ((uint32_t)header[2] << 8) | (uint32_t)header[3];
  if (length == 0 || length > args->max_frame) {
    recv_close_fd(args, &out_fd);
    slot_release(slot);
    args->error = EMSGSIZE;
    return;
  }
  unsigned char *data = malloc(length);
  if (data == NULL) {
    recv_close_fd(args, &out_fd);
    slot_release(slot);
    args->error = ENOMEM;
    return;
  }
  err = recv_exact(slot, args->fd, data, length, &deadline, hard_deadline, &started, &out_fd);
  slot_release(slot);
  if (err != 0) {
    recv_close_fd(args, &out_fd);
    free(data);
    args->error = err;
    return;
  }
  args->data = data;
  args->len = length;
  args->out_fd = out_fd;
  if (out_fd >= 0) {
    args->saw_fd = 1;
  }
}

static void recv_complete(napi_env env, napi_status status, void *data) {
  recv_args *args = data;
  napi_value callback;
  napi_value global;
  napi_value argv[3];
  napi_value ignored;
  int err = status == napi_ok ? args->error : ECANCELED;
  if (err == 0) {
    napi_value result;
    napi_value buffer;
    napi_value fd;
    napi_create_object(env, &result);
    napi_create_buffer_copy(env, args->len, args->data, NULL, &buffer);
    napi_set_named_property(env, result, "data", buffer);
    napi_create_int32(env, args->out_fd, &fd);
    napi_set_named_property(env, result, "fd", fd);
    napi_get_undefined(env, &argv[0]);
    argv[1] = result;
    napi_get_boolean(env, args->out_fd >= 0, &argv[2]);
  } else {
    argv[0] = make_error(env, err);
    napi_get_undefined(env, &argv[1]);
    napi_get_boolean(env, args->saw_fd != 0, &argv[2]);
  }
  if (napi_get_reference_value(env, args->callback, &callback) == napi_ok &&
      napi_get_global(env, &global) == napi_ok) {
    napi_call_function(env, global, callback, 3, argv, &ignored);
  } else if (err == 0 && args->out_fd >= 0) {
    close(args->out_fd);
  }
  napi_delete_reference(env, args->callback);
  napi_delete_async_work(env, args->work);
  free(args->data);
  free(args);
}

static napi_value direct_recv_frame(napi_env env, napi_callback_info info) {
  size_t argc = 5;
  napi_value argv[5];
  napi_get_cb_info(env, info, &argc, argv, NULL, NULL);
  if (argc < 4) {
    napi_throw_type_error(env, NULL, "directRecvFrame requires (fd, timeoutMs, maxFrame, callback)");
    return NULL;
  }
  int32_t fd = 0;
  int64_t timeout = 0;
  int64_t hard_timeout = -1;
  double max_frame = 0;
  napi_valuetype type;
  if (napi_get_value_int32(env, argv[0], &fd) != napi_ok || fd < 0) {
    napi_throw_type_error(env, NULL, "fd must be a non-negative number");
    return NULL;
  }
  napi_typeof(env, argv[1], &type);
  if (type != napi_number || napi_get_value_int64(env, argv[1], &timeout) != napi_ok) {
    napi_throw_type_error(env, NULL, "timeoutMs must be a number");
    return NULL;
  }
  napi_typeof(env, argv[2], &type);
  if (type != napi_number || napi_get_value_double(env, argv[2], &max_frame) != napi_ok ||
      !(max_frame >= 1.0) || max_frame > (double)DIRECT_MAX_FRAME ||
      max_frame != (double)(uint32_t)max_frame) {
    napi_throw_range_error(env, "ERANGE", "maxFrame must be an integer between 1 and 268435456");
    return NULL;
  }
  napi_typeof(env, argv[3], &type);
  if (type != napi_function) {
    napi_throw_type_error(env, NULL, "callback must be a function");
    return NULL;
  }
  if (argc >= 5) {
    napi_typeof(env, argv[4], &type);
    if (type != napi_undefined && type != napi_null) {
      if (type != napi_number || napi_get_value_int64(env, argv[4], &hard_timeout) != napi_ok ||
          hard_timeout < 0) {
        napi_throw_range_error(env, "ERANGE", "hardTimeoutMs must be a non-negative number");
        return NULL;
      }
    }
  }
  recv_args *args = calloc(1, sizeof(*args));
  if (args == NULL) {
    napi_throw_error(env, "ENOMEM", "out of memory");
    return NULL;
  }
  args->fd = fd;
  args->timeout_ms = timeout > INT_MAX ? INT_MAX : (int)timeout;
  args->hard_timeout_ms = hard_timeout > INT_MAX ? INT_MAX : (int)hard_timeout;
  args->max_frame = (uint32_t)max_frame;
  args->out_fd = -1;
  if (napi_create_reference(env, argv[3], 1, &args->callback) != napi_ok) {
    free(args);
    napi_throw_error(env, NULL, "cannot retain the callback");
    return NULL;
  }
  napi_value name;
  napi_create_string_utf8(env, "direct.recvFrame", NAPI_AUTO_LENGTH, &name);
  if (napi_create_async_work(env, NULL, name, recv_execute, recv_complete, args, &args->work) != napi_ok ||
      napi_queue_async_work(env, args->work) != napi_ok) {
    napi_delete_reference(env, args->callback);
    free(args);
    napi_throw_error(env, NULL, "cannot start the receive");
    return NULL;
  }
  napi_value undefined;
  napi_get_undefined(env, &undefined);
  return undefined;
}

/* -- directRecvFdSeen --------------------------------------------------- */

static napi_value direct_recv_fd_seen(napi_env env, napi_callback_info info) {
  size_t argc = 1;
  napi_value argv[1];
  napi_get_cb_info(env, info, &argc, argv, NULL, NULL);
  int32_t fd = -1;
  if (argc < 1 || napi_get_value_int32(env, argv[0], &fd) != napi_ok || fd < 0) {
    napi_throw_type_error(env, NULL, "directRecvFdSeen requires (fd)");
    return NULL;
  }
  bool seen = false;
  pthread_mutex_lock(&slots_mu);
  slots_ensure_locked();
  for (int i = 0; i < DIRECT_SLOTS; i++) {
    if (slots[i].fd == fd && !slots[i].closed) {
      seen = recv_fd_seen[i] != 0;
      break;
    }
  }
  pthread_mutex_unlock(&slots_mu);
  napi_value result;
  napi_get_boolean(env, seen, &result);
  return result;
}

/* -- directRegisterFd --------------------------------------------------- */

static napi_value direct_register_fd(napi_env env, napi_callback_info info) {
  size_t argc = 1;
  napi_value argv[1];
  napi_get_cb_info(env, info, &argc, argv, NULL, NULL);
  int32_t fd = -1;
  if (argc < 1 || napi_get_value_int32(env, argv[0], &fd) != napi_ok || fd < 0) {
    napi_throw_type_error(env, NULL, "directRegisterFd requires (fd)");
    return NULL;
  }
  if (fcntl(fd, F_GETFD) < 0) {
    throw_errno(env, errno);
    return NULL;
  }
  if (fcntl(fd, F_SETFD, FD_CLOEXEC) < 0) {
    throw_errno(env, errno);
    return NULL;
  }
  if (slot_register(fd) < 0) {
    throw_errno(env, ENFILE);
    return NULL;
  }
  napi_value undefined;
  napi_get_undefined(env, &undefined);
  return undefined;
}

napi_value transfer_direct_init(napi_env env, napi_value exports) {
  napi_property_descriptor properties[] = {
      {"directListen", NULL, direct_listen, NULL, NULL, NULL, napi_default, NULL},
      {"directClose", NULL, direct_close, NULL, NULL, NULL, napi_default, NULL},
      {"directAccept", NULL, direct_accept, NULL, NULL, NULL, napi_default, NULL},
      {"directConnect", NULL, direct_connect, NULL, NULL, NULL, napi_default, NULL},
      {"directSendFrame", NULL, direct_send_frame, NULL, NULL, NULL, napi_default, NULL},
      {"directRecvFrame", NULL, direct_recv_frame, NULL, NULL, NULL, napi_default, NULL},
      {"directRecvFdSeen", NULL, direct_recv_fd_seen, NULL, NULL, NULL, napi_default, NULL},
      {"directIsReadOnly", NULL, direct_is_read_only, NULL, NULL, NULL, napi_default, NULL},
      {"directRegisterFd", NULL, direct_register_fd, NULL, NULL, NULL, napi_default, NULL},
  };
  napi_define_properties(env, exports, sizeof(properties) / sizeof(properties[0]), properties);
  return exports;
}
