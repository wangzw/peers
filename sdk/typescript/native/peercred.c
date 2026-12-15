/*
 * The peers native addon: connect an AF_UNIX socket with close-on-exec, read
 * its peer credentials, and test the account lock.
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
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#include <sys/file.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/un.h>

#if defined(__APPLE__)
#include <sys/ucred.h>
#endif

struct connect_args {
  char *path;
  int timeout_ms;
  napi_ref callback;
  napi_async_work work;
  int fd;
  int error;
  int peer_uid;
  unsigned int peer_version;
};

/* errno_code returns the POSIX name of err, such as "EACCES". */
static const char *errno_code(int err) {
  return uv_err_name(uv_translate_sys_error(err));
}

/* make_error returns an Error whose code is err's name and whose message is detail or strerror(err). */
static napi_value make_error(napi_env env, int err, const char *detail) {
  napi_value code;
  napi_value message;
  napi_value error;
  napi_create_string_utf8(env, errno_code(err), NAPI_AUTO_LENGTH, &code);
  napi_create_string_utf8(env, detail != NULL ? detail : strerror(err), NAPI_AUTO_LENGTH, &message);
  napi_create_error(env, code, message, &error);
  return error;
}

/* now_ms returns the monotonic clock in milliseconds. */
static int64_t now_ms(void) {
  struct timespec ts;
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

/* open_socket creates a close-on-exec AF_UNIX stream socket. */
static int open_socket(void) {
#if defined(__linux__)
  return socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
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
  return fd;
#endif
}

/* wait_writable waits until fd is writable or the deadline passes, setting ETIMEDOUT on expiry. */
static int wait_writable(int fd, int64_t deadline) {
  for (;;) {
    int64_t remaining = deadline - now_ms();
    if (remaining < 0) {
      remaining = 0;
    }
    struct pollfd pfd;
    pfd.fd = fd;
    pfd.events = POLLOUT;
    pfd.revents = 0;
    int rc = poll(&pfd, 1, (int)remaining);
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

/* connect_deadline connects fd to addr within timeout_ms milliseconds. */
static int connect_deadline(int fd, const struct sockaddr *addr, socklen_t len, int timeout_ms) {
  int flags = fcntl(fd, F_GETFL, 0);
  if (flags < 0) {
    return -1;
  }
  if (fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) {
    return -1;
  }
  if (connect(fd, addr, len) == 0) {
    return 0;
  }
  if (errno != EINPROGRESS && errno != EINTR) {
    return -1;
  }
  if (wait_writable(fd, now_ms() + timeout_ms) < 0) {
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

/* read_peer fills args with the credentials of the process at the other end of fd. */
static int read_peer(int fd, struct connect_args *args) {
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
  args->peer_uid = (int)cred.cr_uid;
  args->peer_version = (unsigned int)cred.cr_version;
  return 0;
#else
  struct ucred cred;
  socklen_t len = sizeof(cred);
  if (getsockopt(fd, SOL_SOCKET, SO_PEERCRED, &cred, &len) < 0) {
    return -1;
  }
  args->peer_uid = (int)cred.uid;
  return 0;
#endif
}

static void connect_execute(napi_env env, void *data) {
  (void)env;
  struct connect_args *args = data;
  if (strlen(args->path) >= sizeof(((struct sockaddr_un *)0)->sun_path)) {
    args->error = ENAMETOOLONG;
    return;
  }
  struct sockaddr_un addr;
  memset(&addr, 0, sizeof(addr));
  addr.sun_family = AF_UNIX;
  memcpy(addr.sun_path, args->path, strlen(args->path));
  int fd = open_socket();
  if (fd < 0) {
    args->error = errno;
    return;
  }
  if (connect_deadline(fd, (const struct sockaddr *)&addr, sizeof(addr), args->timeout_ms) < 0) {
    args->error = errno;
    close(fd);
    return;
  }
  if (read_peer(fd, args) < 0) {
    args->error = errno;
    close(fd);
    return;
  }
  args->fd = fd;
}

static void connect_complete(napi_env env, napi_status status, void *data) {
  struct connect_args *args = data;
  napi_value callback;
  napi_value global;
  napi_value argv[2];
  napi_value ignored;
  bool delivered = false;
  int err = status == napi_ok ? args->error : ECANCELED;
  if (napi_get_reference_value(env, args->callback, &callback) == napi_ok &&
      napi_get_global(env, &global) == napi_ok) {
    if (err == 0) {
      napi_value result;
      napi_value fd;
      napi_value uid;
      napi_create_object(env, &result);
      napi_create_int32(env, args->fd, &fd);
      napi_set_named_property(env, result, "fd", fd);
      napi_create_uint32(env, (uint32_t)args->peer_uid, &uid);
      napi_set_named_property(env, result, "uid", uid);
#if defined(__APPLE__)
      napi_value version;
      napi_create_uint32(env, args->peer_version, &version);
      napi_set_named_property(env, result, "version", version);
#endif
      napi_get_undefined(env, &argv[0]);
      argv[1] = result;
    } else {
      argv[0] = make_error(env, err, NULL);
      napi_get_undefined(env, &argv[1]);
    }
    napi_status called = napi_call_function(env, global, callback, 2, argv, &ignored);
    delivered = err == 0 && called == napi_ok;
  }
  if (!delivered && args->error == 0 && args->fd > 0) {
    close(args->fd);
  }
  napi_delete_reference(env, args->callback);
  napi_delete_async_work(env, args->work);
  free(args->path);
  free(args);
}

static napi_value connect_checked(napi_env env, napi_callback_info info) {
  size_t argc = 3;
  napi_value argv[3];
  napi_get_cb_info(env, info, &argc, argv, NULL, NULL);
  if (argc < 3) {
    napi_throw_type_error(env, NULL, "connectChecked requires (path, timeoutMs, callback)");
    return NULL;
  }
  napi_valuetype type;
  napi_typeof(env, argv[0], &type);
  if (type != napi_string) {
    napi_throw_type_error(env, NULL, "path must be a string");
    return NULL;
  }
  napi_typeof(env, argv[1], &type);
  if (type != napi_number) {
    napi_throw_type_error(env, NULL, "timeoutMs must be a number");
    return NULL;
  }
  napi_typeof(env, argv[2], &type);
  if (type != napi_function) {
    napi_throw_type_error(env, NULL, "callback must be a function");
    return NULL;
  }
  size_t path_len = 0;
  if (napi_get_value_string_utf8(env, argv[0], NULL, 0, &path_len) != napi_ok) {
    napi_throw_type_error(env, NULL, "path must be a string");
    return NULL;
  }
  int64_t timeout = 0;
  if (napi_get_value_int64(env, argv[1], &timeout) != napi_ok) {
    napi_throw_type_error(env, NULL, "timeoutMs must be a number");
    return NULL;
  }
  struct connect_args *args = calloc(1, sizeof(*args));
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
  if (napi_create_reference(env, argv[2], 1, &args->callback) != napi_ok) {
    free(args->path);
    free(args);
    napi_throw_error(env, NULL, "cannot retain the callback");
    return NULL;
  }
  napi_value name;
  napi_create_string_utf8(env, "peercred.connectChecked", NAPI_AUTO_LENGTH, &name);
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

static napi_value account_lock_held(napi_env env, napi_callback_info info) {
  size_t argc = 2;
  napi_value argv[2];
  napi_get_cb_info(env, info, &argc, argv, NULL, NULL);
  if (argc < 2) {
    napi_throw_type_error(env, NULL, "accountLockHeld requires (path, euid)");
    return NULL;
  }
  napi_valuetype type;
  napi_typeof(env, argv[0], &type);
  if (type != napi_string) {
    napi_throw_type_error(env, NULL, "path must be a string");
    return NULL;
  }
  napi_typeof(env, argv[1], &type);
  if (type != napi_number) {
    napi_throw_type_error(env, NULL, "euid must be a number");
    return NULL;
  }
  size_t path_len = 0;
  napi_get_value_string_utf8(env, argv[0], NULL, 0, &path_len);
  char *path = malloc(path_len + 1);
  if (path == NULL) {
    napi_throw_error(env, "ENOMEM", "out of memory");
    return NULL;
  }
  napi_get_value_string_utf8(env, argv[0], path, path_len + 1, &path_len);
  int64_t euid = 0;
  napi_get_value_int64(env, argv[1], &euid);
  bool held = false;
  int fd = open(path, O_RDWR | O_NOFOLLOW | O_CLOEXEC);
  free(path);
  if (fd >= 0) {
    struct stat st;
    if (fstat(fd, &st) == 0 && st.st_uid == (uid_t)euid) {
      if (flock(fd, LOCK_EX | LOCK_NB) == 0) {
        flock(fd, LOCK_UN);
      } else if (errno == EWOULDBLOCK
#if EWOULDBLOCK != EAGAIN
                 || errno == EAGAIN
#endif
      ) {
        held = true;
      }
    }
    close(fd);
  }
  napi_value result;
  napi_get_boolean(env, held, &result);
  return result;
}

/* descriptor_close_on_exec returns whether fd carries FD_CLOEXEC in its descriptor flags. */
static napi_value descriptor_close_on_exec(napi_env env, napi_callback_info info) {
  size_t argc = 1;
  napi_value argv[1];
  napi_get_cb_info(env, info, &argc, argv, NULL, NULL);
  if (argc < 1) {
    napi_throw_type_error(env, NULL, "descriptorCloseOnExec requires (fd)");
    return NULL;
  }
  int32_t fd = 0;
  if (napi_get_value_int32(env, argv[0], &fd) != napi_ok) {
    napi_throw_type_error(env, NULL, "fd must be a number");
    return NULL;
  }
  int flags = fcntl(fd, F_GETFD);
  if (flags < 0) {
    int err = errno;
    napi_throw_error(env, errno_code(err), strerror(err));
    return NULL;
  }
  napi_value result;
  napi_get_boolean(env, (flags & FD_CLOEXEC) != 0, &result);
  return result;
}

/* transfer_files_init defines the addon's file functions, which native/files.c holds. */
napi_value transfer_files_init(napi_env env, napi_value exports);
/* transfer_direct_init defines the direct-copy socket functions, which native/direct.c holds. */
napi_value transfer_direct_init(napi_env env, napi_value exports);

static napi_value init(napi_env env, napi_value exports) {
  napi_property_descriptor properties[] = {
      {"connectChecked", NULL, connect_checked, NULL, NULL, NULL, napi_default, NULL},
      {"accountLockHeld", NULL, account_lock_held, NULL, NULL, NULL, napi_default, NULL},
      {"descriptorCloseOnExec", NULL, descriptor_close_on_exec, NULL, NULL, NULL, napi_default, NULL},
  };
  napi_define_properties(env, exports, sizeof(properties) / sizeof(properties[0]), properties);
  transfer_files_init(env, exports);
  transfer_direct_init(env, exports);
  return exports;
}

NAPI_MODULE(NODE_GYP_MODULE_NAME, init)
