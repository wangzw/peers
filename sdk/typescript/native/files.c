/*
 * The peers native addon's file functions: descriptor-relative creation and
 * publication for the file-transfer engine, and the file-system facts it
 * checks. Every descriptor is close-on-exec and every failure carries the
 * POSIX errno name as the error's code.
 */

#if defined(__linux__) && !defined(_GNU_SOURCE)
#define _GNU_SOURCE
#endif

#define NAPI_VERSION 8

#include <node_api.h>
#include <uv.h>

#include <errno.h>
#include <fcntl.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include <dirent.h>
#include <pwd.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/types.h>

#if defined(__APPLE__)
#include <sys/acl.h>
#include <sys/attr.h>
#include <sys/kauth.h>
#include <sys/mount.h>
#include <sys/param.h>
#else
#include <sys/statfs.h>
#include <sys/syscall.h>
#include <sys/xattr.h>
#endif

#ifndef RENAME_NOREPLACE
#define RENAME_NOREPLACE (1 << 0)
#endif

/* read_size reads a non-negative whole number a double holds exactly, as an int64. */
static bool read_size(napi_env env, napi_value v, const char *what, int64_t *out) {
  napi_valuetype type;
  napi_typeof(env, v, &type);
  double value = 0;
  if (type != napi_number || napi_get_value_double(env, v, &value) != napi_ok) {
    char text[128];
    snprintf(text, sizeof(text), "%s must be a number", what);
    napi_throw_type_error(env, NULL, text);
    return false;
  }
  if (!(value >= 0) || value > 9007199254740991.0 || value != (double)(int64_t)value) {
    char text[128];
    snprintf(text, sizeof(text), "%s must be a non-negative whole number within the safe range", what);
    napi_throw_range_error(env, NULL, text);
    return false;
  }
  *out = (int64_t)value;
  return true;
}

/* errno_code returns the POSIX name of err, such as "EACCES". */
static const char *errno_code(int err) {
  switch (err) {
#define ERRNO_NAME(name) \
  case name:             \
    return #name
    ERRNO_NAME(EPERM);
    ERRNO_NAME(ENOENT);
    ERRNO_NAME(ESRCH);
    ERRNO_NAME(EINTR);
    ERRNO_NAME(EIO);
    ERRNO_NAME(ENXIO);
    ERRNO_NAME(E2BIG);
    ERRNO_NAME(ENOEXEC);
    ERRNO_NAME(EBADF);
    ERRNO_NAME(ECHILD);
    ERRNO_NAME(EAGAIN);
    ERRNO_NAME(ENOMEM);
    ERRNO_NAME(EACCES);
    ERRNO_NAME(EFAULT);
    ERRNO_NAME(EBUSY);
    ERRNO_NAME(EEXIST);
    ERRNO_NAME(EXDEV);
    ERRNO_NAME(ENODEV);
    ERRNO_NAME(ENOTDIR);
    ERRNO_NAME(EISDIR);
    ERRNO_NAME(EINVAL);
    ERRNO_NAME(ENFILE);
    ERRNO_NAME(EMFILE);
    ERRNO_NAME(ENOTTY);
    ERRNO_NAME(EFBIG);
    ERRNO_NAME(ENOSPC);
    ERRNO_NAME(ESPIPE);
    ERRNO_NAME(EROFS);
    ERRNO_NAME(EMLINK);
    ERRNO_NAME(EPIPE);
    ERRNO_NAME(ERANGE);
    ERRNO_NAME(ENAMETOOLONG);
    ERRNO_NAME(ENOSYS);
    ERRNO_NAME(ENOTEMPTY);
    ERRNO_NAME(ELOOP);
    ERRNO_NAME(EOVERFLOW);
    ERRNO_NAME(ENOTSOCK);
    ERRNO_NAME(EMSGSIZE);
    ERRNO_NAME(EPROTONOSUPPORT);
    ERRNO_NAME(ENOTSUP);
    ERRNO_NAME(ECONNABORTED);
    ERRNO_NAME(ECONNRESET);
    ERRNO_NAME(ETIMEDOUT);
    ERRNO_NAME(ECONNREFUSED);
    ERRNO_NAME(ENOTCONN);
    ERRNO_NAME(EDQUOT);
    ERRNO_NAME(ESTALE);
    ERRNO_NAME(EPROTO);
#if defined(EOPNOTSUPP) && EOPNOTSUPP != ENOTSUP
    ERRNO_NAME(EOPNOTSUPP);
#endif
#if defined(EWOULDBLOCK) && EWOULDBLOCK != EAGAIN
    ERRNO_NAME(EWOULDBLOCK);
#endif
#if defined(ENOATTR) && (!defined(ENODATA) || ENOATTR != ENODATA)
    ERRNO_NAME(ENOATTR);
#endif
#undef ERRNO_NAME
    default:
      return "EUNKNOWN";
  }
}

/*
 * throw_errno throws an Error whose code is err's name, whose message is
 * strerror(err), and which carries the numeric errno as Node.js does, so a
 * code Node has no name for still yields the C library's text.
 */
static void throw_errno(napi_env env, int err) {
  napi_value code;
  napi_value message;
  napi_value error;
  napi_value errno_value;
  napi_create_string_utf8(env, errno_code(err), NAPI_AUTO_LENGTH, &code);
  napi_create_string_utf8(env, strerror(err), NAPI_AUTO_LENGTH, &message);
  napi_create_error(env, code, message, &error);
  napi_create_int32(env, -err, &errno_value);
  napi_set_named_property(env, error, "errno", errno_value);
  napi_throw(env, error);
}

/* read_int32 reads v as a non-negative int32, refusing a value it would truncate. */
static bool read_int32(napi_env env, napi_value v, const char *what, int32_t *out) {
  napi_valuetype type;
  napi_typeof(env, v, &type);
  double value = 0;
  if (type != napi_number || napi_get_value_double(env, v, &value) != napi_ok) {
    char text[128];
    snprintf(text, sizeof(text), "%s must be a number", what);
    napi_throw_type_error(env, NULL, text);
    return false;
  }
  if (!(value >= 0) || value > 2147483647.0 || value != (double)(int32_t)value) {
    char text[128];
    snprintf(text, sizeof(text), "%s must be a non-negative integer within 32 bits", what);
    napi_throw_range_error(env, NULL, text);
    return false;
  }
  *out = (int32_t)value;
  return true;
}

/* bytes_arg is a name's exact bytes and length. */
typedef struct {
  char *data;
  size_t length;
} bytes_arg;

/*
 * read_name reads a name given as a string or a Buffer into bytes_arg, which
 * the caller frees; a NUL byte is refused.
 */
static bool read_name(napi_env env, napi_value v, const char *what, bytes_arg *out) {
  napi_valuetype type;
  napi_typeof(env, v, &type);
  if (type == napi_string) {
    size_t length = 0;
    if (napi_get_value_string_utf8(env, v, NULL, 0, &length) != napi_ok) {
      napi_throw_type_error(env, NULL, "the argument is not a string");
      return false;
    }
    char *copy = malloc(length + 1);
    if (copy == NULL) {
      napi_throw_error(env, "ENOMEM", "out of memory");
      return false;
    }
    napi_get_value_string_utf8(env, v, copy, length + 1, &length);
    if (strlen(copy) != length) {
      free(copy);
      napi_throw_type_error(env, NULL, "the argument contains a NUL byte");
      return false;
    }
    out->data = copy;
    out->length = length;
    return true;
  }
  bool is_buffer = false;
  napi_is_buffer(env, v, &is_buffer);
  if (!is_buffer) {
    char text[128];
    snprintf(text, sizeof(text), "%s must be a string or a Buffer", what);
    napi_throw_type_error(env, NULL, text);
    return false;
  }
  void *data = NULL;
  size_t length = 0;
  if (napi_get_buffer_info(env, v, &data, &length) != napi_ok) {
    napi_throw_type_error(env, NULL, "the argument is not a Buffer");
    return false;
  }
  if (memchr(data, '\0', length) != NULL) {
    napi_throw_type_error(env, NULL, "the argument contains a NUL byte");
    return false;
  }
  char *copy = malloc(length + 1);
  if (copy == NULL) {
    napi_throw_error(env, "ENOMEM", "out of memory");
    return false;
  }
  memcpy(copy, data, length);
  copy[length] = '\0';
  out->data = copy;
  out->length = length;
  return true;
}

/* read_bool reads v as a boolean, throwing a TypeError naming what when it is not one. */
static bool read_bool(napi_env env, napi_value v, const char *what, bool *out) {
  napi_valuetype type;
  napi_typeof(env, v, &type);
  if (type != napi_boolean) {
    char text[128];
    snprintf(text, sizeof(text), "%s must be a boolean", what);
    napi_throw_type_error(env, NULL, text);
    return false;
  }
  bool value = false;
  if (napi_get_value_bool(env, v, &value) != napi_ok) {
    return false;
  }
  *out = value;
  return true;
}

/*
 * read_string copies v into a new NUL-terminated buffer the caller frees,
 * throwing a TypeError naming what when it is not a string.
 */
static char *read_string(napi_env env, napi_value v, const char *what) {
  napi_valuetype type;
  napi_typeof(env, v, &type);
  if (type != napi_string) {
    char text[128];
    snprintf(text, sizeof(text), "%s must be a string", what);
    napi_throw_type_error(env, NULL, text);
    return NULL;
  }
  size_t length = 0;
  if (napi_get_value_string_utf8(env, v, NULL, 0, &length) != napi_ok) {
    napi_throw_type_error(env, NULL, "the argument is not a string");
    return NULL;
  }
  char *copy = malloc(length + 1);
  if (copy == NULL) {
    napi_throw_error(env, "ENOMEM", "out of memory");
    return NULL;
  }
  napi_get_value_string_utf8(env, v, copy, length + 1, &length);
  if (strlen(copy) != length) {
    free(copy);
    napi_throw_type_error(env, NULL, "the argument contains a NUL byte");
    return NULL;
  }
  return copy;
}

/* number_result returns fd as a JavaScript number. */
static napi_value number_result(napi_env env, int fd) {
  napi_value result;
  napi_create_int32(env, fd, &result);
  return result;
}

/* undefined_result returns JavaScript undefined. */
static napi_value undefined_result(napi_env env) {
  napi_value result;
  napi_get_undefined(env, &result);
  return result;
}

static napi_value files_openat_create(napi_env env, napi_callback_info info) {
  size_t argc = 2;
  napi_value argv[2];
  napi_get_cb_info(env, info, &argc, argv, NULL, NULL);
  if (argc < 2) {
    napi_throw_type_error(env, NULL, "openatCreate requires (dirFd, name)");
    return NULL;
  }
  int32_t dir_fd = 0;
  if (!read_int32(env, argv[0], "dirFd", &dir_fd)) {
    return NULL;
  }
  char *name = read_string(env, argv[1], "name");
  if (name == NULL) {
    return NULL;
  }
  int fd = openat(dir_fd, name, O_CREAT | O_EXCL | O_NOFOLLOW | O_WRONLY | O_CLOEXEC, 0600);
  int err = fd < 0 ? errno : 0;
  free(name);
  if (fd < 0) {
    throw_errno(env, err);
    return NULL;
  }
  return number_result(env, fd);
}

static napi_value files_open_dir_no_follow(napi_env env, napi_callback_info info) {
  size_t argc = 3;
  napi_value argv[3];
  napi_get_cb_info(env, info, &argc, argv, NULL, NULL);
  if (argc < 3) {
    napi_throw_type_error(env, NULL, "openDirNoFollow requires (dirFd, name, create)");
    return NULL;
  }
  int32_t dir_fd = 0;
  if (!read_int32(env, argv[0], "dirFd", &dir_fd)) {
    return NULL;
  }
  char *name = read_string(env, argv[1], "name");
  if (name == NULL) {
    return NULL;
  }
  bool create = false;
  if (!read_bool(env, argv[2], "create", &create)) {
    free(name);
    return NULL;
  }
  if (create && mkdirat(dir_fd, name, 0700) < 0 && errno != EEXIST) {
    int err = errno;
    free(name);
    throw_errno(env, err);
    return NULL;
  }
  int fd = openat(dir_fd, name, O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
  int err = fd < 0 ? errno : 0;
  free(name);
  if (fd < 0) {
    throw_errno(env, err);
    return NULL;
  }
  return number_result(env, fd);
}

static napi_value files_descriptor_path(napi_env env, napi_callback_info info) {
  size_t argc = 1;
  napi_value argv[1];
  napi_get_cb_info(env, info, &argc, argv, NULL, NULL);
  if (argc < 1) {
    napi_throw_type_error(env, NULL, "descriptorPath requires (fd)");
    return NULL;
  }
  int32_t fd = 0;
  if (!read_int32(env, argv[0], "fd", &fd)) {
    return NULL;
  }
  napi_value result;
#if defined(__APPLE__)
  char path[MAXPATHLEN];
  if (fcntl(fd, F_GETPATH, path) < 0) {
    throw_errno(env, errno);
    return NULL;
  }
  if (napi_create_buffer_copy(env, strlen(path), path, NULL, &result) != napi_ok) {
    napi_throw_error(env, "ENOMEM", "out of memory");
    return NULL;
  }
#else
  char target[32];
  snprintf(target, sizeof(target), "/proc/self/fd/%d", fd);
  size_t size = 4097;
  for (;;) {
    char *path = malloc(size);
    if (path == NULL) {
      napi_throw_error(env, "ENOMEM", "out of memory");
      return NULL;
    }
    ssize_t length = readlink(target, path, size - 1);
    if (length < 0) {
      int err = errno;
      free(path);
      throw_errno(env, err);
      return NULL;
    }
    if ((size_t)length < size - 1) {
      napi_status status = napi_create_buffer_copy(env, (size_t)length, path, NULL, &result);
      free(path);
      if (status != napi_ok) {
        napi_throw_error(env, "ENOMEM", "out of memory");
        return NULL;
      }
      break;
    }
    free(path);
    if (size >= (1U << 20)) {
      throw_errno(env, ENAMETOOLONG);
      return NULL;
    }
    size *= 16;
  }
#endif
  return result;
}

static napi_value files_linkat_no_replace(napi_env env, napi_callback_info info) {
  size_t argc = 3;
  napi_value argv[3];
  napi_get_cb_info(env, info, &argc, argv, NULL, NULL);
  if (argc < 3) {
    napi_throw_type_error(env, NULL, "linkatNoReplace requires (dirFd, from, to)");
    return NULL;
  }
  int32_t dir_fd = 0;
  if (!read_int32(env, argv[0], "dirFd", &dir_fd)) {
    return NULL;
  }
  char *from = read_string(env, argv[1], "from");
  if (from == NULL) {
    return NULL;
  }
  char *to = read_string(env, argv[2], "to");
  if (to == NULL) {
    free(from);
    return NULL;
  }
  int rc = linkat(dir_fd, from, dir_fd, to, 0);
  int err = rc < 0 ? errno : 0;
  free(from);
  free(to);
  if (rc < 0) {
    throw_errno(env, err);
    return NULL;
  }
  return undefined_result(env);
}

static napi_value files_unlinkat(napi_env env, napi_callback_info info) {
  size_t argc = 2;
  napi_value argv[2];
  napi_get_cb_info(env, info, &argc, argv, NULL, NULL);
  if (argc < 2) {
    napi_throw_type_error(env, NULL, "unlinkat requires (dirFd, name)");
    return NULL;
  }
  int32_t dir_fd = 0;
  if (!read_int32(env, argv[0], "dirFd", &dir_fd)) {
    return NULL;
  }
  bytes_arg name;
  if (!read_name(env, argv[1], "name", &name)) {
    return NULL;
  }
  int rc = unlinkat(dir_fd, name.data, 0);
  int err = rc < 0 ? errno : 0;
  free(name.data);
  if (rc < 0) {
    throw_errno(env, err);
    return NULL;
  }
  return undefined_result(env);
}

static napi_value files_openat_read(napi_env env, napi_callback_info info) {
  size_t argc = 2;
  napi_value argv[2];
  napi_get_cb_info(env, info, &argc, argv, NULL, NULL);
  if (argc < 2) {
    napi_throw_type_error(env, NULL, "openatRead requires (dirFd, name)");
    return NULL;
  }
  int32_t dir_fd = 0;
  if (!read_int32(env, argv[0], "dirFd", &dir_fd)) {
    return NULL;
  }
  bytes_arg name;
  if (!read_name(env, argv[1], "name", &name)) {
    return NULL;
  }
  int fd = openat(dir_fd, name.data, O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC);
  int err = fd < 0 ? errno : 0;
  free(name.data);
  if (fd < 0) {
    throw_errno(env, err);
    return NULL;
  }
  return number_result(env, fd);
}

/* list_entries returns the directory's entries with their status, without following links. */
static napi_value files_list_dir(napi_env env, napi_callback_info info) {
  size_t argc = 1;
  napi_value argv[1];
  napi_get_cb_info(env, info, &argc, argv, NULL, NULL);
  if (argc < 1) {
    napi_throw_type_error(env, NULL, "listDir requires (dirFd)");
    return NULL;
  }
  int32_t dir_fd = 0;
  if (!read_int32(env, argv[0], "dirFd", &dir_fd)) {
    return NULL;
  }
  /* A fresh description, so each listing starts at the directory's first entry. */
  int listing_fd = openat(dir_fd, ".", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
  if (listing_fd < 0) {
    throw_errno(env, errno);
    return NULL;
  }
  DIR *stream = fdopendir(listing_fd);
  if (stream == NULL) {
    int err = errno;
    close(listing_fd);
    throw_errno(env, err);
    return NULL;
  }
  napi_value array;
  napi_create_array(env, &array);
  uint32_t count = 0;
  int read_error = 0;
  for (;;) {
    errno = 0;
    struct dirent *entry = readdir(stream);
    if (entry == NULL) {
      read_error = errno;
      break;
    }
    if (strcmp(entry->d_name, ".") == 0 || strcmp(entry->d_name, "..") == 0) {
      continue;
    }
    struct stat status;
    if (fstatat(dir_fd, entry->d_name, &status, AT_SYMLINK_NOFOLLOW) < 0) {
      int err = errno;
      if (err == ENOENT) {
        continue;
      }
      read_error = err;
      break;
    }
    napi_value item;
    napi_value name;
    napi_value dev;
    napi_value ino;
    napi_value mode;
    napi_value size;
    napi_value blocks;
    napi_create_object(env, &item);
    napi_create_buffer_copy(env, strlen(entry->d_name), entry->d_name, NULL, &name);
    napi_create_bigint_uint64(env, (uint64_t)status.st_dev, &dev);
    napi_create_bigint_uint64(env, (uint64_t)status.st_ino, &ino);
    napi_create_uint32(env, (uint32_t)status.st_mode, &mode);
    napi_create_bigint_uint64(env, (uint64_t)status.st_size, &size);
    napi_create_bigint_uint64(env, (uint64_t)status.st_blocks, &blocks);
    napi_set_named_property(env, item, "name", name);
    napi_set_named_property(env, item, "dev", dev);
    napi_set_named_property(env, item, "ino", ino);
    napi_set_named_property(env, item, "mode", mode);
    napi_set_named_property(env, item, "size", size);
    napi_set_named_property(env, item, "blocks", blocks);
    napi_set_element(env, array, count++, item);
  }
  closedir(stream);
  if (read_error != 0) {
    throw_errno(env, read_error);
    return NULL;
  }
  return array;
}

static napi_value files_strerror(napi_env env, napi_callback_info info) {
  size_t argc = 1;
  napi_value argv[1];
  napi_get_cb_info(env, info, &argc, argv, NULL, NULL);
  if (argc < 1) {
    napi_throw_type_error(env, NULL, "strerror requires (errno)");
    return NULL;
  }
  int32_t err = 0;
  if (!read_int32(env, argv[0], "errno", &err)) {
    return NULL;
  }
  napi_value result;
  napi_create_string_utf8(env, strerror(err), NAPI_AUTO_LENGTH, &result);
  return result;
}

static napi_value files_statfs_available(napi_env env, napi_callback_info info) {
  size_t argc = 1;
  napi_value argv[1];
  napi_get_cb_info(env, info, &argc, argv, NULL, NULL);
  if (argc < 1) {
    napi_throw_type_error(env, NULL, "statfsAvailable requires (fd)");
    return NULL;
  }
  int32_t fd = 0;
  if (!read_int32(env, argv[0], "fd", &fd)) {
    return NULL;
  }
  struct statfs status;
  if (fstatfs(fd, &status) < 0) {
    throw_errno(env, errno);
    return NULL;
  }
#if defined(__linux__)
  uint64_t block = status.f_frsize != 0 ? (uint64_t)status.f_frsize : (uint64_t)status.f_bsize;
#else
  uint64_t block = (uint64_t)status.f_bsize;
#endif
  double available = (double)(uint64_t)status.f_bavail * (double)block;
  napi_value result;
  napi_create_double(env, available, &result);
  return result;
}

static napi_value files_rename_no_replace(napi_env env, napi_callback_info info) {
  size_t argc = 3;
  napi_value argv[3];
  napi_get_cb_info(env, info, &argc, argv, NULL, NULL);
  if (argc < 3) {
    napi_throw_type_error(env, NULL, "renameNoReplace requires (dirFd, from, to)");
    return NULL;
  }
  int32_t dir_fd = 0;
  if (!read_int32(env, argv[0], "dirFd", &dir_fd)) {
    return NULL;
  }
  char *from = read_string(env, argv[1], "from");
  if (from == NULL) {
    return NULL;
  }
  char *to = read_string(env, argv[2], "to");
  if (to == NULL) {
    free(from);
    return NULL;
  }
  int rc;
#if defined(__APPLE__)
  rc = renameatx_np(dir_fd, from, dir_fd, to, RENAME_EXCL);
#else
#if defined(SYS_renameat2)
  rc = (int)syscall(SYS_renameat2, dir_fd, from, dir_fd, to, RENAME_NOREPLACE);
#else
  errno = ENOSYS;
  rc = -1;
#endif
#endif
  int err = rc < 0 ? errno : 0;
  free(from);
  free(to);
  if (rc < 0) {
    throw_errno(env, err);
    return NULL;
  }
  return undefined_result(env);
}

static napi_value files_fstatfs_type(napi_env env, napi_callback_info info) {
  size_t argc = 1;
  napi_value argv[1];
  napi_get_cb_info(env, info, &argc, argv, NULL, NULL);
  if (argc < 1) {
    napi_throw_type_error(env, NULL, "fstatfsType requires (fd)");
    return NULL;
  }
  int32_t fd = 0;
  if (!read_int32(env, argv[0], "fd", &fd)) {
    return NULL;
  }
  struct statfs st;
  if (fstatfs(fd, &st) < 0) {
    throw_errno(env, errno);
    return NULL;
  }
  napi_value result;
#if defined(__APPLE__)
  napi_create_string_utf8(env, st.f_fstypename, NAPI_AUTO_LENGTH, &result);
#else
  napi_create_double(env, (double)st.f_type, &result);
#endif
  return result;
}

static napi_value files_fallocate(napi_env env, napi_callback_info info) {
  size_t argc = 3;
  napi_value argv[3];
  napi_get_cb_info(env, info, &argc, argv, NULL, NULL);
  if (argc < 3) {
    napi_throw_type_error(env, NULL, "fallocate requires (fd, offset, length)");
    return NULL;
  }
  int32_t fd = 0;
  if (!read_int32(env, argv[0], "fd", &fd)) {
    return NULL;
  }
  int64_t offset = 0;
  int64_t length = 0;
  if (!read_size(env, argv[1], "offset", &offset)) {
    return NULL;
  }
  if (!read_size(env, argv[2], "length", &length)) {
    return NULL;
  }
  if (length == 0) {
    return undefined_result(env);
  }
  int err = 0;
#if defined(__APPLE__)
  fstore_t store;
  memset(&store, 0, sizeof(store));
  store.fst_flags = F_ALLOCATECONTIG;
  store.fst_posmode = F_PEOFPOSMODE;
  store.fst_offset = 0;
  store.fst_length = (off_t)length;
  if (fcntl(fd, F_PREALLOCATE, &store) < 0) {
    store.fst_flags = F_ALLOCATEALL;
    if (fcntl(fd, F_PREALLOCATE, &store) < 0) {
      err = errno;
    }
  }
  /* A file system without preallocation allocates as the data arrives. */
  if (err == ENOTSUP || err == EINVAL || err == ENOTTY) {
    err = 0;
  }
  (void)offset;
#else
  if (fallocate(fd, 0, (off_t)offset, (off_t)length) < 0) {
    err = errno;
  }
  /* A file system without fallocate support allocates blocks as data arrives. */
  if (err == EOPNOTSUPP || err == ENOSYS || err == EINVAL) {
    err = 0;
  }
#endif
  if (err != 0) {
    throw_errno(env, err);
    return NULL;
  }
  return undefined_result(env);
}

static napi_value files_flock(napi_env env, napi_callback_info info) {
  size_t argc = 3;
  napi_value argv[3];
  napi_get_cb_info(env, info, &argc, argv, NULL, NULL);
  if (argc < 3) {
    napi_throw_type_error(env, NULL, "flock requires (fd, exclusive, nonBlocking)");
    return NULL;
  }
  int32_t fd = 0;
  if (!read_int32(env, argv[0], "fd", &fd)) {
    return NULL;
  }
  bool exclusive = false;
  bool non_blocking = false;
  if (!read_bool(env, argv[1], "exclusive", &exclusive)) {
    return NULL;
  }
  if (!read_bool(env, argv[2], "nonBlocking", &non_blocking)) {
    return NULL;
  }
  int operation = (exclusive ? LOCK_EX : LOCK_SH) | (non_blocking ? LOCK_NB : 0);
  napi_value result;
  if (flock(fd, operation) == 0) {
    napi_get_boolean(env, true, &result);
    return result;
  }
  if (errno == EWOULDBLOCK
#if EWOULDBLOCK != EAGAIN
      || errno == EAGAIN
#endif
  ) {
    napi_get_boolean(env, false, &result);
    return result;
  }
  throw_errno(env, errno);
  return NULL;
}

#if defined(__APPLE__)

/* The buffer fgetattrlist fills for ATTR_CMN_UUID: a length word, then the UUID. */
typedef struct __attribute__((aligned(4))) {
  uint32_t length;
  guid_t uuid;
} owner_uuid_buffer;

/* darwin_owner_uuid reads the directory's owner UUID, setting *error on failure. */
static bool darwin_owner_uuid(int fd, guid_t *uuid, int *error) {
  struct attrlist list;
  memset(&list, 0, sizeof(list));
  list.bitmapcount = ATTR_BIT_MAP_COUNT;
  list.commonattr = ATTR_CMN_UUID;
  owner_uuid_buffer buffer;
  memset(&buffer, 0, sizeof(buffer));
  if (fgetattrlist(fd, &list, &buffer, sizeof(buffer), 0) < 0) {
    *error = errno;
    return false;
  }
  if (buffer.length < 4 + (uint32_t)sizeof(guid_t)) {
    *error = EIO;
    return false;
  }
  memcpy(uuid, &buffer.uuid, sizeof(guid_t));
  return true;
}

/* darwin_acl_grants_others_write reports an allow entry for another principal that grants write. */
static bool darwin_acl_grants_others_write(int fd, int *error) {
  acl_t acl = acl_get_fd_np(fd, ACL_TYPE_EXTENDED);
  if (acl == NULL) {
    if (errno == ENOENT) {
      return false;
    }
    *error = errno;
    return false;
  }
  guid_t owner;
  if (!darwin_owner_uuid(fd, &owner, error)) {
    acl_free(acl);
    return false;
  }
  bool found = false;
  acl_entry_t entry;
  /* acl_get_entry succeeds with 0 and reports the end with -1 and EINVAL. */
  errno = 0;
  int rc = acl_get_entry(acl, ACL_FIRST_ENTRY, &entry);
  while (rc == 0) {
    acl_tag_t tag;
    if (acl_get_tag_type(entry, &tag) != 0) {
      *error = EIO;
      break;
    }
    /* Deny entries never refuse, and an entry for the owner grants nothing extra. */
    if (tag == ACL_EXTENDED_ALLOW) {
      void *qualifier = acl_get_qualifier(entry);
      if (qualifier == NULL) {
        *error = EIO;
        break;
      }
      bool is_owner = memcmp(qualifier, &owner, sizeof(guid_t)) == 0;
      acl_free(qualifier);
      if (!is_owner) {
        acl_permset_t perms;
        if (acl_get_permset(entry, &perms) != 0) {
          *error = EIO;
          break;
        }
        /* The generic all (1<<21) and write (1<<23) rights count too. */
        if (acl_get_perm_np(perms, ACL_WRITE_DATA) == 1 ||
            acl_get_perm_np(perms, ACL_ADD_FILE) == 1 ||
            acl_get_perm_np(perms, ACL_APPEND_DATA) == 1 ||
            acl_get_perm_np(perms, ACL_ADD_SUBDIRECTORY) == 1 ||
            acl_get_perm_np(perms, ACL_DELETE) == 1 ||
            acl_get_perm_np(perms, ACL_DELETE_CHILD) == 1 ||
            acl_get_perm_np(perms, ACL_WRITE_SECURITY) == 1 ||
            acl_get_perm_np(perms, ACL_CHANGE_OWNER) == 1 ||
            acl_get_perm_np(perms, (acl_perm_t)(1 << 21)) == 1 ||
            acl_get_perm_np(perms, (acl_perm_t)(1 << 23)) == 1) {
          found = true;
          break;
        }
      }
    }
    errno = 0;
    rc = acl_get_entry(acl, ACL_NEXT_ENTRY, &entry);
  }
  if (!found && rc == -1 && errno != EINVAL) {
    *error = errno != 0 ? errno : EIO;
  }
  acl_free(acl);
  return found && *error == 0;
}
#else
/* linux_acl_grants_others_write decodes system.posix_acl_access for a named user or group with write. */
static bool linux_acl_grants_others_write(int fd, int *error) {
  for (;;) {
    ssize_t length = fgetxattr(fd, "system.posix_acl_access", NULL, 0);
    if (length < 0) {
      int err = errno;
      if (err == ENODATA || err == ENOTSUP
#if defined(EOPNOTSUPP) && EOPNOTSUPP != ENOTSUP
          || err == EOPNOTSUPP
#endif
      ) {
        return false;
      }
      *error = err;
      return false;
    }
    if (length == 0) {
      return false;
    }
    unsigned char *buffer = malloc((size_t)length);
    if (buffer == NULL) {
      *error = ENOMEM;
      return false;
    }
    ssize_t read = fgetxattr(fd, "system.posix_acl_access", buffer, (size_t)length);
    if (read < 0) {
      int err = errno;
      free(buffer);
      if (err == ERANGE) {
        continue;
      }
      if (err == ENODATA || err == ENOTSUP
#if defined(EOPNOTSUPP) && EOPNOTSUPP != ENOTSUP
          || err == EOPNOTSUPP
#endif
      ) {
        return false;
      }
      *error = err;
      return false;
    }
    bool granted = false;
    /* A header of a little-endian version word, then 8-byte entries. */
    if (read < 4 || ((size_t)read - 4) % 8 != 0) {
      *error = EINVAL;
    } else {
      uint32_t version = 0;
      memcpy(&version, buffer, sizeof(version));
      if (version != 2) {
        *error = EINVAL;
      } else {
        for (size_t offset = 4; offset + 8 <= (size_t)read; offset += 8) {
          uint16_t tag = 0;
          uint16_t perm = 0;
          memcpy(&tag, buffer + offset, sizeof(tag));
          memcpy(&perm, buffer + offset + 2, sizeof(perm));
          /* ACL_USER is 0x02 and ACL_GROUP is 0x08; ACL_WRITE is 0x02. */
          if ((tag == 0x02 || tag == 0x08) && (perm & 0x02) != 0) {
            granted = true;
            break;
          }
        }
      }
    }
    free(buffer);
    return granted;
  }
}
#endif

static napi_value files_acl_grants_others_write(napi_env env, napi_callback_info info) {
  size_t argc = 1;
  napi_value argv[1];
  napi_get_cb_info(env, info, &argc, argv, NULL, NULL);
  if (argc < 1) {
    napi_throw_type_error(env, NULL, "aclGrantsOthersWrite requires (fd)");
    return NULL;
  }
  int32_t fd = 0;
  if (!read_int32(env, argv[0], "fd", &fd)) {
    return NULL;
  }
  bool granted;
  int err = 0;
#if defined(__APPLE__)
  granted = darwin_acl_grants_others_write(fd, &err);
#else
  granted = linux_acl_grants_others_write(fd, &err);
#endif
  if (err != 0) {
    throw_errno(env, err);
    return NULL;
  }
  napi_value result;
  napi_get_boolean(env, granted, &result);
  return result;
}

static napi_value files_fstatat_no_follow(napi_env env, napi_callback_info info) {
  size_t argc = 2;
  napi_value argv[2];
  napi_get_cb_info(env, info, &argc, argv, NULL, NULL);
  if (argc < 2) {
    napi_throw_type_error(env, NULL, "fstatatNoFollow requires (dirFd, name)");
    return NULL;
  }
  int32_t dir_fd = 0;
  if (!read_int32(env, argv[0], "dirFd", &dir_fd)) {
    return NULL;
  }
  bytes_arg name;
  if (!read_name(env, argv[1], "name", &name)) {
    return NULL;
  }
  struct stat status;
  int rc = fstatat(dir_fd, name.data, &status, AT_SYMLINK_NOFOLLOW);
  int err = rc < 0 ? errno : 0;
  free(name.data);
  if (rc < 0) {
    throw_errno(env, err);
    return NULL;
  }
  napi_value result;
  napi_value dev;
  napi_value ino;
  napi_value mode;
  napi_create_object(env, &result);
  napi_create_bigint_uint64(env, (uint64_t)status.st_dev, &dev);
  napi_create_bigint_uint64(env, (uint64_t)status.st_ino, &ino);
  napi_create_uint32(env, (uint32_t)status.st_mode, &mode);
  napi_set_named_property(env, result, "dev", dev);
  napi_set_named_property(env, result, "ino", ino);
  napi_set_named_property(env, result, "mode", mode);
  return result;
}

static napi_value files_is_case_sensitive(napi_env env, napi_callback_info info) {
  size_t argc = 1;
  napi_value argv[1];
  napi_get_cb_info(env, info, &argc, argv, NULL, NULL);
  if (argc < 1) {
    napi_throw_type_error(env, NULL, "isCaseSensitive requires (fd)");
    return NULL;
  }
  int32_t fd = 0;
  if (!read_int32(env, argv[0], "fd", &fd)) {
    return NULL;
  }
  bool sensitive = true;
#if defined(__APPLE__)
  /* An error reading the setting counts as a case-insensitive volume. */
  sensitive = fpathconf(fd, _PC_CASE_SENSITIVE) > 0;
#else
  (void)fd;
  sensitive = true;
#endif
  napi_value result;
  napi_get_boolean(env, sensitive, &result);
  return result;
}

static napi_value files_getpwuid_name(napi_env env, napi_callback_info info) {
  size_t argc = 1;
  napi_value argv[1];
  napi_get_cb_info(env, info, &argc, argv, NULL, NULL);
  if (argc < 1) {
    napi_throw_type_error(env, NULL, "getpwuidName requires (uid)");
    return NULL;
  }
  uint32_t uid = 0;
  napi_valuetype type;
  napi_typeof(env, argv[0], &type);
  double value = 0;
  if (type != napi_number || napi_get_value_double(env, argv[0], &value) != napi_ok) {
    napi_throw_type_error(env, NULL, "uid must be a number");
    return NULL;
  }
  if (!(value >= 0) || value > 4294967295.0 || value != (double)(uint32_t)value) {
    napi_throw_range_error(env, NULL, "uid must be a non-negative integer within 32 bits");
    return NULL;
  }
  uid = (uint32_t)value;
  long hint = sysconf(_SC_GETPW_R_SIZE_MAX);
  size_t size = hint > 0 ? (size_t)hint : 1024;
  if (size < 1024) {
    size = 1024;
  }
  char *buffer = malloc(size);
  napi_value result;
  if (buffer == NULL) {
    napi_create_buffer_copy(env, 0, "", NULL, &result);
    return result;
  }
  struct passwd entry;
  struct passwd *found = NULL;
  int rc = 0;
  for (;;) {
    rc = getpwuid_r((uid_t)uid, &entry, buffer, size, &found);
    if (rc != ERANGE) {
      break;
    }
    if (size >= (1U << 20)) {
      found = NULL;
      break;
    }
    size *= 2;
    char *next = realloc(buffer, size);
    if (next == NULL) {
      free(buffer);
      napi_create_buffer_copy(env, 0, "", NULL, &result);
      return result;
    }
    buffer = next;
  }
  if (rc != 0 || found == NULL || found->pw_name == NULL) {
    free(buffer);
    napi_create_buffer_copy(env, 0, "", NULL, &result);
    return result;
  }
  napi_create_buffer_copy(env, strlen(found->pw_name), found->pw_name, NULL, &result);
  free(buffer);
  return result;
}

/* transfer_files_init defines the addon's file functions on exports. */
napi_value transfer_files_init(napi_env env, napi_value exports) {
  napi_property_descriptor properties[] = {
      {"openatCreate", NULL, files_openat_create, NULL, NULL, NULL, napi_default, NULL},
      {"openDirNoFollow", NULL, files_open_dir_no_follow, NULL, NULL, NULL, napi_default, NULL},
      {"descriptorPath", NULL, files_descriptor_path, NULL, NULL, NULL, napi_default, NULL},
      {"linkatNoReplace", NULL, files_linkat_no_replace, NULL, NULL, NULL, napi_default, NULL},
      {"unlinkat", NULL, files_unlinkat, NULL, NULL, NULL, napi_default, NULL},
      {"renameNoReplace", NULL, files_rename_no_replace, NULL, NULL, NULL, napi_default, NULL},
      {"fstatfsType", NULL, files_fstatfs_type, NULL, NULL, NULL, napi_default, NULL},
      {"fallocate", NULL, files_fallocate, NULL, NULL, NULL, napi_default, NULL},
      {"flock", NULL, files_flock, NULL, NULL, NULL, napi_default, NULL},
      {"aclGrantsOthersWrite", NULL, files_acl_grants_others_write, NULL, NULL, NULL, napi_default,
       NULL},
      {"getpwuidName", NULL, files_getpwuid_name, NULL, NULL, NULL, napi_default, NULL},
      {"fstatatNoFollow", NULL, files_fstatat_no_follow, NULL, NULL, NULL, napi_default, NULL},
      {"isCaseSensitive", NULL, files_is_case_sensitive, NULL, NULL, NULL, napi_default, NULL},
      {"openatRead", NULL, files_openat_read, NULL, NULL, NULL, napi_default, NULL},
      {"listDir", NULL, files_list_dir, NULL, NULL, NULL, napi_default, NULL},
      {"statfsAvailable", NULL, files_statfs_available, NULL, NULL, NULL, napi_default, NULL},
      {"strerror", NULL, files_strerror, NULL, NULL, NULL, napi_default, NULL},
  };
  napi_define_properties(env, exports, sizeof(properties) / sizeof(properties[0]), properties);
  return exports;
}
