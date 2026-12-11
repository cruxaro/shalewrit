#include <sqlite3.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#ifdef __APPLE__
#include <libproc.h>
#include <unistd.h>
#endif

typedef struct {
  sqlite3 *db;
  sqlite3_stmt *put, *del, *get, *scan;
} Store;

static void check(Store *s, int rc, int expected) {
  if (rc != expected) {
    fprintf(stderr, "SQLite error %d (expected %d): %s\n", rc, expected,
            sqlite3_errmsg(s->db));
    abort();
  }
}
static void sql(Store *s, const char *q) {
  check(s, sqlite3_exec(s->db, q, NULL, NULL, NULL), SQLITE_OK);
}
static sqlite3_stmt *prepare(Store *s, const char *q) {
  sqlite3_stmt *st = NULL;
  check(s, sqlite3_prepare_v2(s->db, q, -1, &st, NULL), SQLITE_OK);
  return st;
}
static void reset(Store *s, sqlite3_stmt *st) {
  check(s, sqlite3_reset(st), SQLITE_OK);
  check(s, sqlite3_clear_bindings(st), SQLITE_OK);
}
static void blob(Store *s, sqlite3_stmt *st, int index, const void *data,
                 int size) {
  check(s, sqlite3_bind_blob(st, index, data, size, SQLITE_STATIC), SQLITE_OK);
}
static void pragma(Store *s, const char *q, const char *want) {
  sqlite3_stmt *st = prepare(s, q);
  check(s, sqlite3_step(st), SQLITE_ROW);
  const char *v = (const char *)sqlite3_column_text(st, 0);
  if (!v || strcmp(v, want) != 0) {
    fprintf(stderr, "Unexpected %s\n", q);
    abort();
  }
  check(s, sqlite3_finalize(st), SQLITE_OK);
}
Store *bench_open(const char *path) {
  Store *s = calloc(1, sizeof(*s));
  if (!s)
    abort();
  check(s,
        sqlite3_open_v2(path, &s->db,
                        SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE |
                            SQLITE_OPEN_NOMUTEX,
                        NULL),
        SQLITE_OK);
  sql(s, "PRAGMA page_size=4096;");
  pragma(s, "PRAGMA journal_mode=WAL", "wal");
  sql(s, "PRAGMA synchronous=FULL;PRAGMA fullfsync=ON;PRAGMA "
         "checkpoint_fullfsync=ON;"
         "PRAGMA wal_autocheckpoint=1000;PRAGMA cache_size=-2048;PRAGMA "
         "mmap_size=0;");
  pragma(s, "PRAGMA synchronous", "2");
  pragma(s, "PRAGMA fullfsync", "1");
  pragma(s, "PRAGMA checkpoint_fullfsync", "1");
  pragma(s, "PRAGMA page_size", "4096");
  pragma(s, "PRAGMA wal_autocheckpoint", "1000");
  pragma(s, "PRAGMA cache_size", "-2048");
  pragma(s, "PRAGMA mmap_size", "0");
  sql(s, "CREATE TABLE IF NOT EXISTS kv(k BLOB PRIMARY KEY, v BLOB NOT NULL) "
         "WITHOUT ROWID;");
  s->put = prepare(
      s,
      "INSERT INTO kv VALUES(?1,?2) ON CONFLICT(k) DO UPDATE SET v=excluded.v");
  s->del = prepare(s, "DELETE FROM kv WHERE k=?1");
  s->get = prepare(s, "SELECT v FROM kv WHERE k=?1");
  s->scan =
      prepare(s, "SELECT k,v FROM kv WHERE k>=?1 AND k<?2 ORDER BY k LIMIT ?3");
  return s;
}
void bench_close(Store *s) {
  sqlite3_finalize(s->put);
  sqlite3_finalize(s->del);
  sqlite3_finalize(s->get);
  sqlite3_finalize(s->scan);
  check(s, sqlite3_close(s->db), SQLITE_OK);
  free(s);
}
void bench_begin(Store *s) { sql(s, "BEGIN IMMEDIATE"); }
void bench_commit(Store *s) { sql(s, "COMMIT"); }
void bench_put(Store *s, const void *key, const void *val, int n) {
  blob(s, s->put, 1, key, 8);
  blob(s, s->put, 2, val, n);
  check(s, sqlite3_step(s->put), SQLITE_DONE);
  reset(s, s->put);
}
void bench_del(Store *s, const void *key) {
  blob(s, s->del, 1, key, 8);
  check(s, sqlite3_step(s->del), SQLITE_DONE);
  reset(s, s->del);
}
int bench_get(Store *s, const void *key, void *dst, int n) {
  blob(s, s->get, 1, key, 8);
  int rc = sqlite3_step(s->get);
  if (rc == SQLITE_DONE) {
    reset(s, s->get);
    return 0;
  }
  check(s, rc, SQLITE_ROW);
  if (sqlite3_column_bytes(s->get, 0) != n)
    abort();
  memcpy(dst, sqlite3_column_blob(s->get, 0), n);
  reset(s, s->get);
  return 1;
}
typedef void (*emit)(void *, const void *, const void *, int);
void bench_scan(Store *s, const void *start, const void *end, int cap, emit row,
                void *ctx) {
  blob(s, s->scan, 1, start, 8);
  blob(s, s->scan, 2, end, 8);
  check(s, sqlite3_bind_int(s->scan, 3, cap), SQLITE_OK);
  int rc;
  while ((rc = sqlite3_step(s->scan)) == SQLITE_ROW) {
    if (sqlite3_column_bytes(s->scan, 0) != 8)
      abort();
    row(ctx, sqlite3_column_blob(s->scan, 0), sqlite3_column_blob(s->scan, 1),
        sqlite3_column_bytes(s->scan, 1));
  }
  check(s, rc, SQLITE_DONE);
  reset(s, s->scan);
}
void bench_checkpoint(Store *s) { sql(s, "PRAGMA wal_checkpoint(TRUNCATE)"); }
void bench_compact(Store *s) {
  sql(s, "VACUUM");
  bench_checkpoint(s);
}
const char *bench_sqlite_version(void) { return sqlite3_libversion(); }
uint64_t bench_rss(void) {
  struct rusage r;
  if (getrusage(RUSAGE_SELF, &r))
    abort();
#ifdef __APPLE__
  return (uint64_t)r.ru_maxrss;
#else
  return (uint64_t)r.ru_maxrss * 1024;
#endif
}
int bench_io(uint64_t *read_bytes, uint64_t *write_bytes) {
#ifdef __APPLE__
  struct rusage_info_v4 r;
  if (!proc_pid_rusage(getpid(), RUSAGE_INFO_V4, (rusage_info_t *)&r)) {
    *read_bytes = r.ri_diskio_bytesread;
    *write_bytes = r.ri_diskio_byteswritten;
    return 1;
  }
#endif
  (void)read_bytes;
  (void)write_bytes;
  return 0;
}
