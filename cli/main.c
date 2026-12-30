/*
 * musicremote sends one command to Music.app through the MusicRemote tweak:
 * write req.json {"id","action","args"} (tmp+fsync+rename), post the Darwin
 * notification com.saihgupr.musicremote.req, poll res.json every 50 ms
 * for a response carrying our id. An exclusive flock serialises calls;
 * req.json is removed on exit, res.json is left for the next call to overwrite.
 * Retries grow (3 s, 3 s, 6 s, 6 s) because a cold Music.app launch can take
 * well past 3 s; the total stays under RemoteCompanion's 20 s add-on exec
 * timeout. No answer after the last retry: exit 2.
 *
 * Album, artist and song names are resolved in MediaLibrary.sqlitedb (opened
 * read-only) and queued as Apple Music catalog IDs through queueByStore, with
 * a queueByID fallback when a track has no store ID. library and search read
 * the same database; queue album/artist take their IDs from a status reply.
 */

#include <CoreFoundation/CoreFoundation.h>
#include <ctype.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <math.h>
#include <poll.h>
#include <signal.h>
#include <spawn.h>
#include <sqlite3.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

extern char **environ;

#define DIR_PATH        "/var/mobile/Media/.musicremote"
#define DB_PATH         "/var/mobile/Media/iTunes_Control/iTunes/MediaLibrary.sqlitedb"
#define NOTIFY_REQ      "com.saihgupr.musicremote.req"
#define LOCK_WAIT_MS    2000
#define POLL_MS         50
/* Per-attempt waits: warm answers land in the first attempt; a cold
 * Music.app launch needs the longer later ones. Total 18 s. */
static const int ATTEMPT_MS_LIST[] = { 3000, 3000, 6000, 6000 };
#define MAX_ATTEMPTS ((int)(sizeof ATTEMPT_MS_LIST / sizeof ATTEMPT_MS_LIST[0]))
#define DEFAULT_LIMIT   20
#define DEFAULT_GENRE_LIMIT 30
#define SEARCH_MAX      50
#define MAX_QUERY       400
#define MAX_STORE_IDS   600
#define MAX_RECENT_IDS  200
#define MAX_RECENT_SUBS 6
#define MAX_GENRE_NODES 1024
#define GENRES_TTL_S    (7 * 86400)
#define GENRES_URL      "https://itunes.apple.com/WebObjects/MZStoreServices.woa/ws/genres?id=34"
#define SUGGEST_MAX     5
#define MAX_SQL         1536
#define MAX_FILE_BYTES  (1 << 20)
/* Handoff: how long to wait for the receiving device to report playing, and the
 * timed fallback for Remote RC Client targets that cannot report state. */
#define HANDOFF_WAIT_S  8.0
#define RC_START_WAIT_S 2.0

enum { RESP_NONE = 0, RESP_OK, RESP_ERR };

typedef struct { char buf[4096]; size_t len; } sbuf;
typedef struct { const char *action, *args; } request_t;

/* --json is set once from main; local failures use the same {"error":..}
 * shape the tweak's error responses get. --dry-run resolves the command and
 * prints what would be queued without contacting the tweak. */
static int opt_json;
static int opt_dry_run;

static void oom(void) { fputs("out of memory\n", stderr); exit(1); }

/* ---------- paths ---------- */

static char dir_path[PATH_MAX];
static char req_path[PATH_MAX];
static char tmp_path[PATH_MAX];
static char res_path[PATH_MAX];
static char lock_path[PATH_MAX];
static char genres_path[PATH_MAX];
static char recent_path[PATH_MAX];
static double g_cmd_start_s;

static int find_bin(const char *name, char *out, size_t n);
static double now_seconds(void);

/* MUSICREMOTE_DIR and MUSICREMOTE_DB override the device paths for host
 * tests; on device the defaults above are used. */
static void init_paths(void) {
	const char *d = getenv("MUSICREMOTE_DIR");
	snprintf(dir_path, sizeof dir_path, "%s", d && *d ? d : DIR_PATH);
	snprintf(req_path, sizeof req_path, "%s/req.json", dir_path);
	snprintf(tmp_path, sizeof tmp_path, "%s/req.json.tmp", dir_path);
	snprintf(res_path, sizeof res_path, "%s/res.json", dir_path);
	snprintf(lock_path, sizeof lock_path, "%s/lock", dir_path);
	snprintf(genres_path, sizeof genres_path, "%s/genres.json", dir_path);
	snprintf(recent_path, sizeof recent_path, "%s/recent_picks.json", dir_path);
}

/* ---------- request JSON ---------- */

static int sb_addf(sbuf *s, const char *fmt, ...) {
	va_list ap;
	va_start(ap, fmt);
	int n = vsnprintf(s->buf + s->len, sizeof s->buf - s->len, fmt, ap);
	va_end(ap);
	if (n < 0 || (size_t)n >= sizeof s->buf - s->len) return -1;
	s->len += (size_t)n;
	return 0;
}

/* Appends a JSON string literal; -1 if it holds a control character. */
static int sb_add_escaped(sbuf *s, const char *v) {
	if (sb_addf(s, "\"") < 0) return -1;
	for (; *v; v++) {
		unsigned char c = (unsigned char)*v;
		if (c < 0x20) return -1;
		if ((c == '"' || c == '\\') && sb_addf(s, "\\") < 0) return -1;
		if (sb_addf(s, "%c", (char)c) < 0) return -1;
	}
	return sb_addf(s, "\"");
}

static int arg_str(sbuf *a, const char *key, const char *val) {
	if (sb_addf(a, "%s\"%s\":", a->len > 1 ? "," : "", key) < 0) return -1;
	return sb_add_escaped(a, val);
}

static void arg_num(sbuf *a, const char *key, double v) {
	sb_addf(a, "%s\"%s\":%g", a->len > 1 ? "," : "", key, v);
}

/* Growable string, for the queueByStore id list: a 600-track artist does not
 * fit in sbuf. Freed by the caller. */
typedef struct { char *buf; size_t len, cap; } dbuf;

static void dbuf_reserve(dbuf *d, size_t extra) {
	if (d->len + extra + 1 <= d->cap) return;
	size_t cap = d->cap ? d->cap : 256;
	while (cap < d->len + extra + 1) cap *= 2;
	char *p = realloc(d->buf, cap);
	if (!p) oom();
	d->buf = p;
	d->cap = cap;
}

static void dbuf_add(dbuf *d, const char *s) {
	size_t n = strlen(s);
	dbuf_reserve(d, n);
	memcpy(d->buf + d->len, s, n);
	d->len += n;
	d->buf[d->len] = '\0';
}

static void dbuf_addc(dbuf *d, char c) {
	dbuf_reserve(d, 1);
	d->buf[d->len++] = c;
	d->buf[d->len] = '\0';
}

static void dbuf_addf(dbuf *d, const char *fmt, ...) {
	va_list ap, ap2;
	va_start(ap, fmt);
	va_copy(ap2, ap);
	int n = vsnprintf(NULL, 0, fmt, ap);
	va_end(ap);
	if (n < 0) { va_end(ap2); return; }
	dbuf_reserve(d, (size_t)n);
	vsnprintf(d->buf + d->len, (size_t)n + 1, fmt, ap2);
	va_end(ap2);
	d->len += (size_t)n;
}

static void dbuf_add_escaped(dbuf *d, const char *v) {
	dbuf_addc(d, '"');
	for (const unsigned char *p = (const unsigned char *)(v ? v : ""); *p; p++) {
		unsigned char c = *p;
		if (c == '"' || c == '\\') { dbuf_addc(d, '\\'); dbuf_addc(d, (char)c); }
		else if (c == '\b') dbuf_add(d, "\\b");
		else if (c == '\f') dbuf_add(d, "\\f");
		else if (c == '\n') dbuf_add(d, "\\n");
		else if (c == '\r') dbuf_add(d, "\\r");
		else if (c == '\t') dbuf_add(d, "\\t");
		else if (c < 0x20) dbuf_addf(d, "\\u%04x", c);
		else dbuf_addc(d, (char)c);
	}
	dbuf_addc(d, '"');
}

/* Appends a word to a space-separated query; -1 if it does not fit. */
static int query_add(char *q, size_t n, const char *word) {
	size_t used = strlen(q), add = strlen(word) + (used ? 1 : 0);
	if (used + add + 1 > n) return -1;
	if (used) q[used++] = ' ';
	snprintf(q + used, n - used, "%s", word);
	return 0;
}

/* ---------- files and lock ---------- */

static int mkdir_p(const char *path) {
	char tmp[PATH_MAX];
	snprintf(tmp, sizeof tmp, "%s", path);
	for (char *p = tmp + 1;; p++) {
		if (*p && *p != '/') continue;
		char c = *p;
		*p = '\0';
		int ok = mkdir(tmp, 0755) == 0 || errno == EEXIST;
		*p = c;
		if (!ok || !c) return ok ? 0 : -1;
	}
}

static int write_atomic(const char *path, const char *tmp, const char *data, size_t len) {
	int fd = open(tmp, O_WRONLY | O_CREAT | O_TRUNC, 0644), ok = fd >= 0;
	for (size_t off = 0; ok && off < len;) {
		ssize_t n = write(fd, data + off, len - off);
		if (n < 0 && errno == EINTR) continue;
		if (n <= 0) ok = 0;
		else off += (size_t)n;
	}
	if (ok) ok = fsync(fd) == 0;
	if (fd >= 0 && close(fd) != 0) ok = 0;
	if (ok && rename(tmp, path) == 0) return 0;
	unlink(tmp);
	return -1;
}

static char resbuf[MAX_FILE_BYTES + 1];

static char *read_response(void) {
	int fd = open(res_path, O_RDONLY);
	if (fd < 0) return NULL;
	size_t n = 0;
	for (ssize_t r; n < MAX_FILE_BYTES; n += (size_t)r) {
		r = read(fd, resbuf + n, MAX_FILE_BYTES - n);
		if (r < 0 && errno == EINTR) { r = 0; continue; }
		if (r <= 0) break;
	}
	close(fd);
	if (n == 0) return NULL;
	resbuf[n] = '\0';
	return resbuf;
}

/* Exclusive flock with a 2 s retry; the fd stays open until exit. It is reused
 * for every request in this process, so current's status+queue pair stays one
 * critical section instead of fighting itself for the lock. */
static int lock_fd = -1;

static int take_lock(void) {
	if (lock_fd >= 0) return lock_fd;
	int fd = open(lock_path, O_CREAT | O_RDWR, 0644);
	if (fd < 0) return -1;
	for (int waited = 0;; waited += POLL_MS) {
		if (flock(fd, LOCK_EX | LOCK_NB) == 0) {
			lock_fd = fd;
			return fd;
		}
		if (errno != EWOULDBLOCK || waited >= LOCK_WAIT_MS) { close(fd); return -1; }
		usleep(POLL_MS * 1000);
	}
}

/* ---------- minimal JSON scanning ---------- */

static const char *skip_ws(const char *p) {
	while (*p == ' ' || *p == '\t' || *p == '\n' || *p == '\r') p++;
	return p;
}

/* p is at the opening quote; returns the byte after the closing quote. */
static const char *skip_string(const char *p) {
	for (p++; *p; p++) {
		if (*p == '\\' && p[1]) p++;
		else if (*p == '"') return p + 1;
	}
	return NULL;
}

static const char *skip_value(const char *p) {
	p = skip_ws(p);
	if (*p == '"') return skip_string(p);
	if (*p == '{' || *p == '[') {
		int d = 0;
		while (*p) {
			if (*p == '"') {
				if (!(p = skip_string(p))) return NULL;
				continue;
			}
			if (*p == '{' || *p == '[') d++;
			else if ((*p == '}' || *p == ']') && --d == 0) return p + 1;
			p++;
		}
		return NULL;
	}
	while (*p && !strchr(",}] \t\n\r", *p)) p++;
	return p;
}

/* Start of a top-level key's value, or NULL when absent. */
static const char *json_value(const char *obj, const char *key) {
	const char *p = skip_ws(obj);
	if (*p != '{') return NULL;
	for (p++;;) {
		p = skip_ws(p);
		if (*p != '"') return NULL;
		const char *ke = skip_string(p);
		if (!ke) return NULL;
		size_t klen = (size_t)(ke - p - 2);
		int hit = strlen(key) == klen && !strncmp(p + 1, key, klen);
		p = skip_ws(ke);
		if (*p != ':') return NULL;
		const char *ve = skip_value(skip_ws(p + 1));
		if (!ve) return NULL;
		if (hit) return skip_ws(p + 1);
		p = skip_ws(ve);
		if (*p != ',') return NULL;
		p++;
	}
}

/* ---------- JSON string values ---------- */

static void utf8_put(unsigned cp, char *o, size_t *n) {
	if (cp < 0x80) { o[(*n)++] = (char)cp; return; }
	if (cp < 0x800) {
		o[(*n)++] = (char)(0xC0 | (cp >> 6));
		o[(*n)++] = (char)(0x80 | (cp & 63));
		return;
	}
	o[(*n)++] = (char)(0xE0 | (cp >> 12));
	o[(*n)++] = (char)(0x80 | ((cp >> 6) & 63));
	o[(*n)++] = (char)(0x80 | (cp & 63));
}

static void json_copy_string(const char *start, char *out, size_t outsz) {
	const char *end = skip_string(start), *p = start + 1;
	size_t n = 0;
	if (outsz == 0) return;
	/* Leave room for the terminator. Only an escape needs a reserve: a plain
	 * UTF-8 byte or a \\u escape costs at most 3 bytes. Reserving 5 for every
	 * character silently truncated 20-digit persistent IDs. */
	while (end && p < end - 1 && n + 1 < outsz) {
		if (*p != '\\') { out[n++] = *p++; continue; }
		unsigned cp;
		if (p[1] == 'u' && sscanf(p + 2, "%4x", &cp) == 1) {
			if (n + 3 >= outsz) break;
			p += 6;
			utf8_put(cp, out, &n);
			continue;
		}
		const char *e = strchr("\"\\/bfnrt", p[1]);
		out[n++] = e ? "\"\\/\b\f\n\r\t"[e - "\"\\/bfnrt"] : p[1];
		p += 2;
	}
	out[n] = '\0';
}

static int json_str(const char *obj, const char *key, char *out, size_t n) {
	const char *v = json_value(obj, key);
	if (!v || *v != '"') return 0;
	json_copy_string(v, out, n);
	return 1;
}

static int json_num(const char *obj, const char *key, double *out) {
	const char *v = json_value(obj, key);
	if (!v) return 0;
	char *end = NULL;
	double d = strtod(v, &end);
	if (end == v) return 0;
	*out = d;
	return 1;
}

static int json_bool(const char *obj, const char *key, int *out) {
	const char *v = json_value(obj, key);
	if (!v) return 0;
	if (!strncmp(v, "true", 4)) { *out = 1; return 1; }
	if (!strncmp(v, "false", 5)) { *out = 0; return 1; }
	double d = 0;
	if (json_num(obj, key, &d)) { *out = d != 0.0; return 1; }
	return 0;
}

static char *json_raw(const char *obj, const char *key, const char *def) {
	const char *v = json_value(obj, key), *e = v ? skip_value(v) : NULL;
	if (!v || !e) return strdup(def);
	char *p = malloc((size_t)(e - v) + 1);
	if (!p) oom();
	memcpy(p, v, (size_t)(e - v));
	p[e - v] = '\0';
	return p;
}

/* ---------- catalogue lookup, search and cache ---------- */

/* The library only knows the tracks that were added to it, which is often a
 * few songs out of a full album. iTunes' public API returns the whole running
 * order for a store ID and searches the catalogue by name, so an album can be
 * queued end to end and a name that is not in the library can still play. No
 * account or token needed. */
#define CURL_PATH "/var/jb/usr/bin/curl"
#define CATALOG_MAX 500
#define CATALOG_TIMEOUT "3"
#define CATALOG_SEARCH_TIMEOUT "3"
#define CATALOG_TTL_S   (24 * 3600)
#define CATALOG_MISS_TTL_S 3600
#define CATALOG_ARTIST_LIMIT 50
#define CATALOG_MIN_SCORE 75

typedef struct { long long id; int disc, track; } catalog_track_t;

static char *read_text_file(const char *path) {
	FILE *f = fopen(path, "rb");
	if (!f) return NULL;
	if (fseek(f, 0, SEEK_END) != 0) { fclose(f); return NULL; }
	long len = ftell(f);
	if (len < 0 || len > 8 * 1024 * 1024) { fclose(f); return NULL; }
	rewind(f);
	char *buf = malloc((size_t)len + 1);
	if (!buf) { fclose(f); return NULL; }
	size_t got = fread(buf, 1, (size_t)len, f);
	fclose(f);
	buf[got] = '\0';
	return buf;
}

/* curl with a hard timeout; false on any failure. Spawned directly because a
 * rootless device has no /bin/sh for system(). */
static int curl_get_timeout(const char *url, const char *out_path, const char *timeout_s) {
	char curl_bin[PATH_MAX];
	const char *env_curl = getenv("MUSICREMOTE_CURL");
	if (env_curl && *env_curl) {
		snprintf(curl_bin, sizeof curl_bin, "%s", env_curl);
	} else if (!find_bin("curl", curl_bin, sizeof curl_bin)) {
		snprintf(curl_bin, sizeof curl_bin, "%s", CURL_PATH);
	}
	char *argv[] = { curl_bin, (char *)"-fsS",
	                 (char *)"--max-time", (char *)timeout_s,
	                 (char *)"-o", (char *)out_path, (char *)url, NULL };
	pid_t pid;
	int status = 0;
	if (posix_spawn(&pid, curl_bin, NULL, NULL, argv, environ) != 0) return 0;
	if (waitpid(pid, &status, 0) < 0) return 0;
	return WIFEXITED(status) && WEXITSTATUS(status) == 0;
}

static unsigned long long catalog_hash(const char *s) {
	unsigned long long h = 1469598103934665603ULL;
	for (const unsigned char *p = (const unsigned char *)s; *p; p++) {
		h ^= (unsigned long long)*p;
		h *= 1099511628211ULL;
	}
	return h;
}

static void catalog_url_encode(const char *in, char *out, size_t n) {
	size_t j = 0;
	for (const unsigned char *p = (const unsigned char *)in; *p && j + 4 < n; p++) {
		if (isalnum(*p) || *p == '-' || *p == '_' || *p == '.' || *p == '~')
			out[j++] = (char)*p;
		else if (*p == ' ')
			out[j++] = '+';
		else
			j += (size_t)snprintf(out + j, n - j, "%%%02X", *p);
	}
	out[j] = '\0';
}

/* The storefront the device is set to, so catalogue results exist in the
 * account's country. MUSICREMOTE_COUNTRY overrides it for tests. */
static const char *catalog_country(void) {
	static char cc[3];
	if (cc[0]) return cc;
	const char *env = getenv("MUSICREMOTE_COUNTRY");
	if (env && strlen(env) == 2 && isalpha((unsigned char)env[0]) && isalpha((unsigned char)env[1])) {
		cc[0] = (char)toupper((unsigned char)env[0]);
		cc[1] = (char)toupper((unsigned char)env[1]);
		return cc;
	}
	char loc[64] = "";
	CFStringRef ref = (CFStringRef)CFPreferencesCopyValue(CFSTR("AppleLocale"),
	                                                      CFSTR(".GlobalPreferences"),
	                                                      CFSTR("mobile"), kCFPreferencesAnyHost);
	if (ref) {
		if (CFGetTypeID(ref) == CFStringGetTypeID())
			CFStringGetCString(ref, loc, sizeof loc, kCFStringEncodingUTF8);
		CFRelease(ref);
	}
	char region[3] = "";
	for (const char *p = loc; *p; p++) {
		if ((*p == '_' || *p == '-') && isalpha((unsigned char)p[1]) && isalpha((unsigned char)p[2])) {
			region[0] = (char)toupper((unsigned char)p[1]);
			region[1] = (char)toupper((unsigned char)p[2]);
			break;
		}
	}
	if (!region[0]) {
		CFLocaleRef cl = CFLocaleCopyCurrent();
		CFStringRef rc = cl ? (CFStringRef)CFLocaleGetValue(cl, kCFLocaleCountryCode) : NULL;
		if (rc) CFStringGetCString(rc, region, sizeof region, kCFStringEncodingUTF8);
		if (cl) CFRelease(cl);
	}
	snprintf(cc, sizeof cc, "%s", region[0] ? region : "US");
	return cc;
}

/* Lowercase storefront for music.apple.com URLs. */
static const char *catalog_country_lower(void) {
	static char lower[3];
	if (lower[0]) return lower;
	const char *cc = catalog_country();
	lower[0] = (char)tolower((unsigned char)cc[0]);
	lower[1] = cc[0] ? (char)tolower((unsigned char)cc[1]) : '\0';
	lower[2] = '\0';
	return lower;
}

/* Fetches a catalogue URL through a small on-disk cache. A hit is kept 24 h,
 * an empty answer 1 h so a miss is not requested again at once. When the
 * network fails (or rate-limits with 403/429, which curl -f reports as an
 * error) a stale cached body is used if there is one. Caller frees. */
static char *catalog_get(const char *url, const char *timeout_s) {
	char path[PATH_MAX], tmp[PATH_MAX];
	snprintf(path, sizeof path, "%s/cat-%016llx.json", dir_path, catalog_hash(url));
	snprintf(tmp, sizeof tmp, "%s.tmp", path);
	char *stale = NULL;
	struct stat st;
	if (stat(path, &st) == 0) {
		char *body = read_text_file(path);
		if (body) {
			double count = 1;
			json_num(body, "resultCount", &count);
			long long age = (long long)time(NULL) - (long long)st.st_mtime;
			if (age < (count > 0 ? CATALOG_TTL_S : CATALOG_MISS_TTL_S)) return body;
			stale = body;
		}
	}
	if (mkdir_p(dir_path) != 0) { free(stale); return NULL; }
	unlink(tmp);
	if (!curl_get_timeout(url, tmp, timeout_s)) { unlink(tmp); return stale; }
	char *body = read_text_file(tmp);
	if (!body || !json_value(body, "results")) { unlink(tmp); free(body); return stale; }
	if (rename(tmp, path) != 0) unlink(tmp);
	free(stale);
	return body;
}

static char *catalog_search_url(const char *entity, const char *attribute,
                                const char *term, int limit) {
	char enc[1024];
	catalog_url_encode(term, enc, sizeof enc);
	size_t n = strlen(enc) + 256;
	char *url = malloc(n);
	if (!url) oom();
	snprintf(url, n,
	         "https://itunes.apple.com/search?term=%s&entity=%s&limit=%d&country=%s&media=music%s%s",
	         enc, entity, limit, catalog_country(),
	         attribute ? "&attribute=" : "", attribute ? attribute : "");
	return url;
}

static char *catalog_lookup_url(long long id, const char *entity, int limit) {
	char *url = malloc(256);
	if (!url) oom();
	snprintf(url, 256,
	         "https://itunes.apple.com/lookup?id=%lld&entity=%s&limit=%d&country=%s",
	         id, entity, limit, catalog_country());
	return url;
}

static char *catalog_search(const char *entity, const char *attribute,
                            const char *term, int limit) {
	char *url = catalog_search_url(entity, attribute, term, limit);
	char *body = catalog_get(url, CATALOG_SEARCH_TIMEOUT);
	free(url);
	return body;
}

static long long catalog_collection_id(const char *json) {
	const char *results = json_value(json, "results");
	if (!results || *results != '[') return 0;
	const char *first = skip_ws(results + 1);
	if (*first != '{') return 0;
	double value = 0;
	if (!json_num(first, "collectionId", &value) || value <= 0) return 0;
	return (long long)value;
}

static int catalog_parse_tracks(const char *json, catalog_track_t *out, int max) {
	const char *results = json_value(json, "results");
	if (!results || *results != '[') return 0;
	int n = 0;
	const char *p = results + 1;
	for (;;) {
		p = skip_ws(p);
		if (*p == ',') { p++; continue; }
		if (*p != '{') break;
		const char *end = skip_value(p);
		if (!end) break;
		char wrapper[24] = "";
		double id = 0, disc = 1, track = 0;
		if (json_str(p, "wrapperType", wrapper, sizeof wrapper) &&
		    !strcmp(wrapper, "track") &&
		    json_num(p, "trackId", &id) && id > 0 &&
		    json_num(p, "trackNumber", &track) && track > 0) {
			if (!json_num(p, "discNumber", &disc) || disc < 1) disc = 1;
			if (n < max) {
				out[n].id = (long long)id;
				out[n].disc = (int)disc;
				out[n].track = (int)track;
				n++;
			}
		}
		p = end;
	}
	return n;
}

/* Full running order of a catalogue album, in play order. */
static int catalog_collection_tracks(long long collection, long long *ids, int max) {
	if (collection <= 0 || max <= 0) return 0;
	char *url = catalog_lookup_url(collection, "song", 200);
	char *body = catalog_get(url, CATALOG_TIMEOUT);
	free(url);
	if (!body) return 0;
	catalog_track_t tracks[CATALOG_MAX];
	int n = catalog_parse_tracks(body, tracks, CATALOG_MAX);
	free(body);
	if (n <= 0) return 0;

	/* iTunes returns album order already, but discs make that an assumption. */
	for (int i = 1; i < n; i++) {
		catalog_track_t key = tracks[i];
		int j = i - 1;
		while (j >= 0 && (tracks[j].disc > key.disc ||
		                  (tracks[j].disc == key.disc && tracks[j].track > key.track))) {
			tracks[j + 1] = tracks[j];
			j--;
		}
		tracks[j + 1] = key;
	}
	if (n > max) n = max;
	for (int i = 0; i < n; i++) ids[i] = tracks[i].id;
	return n;
}

/* Album tracks in play order for the album that contains anchor, or 0 when the
 * lookup fails or the store does not know it. The collection ID is handed back
 * even when the running order cannot be fetched, so the album page can still
 * be opened. */
static int catalog_album_ids(long long anchor, long long *ids, int max,
                             long long *out_collection) {
	if (out_collection) *out_collection = 0;
	if (anchor == 0 || max <= 0) return 0;
	char *url = catalog_lookup_url(anchor, "song", 5);
	char *body = catalog_get(url, CATALOG_TIMEOUT);
	free(url);
	if (!body) return 0;
	long long collection = catalog_collection_id(body);
	free(body);
	if (collection == 0) return 0;
	if (out_collection) *out_collection = collection;
	return catalog_collection_tracks(collection, ids, max);
}

/* ---------- transport ---------- */

static int parse_response(const char *buf, const char *id, char **data, char **error) {
	char rid[64], msg[512];
	if (!json_str(buf, "id", rid, sizeof rid) || strcmp(rid, id)) return RESP_NONE;
	const char *ok = json_value(buf, "ok");
	if (ok && !strncmp(ok, "true", 4)) {
		*data = json_raw(buf, "data", "{}");
		return RESP_OK;
	}
	if (!ok || strncmp(ok, "false", 5)) return RESP_NONE;
	if (!json_str(buf, "error", msg, sizeof msg) || !msg[0])
		snprintf(msg, sizeof msg, "unknown error");
	if (!(*error = strdup(msg))) oom();
	return RESP_ERR;
}

static int poll_response(const char *id, char **data, char **error, int timeout_ms) {
	for (int waited = 0; waited <= timeout_ms; waited += POLL_MS) {
		char *buf = read_response();
		if (buf) {
			int r = parse_response(buf, id, data, error);
			if (r != RESP_NONE) return r;
		}
		if (waited == timeout_ms) break;
		usleep(POLL_MS * 1000);
	}
	return RESP_NONE;
}

/* ---------- human output ---------- */

static void fmt_time(double sec, char *out, size_t n) {
	int t = sec > 0 ? (int)sec : 0;
	snprintf(out, n, "%d:%02d", t / 60, t % 60);
}

static void print_status(const char *data) {
	char state[32] = "", title[256] = "", artist[256] = "", album[256] = "", a[16], b[16];
	double elapsed = -1, duration = -1, index = -1, total = -1;
	json_str(data, "state", state, sizeof state);
	json_str(data, "title", title, sizeof title);
	json_str(data, "artist", artist, sizeof artist);
	json_str(data, "album", album, sizeof album);
	json_num(data, "elapsed", &elapsed);
	json_num(data, "duration", &duration);
	json_num(data, "index", &index);
	json_num(data, "total", &total);

	printf("%s", state[0] ? state : "unknown");
	if (title[0]) printf("  %s", title);
	if (artist[0]) printf(" - %s", artist);
	if (album[0]) printf("  [%s]", album);
	if (elapsed >= 0 && duration > 0) {
		fmt_time(elapsed, a, sizeof a);
		fmt_time(duration, b, sizeof b);
		printf("  %s / %s", a, b);
	}
	if (index >= 0 && total > 0) printf("  %d/%d", (int)index + 1, (int)total);
	putchar('\n');
}

static void print_search(const char *data) {
	double count = 0;
	const char *items = json_value(data, "items");
	if (json_num(data, "count", &count))
		printf("%d result%s\n", (int)count, count == 1.0 ? "" : "s");
	if (!items || *items != '[') return;
	const char *p = items + 1;
	for (int shown = 1;; shown++) {
		p = skip_ws(p);
		if (*p != '{') break;
		const char *end = skip_value(p);
		if (!end) break;
		char title[256] = "", artist[256] = "", album[256] = "";
		json_str(p, "title", title, sizeof title);
		json_str(p, "artist", artist, sizeof artist);
		json_str(p, "album", album, sizeof album);
		printf("%d. %s", shown, title[0] ? title : "(untitled)");
		if (artist[0]) printf(" - %s", artist);
		if (album[0]) printf("  [%s]", album);
		putchar('\n');
		p = skip_ws(end);
		if (*p != ',') break;
		p++;
	}
}

/* One extra line after a queueByID/queueByStore success: the player state the
 * tweak reported, when the response carries it. queueByID has no "queued"
 * count; queueByStore does. */
static void print_queue_state(const char *data) {
	char state[32] = "";
	double index = -1, total = -1;
	int has_state = json_str(data, "state", state, sizeof state);
	int has_index = json_num(data, "index", &index);
	int has_total = json_num(data, "total", &total);
	if (!has_state && !has_total) return;
	printf("%s", state[0] ? state : "unknown");
	if (has_index && has_total && total > 0) printf("  %d/%d", (int)index + 1, (int)total);
	else if (has_total) printf("  %d track%s", (int)total, total == 1.0 ? "" : "s");
	putchar('\n');
}

/* JSON string literal straight to stdout; sbuf would cap long lists. */
static void put_json_string(const char *v) {
	putchar('"');
	for (; *v; v++) {
		unsigned char c = (unsigned char)*v;
		if (c == '"' || c == '\\') printf("\\%c", c);
		else if (c < 0x20) printf("\\u%04x", c);
		else putchar(c);
	}
	putchar('"');
}

static void print_data(const char *action, const char *data) {
	double n = 0;
	char mode[32] = "";
	if (!strcmp(action, "status")) print_status(data);
	else if (!strcmp(action, "search")) print_search(data);
	else if (!strcmp(action, "queueByID") || !strcmp(action, "queueByStore")) {
		char matched[256] = "";
		int store = !strcmp(action, "queueByStore");
		if (store && json_num(data, "queued", &n)) {
			printf("queued %d track%s", (int)n, n == 1.0 ? "" : "s");
			if (json_str(data, "mode", mode, sizeof mode)) printf(" (%s)", mode);
			putchar('\n');
		} else if (json_str(data, "mode", mode, sizeof mode)) {
			printf("ok (%s)", mode);
			if (json_str(data, "matched", matched, sizeof matched)) printf("  %s", matched);
			putchar('\n');
		} else puts("ok");
		print_queue_state(data);
	} else if (!strncmp(action, "queue", 5) && json_num(data, "queued", &n)) {
		printf("queued %d track%s", (int)n, n == 1.0 ? "" : "s");
		if (json_str(data, "mode", mode, sizeof mode)) printf(" (%s)", mode);
		putchar('\n');
	} else puts("ok");
}

static void print_json_error(const char *msg) {
	sbuf b = {0};
	sb_addf(&b, "{\"error\":");
	if (sb_add_escaped(&b, msg) < 0) sb_addf(&b, "\"invalid response\"");
	sb_addf(&b, "}");
	fprintf(stderr, "%s\n", b.buf);
}

/* ---------- library database ---------- */

/*
 * Album, artist and song names are resolved here because the tweak's process
 * cannot enumerate the whole library. The database is opened read-only, only
 * by the commands that need it, and never created (SQLITE_OPEN_CREATE is not
 * passed). Every query is a prepared statement with bound parameters.
 *
 * Matching folds ASCII case only: SQL uses COLLATE NOCASE and LIKE, C uses
 * sqlite3_strnicmp. Accents are not folded ("Bjork" will not find "Björk")
 * and non-ASCII case pairs compare as raw UTF-8 bytes. Full Unicode matching
 * would need ICU, which this tool does not link.
 *
 * Column names differ between library versions, so the song title and track
 * artist locations are probed once rather than assumed: titles live in
 * item.title or item_extra.title, track artists in item_artist or person.
 */

static sqlite3 *db;

typedef struct {
	sqlite3_int64 id;
	long long count;
	char title[256];
} cand_t;

typedef struct {
	cand_t *v;
	int n, cap;
} cands_t;

typedef struct {
	int item_title, extra_title, item_artist, person_name;
	int genre_table, container_table, container_item_table, item_stats_table;
} schema_t;

static schema_t sch;
/* sql_songs has no ORDER BY: resolve_song adds the --artist and --album
 * clauses, then the tail. sql_song_artist is empty when the schema has no
 * track artist to filter on. */
static char sql_songs[MAX_SQL], sql_song_artist[MAX_SQL];
#define SQL_SONG_ALBUM \
	" AND i.album_pid IN (SELECT album_pid FROM album" \
	"   WHERE album LIKE ?4 ESCAPE '\\')"
#define SQL_SONG_TAIL " ORDER BY i.item_pid"
static char sql_search[MAX_SQL], sql_try_songs[MAX_SQL], sql_all_songs[MAX_SQL];

static const char SQL_ALBUMS[] =
	"SELECT album_pid,"
	" (SELECT COUNT(*) FROM item i WHERE i.album_pid = album.album_pid"
	"  AND i.media_type = 8),"
	" album FROM album"
	" WHERE album.album = ?1 COLLATE NOCASE OR album.album LIKE ?2 ESCAPE '\\'";

static char sql_artists[MAX_SQL], sql_all_artists[MAX_SQL], sql_store_artist_full[MAX_SQL];
static const char SQL_TRY_ALBUMS[] =
	"SELECT album FROM album WHERE album LIKE ?1 ESCAPE '\\' LIMIT 5";
static const char SQL_TRY_ARTISTS[] =
	"SELECT album_artist FROM album_artist"
	" WHERE album_artist LIKE ?1 ESCAPE '\\' LIMIT 5";

/* SQL_ALL_* are only scanned as a fallback when exact/LIKE finds nothing. */
static const char SQL_ALL_ALBUMS[] =
	"SELECT album_pid,"
	" (SELECT COUNT(*) FROM item i WHERE i.album_pid = album.album_pid"
	"  AND i.media_type = 8),"
	" album FROM album WHERE album IS NOT NULL AND album != ''";

static const char SQL_GENRES[] =
	"SELECT genre_id,"
	" (SELECT COUNT(*) FROM item i WHERE i.genre_id = genre.genre_id"
	"  AND i.media_type = 8),"
	" genre FROM genre"
	" WHERE genre IS NOT NULL AND genre != ''"
	"   AND (genre = ?1 COLLATE NOCASE OR genre LIKE ?2 ESCAPE '\\')";

static const char SQL_ALL_GENRES[] =
	"SELECT genre_id,"
	" (SELECT COUNT(*) FROM item i WHERE i.genre_id = genre.genre_id"
	"  AND i.media_type = 8),"
	" genre FROM genre WHERE genre IS NOT NULL AND genre != ''";

static const char SQL_PLAYLISTS[] =
	"SELECT container_pid,"
	" (SELECT COUNT(*) FROM container_item ci JOIN item i ON i.item_pid = ci.item_pid"
	"  WHERE ci.container_pid = container.container_pid AND i.media_type = 8),"
	" name FROM container"
	" WHERE name IS NOT NULL AND name != ''"
	"   AND (name = ?1 COLLATE NOCASE OR name LIKE ?2 ESCAPE '\\')"
	" ORDER BY (CASE WHEN distinguished_kind >= 10000 THEN 1 ELSE 0 END), is_hidden ASC";

static const char SQL_ALL_PLAYLISTS[] =
	"SELECT container_pid,"
	" (SELECT COUNT(*) FROM container_item ci JOIN item i ON i.item_pid = ci.item_pid"
	"  WHERE ci.container_pid = container.container_pid AND i.media_type = 8),"
	" name FROM container"
	" WHERE name IS NOT NULL AND name != ''"
	" ORDER BY (CASE WHEN distinguished_kind >= 10000 THEN 1 ELSE 0 END), is_hidden ASC";

static const char SQL_STORE_PLAYLIST[] =
	"SELECT coalesce(nullif(s.subscription_store_item_id,0), s.asset_store_item_id)"
	" FROM container_item ci"
	" JOIN item i ON i.item_pid = ci.item_pid"
	" JOIN item_store s ON s.item_pid = i.item_pid"
	" WHERE ci.container_pid = ?1 AND i.media_type = 8"
	" ORDER BY ci.position, ci.container_item_pid";

/* Apple Music catalog IDs behind a resolved pid, in play order. item_store is
 * 1:1 with item; subscription ids cover cloud items, asset ids local ones. */
static const char SQL_STORE_ALBUM[] =
	"SELECT coalesce(nullif(s.subscription_store_item_id,0), s.asset_store_item_id)"
	" FROM item i JOIN item_store s ON s.item_pid = i.item_pid"
	" WHERE i.album_pid = ?1 AND i.media_type = 8"
	" ORDER BY i.disc_number, i.track_number";

static const char SQL_STORE_ARTIST[] =
	"SELECT coalesce(nullif(s.subscription_store_item_id,0), s.asset_store_item_id)"
	" FROM item i JOIN item_store s ON s.item_pid = i.item_pid"
	" WHERE i.album_artist_pid = ?1 AND i.media_type = 8"
	" ORDER BY i.album_pid, i.disc_number, i.track_number";

static const char SQL_STORE_SONG[] =
	"SELECT coalesce(nullif(s.subscription_store_item_id,0), s.asset_store_item_id)"
	" FROM item i JOIN item_store s ON s.item_pid = i.item_pid"
	" WHERE i.item_pid = ?1 AND i.media_type = 8";

/* Titles for the first line of the current commands. */
static const char SQL_ALBUM_NAME[] =
	"SELECT album FROM album WHERE album_pid = ?1";
static const char SQL_ARTIST_NAME[] =
	"SELECT album_artist FROM album_artist WHERE album_artist_pid = ?1";

/* Song select without the ORDER BY tail, so the artist filter can be added.
 * The second column ranks matches: a track with a catalog ID (a real
 * release) beats an uploaded demo or live copy of the same title, then the
 * bigger album wins. */
#define SONG_SELECT \
	"SELECT i.item_pid," \
	" (CASE WHEN EXISTS (SELECT 1 FROM item_store s WHERE s.item_pid = i.item_pid" \
	"   AND coalesce(nullif(s.subscription_store_item_id,0), s.asset_store_item_id) > 0)" \
	"  THEN 1000000 ELSE 0 END)" \
	" + (SELECT COUNT(*) FROM item x WHERE x.album_pid = i.album_pid" \
	"  AND x.media_type = 8)," \
	" %s FROM item i%s" \
	" WHERE i.media_type = 8" \
	"   AND (%s = ?1 COLLATE NOCASE OR %s LIKE ?2 ESCAPE '\\')"

static _Noreturn void local_fail(const char *fmt, ...) {
	char msg[768];
	va_list ap;
	va_start(ap, fmt);
	vsnprintf(msg, sizeof msg, fmt, ap);
	va_end(ap);
	if (opt_json) print_json_error(msg);
	else fprintf(stderr, "%s\n", msg);
	exit(1);
}

static sqlite3_stmt *prepare(sqlite3 *h, const char *sql) {
	sqlite3_stmt *st = NULL;
	if (sqlite3_prepare_v2(h, sql, -1, &st, NULL) != SQLITE_OK)
		local_fail("library query failed: %s", sqlite3_errmsg(h));
	return st;
}

static sqlite3 *open_db(void) {
	const char *path = getenv("MUSICREMOTE_DB");
	if (!path || !*path) path = DB_PATH;
	if (sqlite3_open_v2(path, &db, SQLITE_OPEN_READONLY, NULL) != SQLITE_OK) {
		char msg[PATH_MAX + 128];
		snprintf(msg, sizeof msg, "cannot open library database %s: %s", path,
		         db ? sqlite3_errmsg(db) : "out of memory");
		sqlite3_close(db);
		db = NULL;
		local_fail("%s", msg);
	}
	sqlite3_busy_timeout(db, 1000);
	/* Force the first read: a WAL database without its -shm opens fine and
	 * only fails when read, and that error would name no path. */
	if (sqlite3_exec(db, "SELECT count(*) FROM sqlite_master", NULL, NULL, NULL) != SQLITE_OK) {
		char msg[PATH_MAX + 128];
		snprintf(msg, sizeof msg, "cannot read library database %s: %s",
		         path, sqlite3_errmsg(db));
		sqlite3_close(db);
		db = NULL;
		local_fail("%s", msg);
	}
	return db;
}

static void close_db(sqlite3 *h) {
	if (h) sqlite3_close(h);
	db = NULL;
}

static int has_column(sqlite3 *h, const char *table, const char *col) {
	char sql[96];
	snprintf(sql, sizeof sql, "PRAGMA table_info(%s)", table);
	sqlite3_stmt *st = prepare(h, sql);
	int found = 0;
	while (sqlite3_step(st) == SQLITE_ROW) {
		const unsigned char *n = sqlite3_column_text(st, 1);
		if (n && !strcmp((const char *)n, col)) { found = 1; break; }
	}
	sqlite3_finalize(st);
	return found;
}

static int has_table(sqlite3 *h, const char *table) {
	sqlite3_stmt *st = prepare(h, "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1 LIMIT 1");
	sqlite3_bind_text(st, 1, table, -1, SQLITE_STATIC);
	int found = (sqlite3_step(st) == SQLITE_ROW);
	sqlite3_finalize(st);
	return found;
}

static void build_sql(void) {
	const char *title = sch.item_title ? "i.title" : "e.title";
	const char *tj = sch.item_title ? "" :
	                 " LEFT JOIN item_extra e ON e.item_pid = i.item_pid";
	const char *artist = sch.item_artist ? "ia.item_artist" :
	                     sch.person_name ? "p.name" : "''";
	const char *aj = sch.item_artist ?
	                 " LEFT JOIN item_artist ia ON ia.item_artist_pid = i.item_artist_pid" :
	                 sch.person_name ? " LEFT JOIN person p ON p.person_pid = i.item_artist_pid" : "";

	snprintf(sql_songs, sizeof sql_songs, SONG_SELECT, title, tj, title, title);
	if (sch.item_artist || sch.person_name) {
		const char *sub = sch.item_artist ?
			"SELECT item_artist_pid FROM item_artist"
			" WHERE item_artist LIKE ?3 ESCAPE '\\'" :
			"SELECT person_pid FROM person WHERE name LIKE ?3 ESCAPE '\\'";
		const char *sub_eq = sch.item_artist ?
			"SELECT item_artist_pid FROM item_artist"
			" WHERE item_artist = album_artist.album_artist COLLATE NOCASE" :
			"SELECT person_pid FROM person WHERE name = album_artist.album_artist COLLATE NOCASE";
		const char *sub_param = sch.item_artist ?
			"SELECT item_artist_pid FROM item_artist"
			" WHERE item_artist = (SELECT album_artist FROM album_artist WHERE album_artist_pid = ?1) COLLATE NOCASE" :
			"SELECT person_pid FROM person"
			" WHERE name = (SELECT album_artist FROM album_artist WHERE album_artist_pid = ?1) COLLATE NOCASE";
		snprintf(sql_song_artist, sizeof sql_song_artist,
		         "   AND (i.album_artist_pid IN"
		         " (SELECT album_artist_pid FROM album_artist"
		         "   WHERE album_artist LIKE ?3 ESCAPE '\\')"
		         "  OR i.item_artist_pid IN (%s))", sub);
		snprintf(sql_artists, sizeof sql_artists,
		         "SELECT album_artist_pid,"
		         " (SELECT COUNT(DISTINCT i.item_pid) FROM item i WHERE i.media_type = 8"
		         "  AND (i.album_artist_pid = album_artist.album_artist_pid"
		         "       OR i.item_artist_pid IN (%s))),"
		         " album_artist FROM album_artist"
		         " WHERE album_artist.album_artist = ?1 COLLATE NOCASE"
		         "    OR album_artist.album_artist LIKE ?2 ESCAPE '\\'", sub_eq);
		snprintf(sql_all_artists, sizeof sql_all_artists,
		         "SELECT album_artist_pid,"
		         " (SELECT COUNT(DISTINCT i.item_pid) FROM item i WHERE i.media_type = 8"
		         "  AND (i.album_artist_pid = album_artist.album_artist_pid"
		         "       OR i.item_artist_pid IN (%s))),"
		         " album_artist FROM album_artist"
		         " WHERE album_artist IS NOT NULL AND album_artist != ''", sub_eq);
		snprintf(sql_store_artist_full, sizeof sql_store_artist_full,
		         "SELECT coalesce(nullif(s.subscription_store_item_id,0), s.asset_store_item_id)"
		         " FROM item i JOIN item_store s ON s.item_pid = i.item_pid"
		         " WHERE i.media_type = 8"
		         "   AND (i.album_artist_pid = ?1 OR i.item_artist_pid IN (%s))"
		         " GROUP BY i.item_pid"
		         " ORDER BY i.album_pid, i.disc_number, i.track_number", sub_param);
	} else {
		sql_song_artist[0] = '\0';
		snprintf(sql_artists, sizeof sql_artists,
		         "SELECT album_artist_pid,"
		         " (SELECT COUNT(*) FROM item i WHERE i.album_artist_pid = album_artist.album_artist_pid"
		         "  AND i.media_type = 8),"
		         " album_artist FROM album_artist"
		         " WHERE album_artist.album_artist = ?1 COLLATE NOCASE"
		         "    OR album_artist.album_artist LIKE ?2 ESCAPE '\\'");
		snprintf(sql_all_artists, sizeof sql_all_artists,
		         "SELECT album_artist_pid,"
		         " (SELECT COUNT(*) FROM item i WHERE i.album_artist_pid = album_artist.album_artist_pid"
		         "  AND i.media_type = 8),"
		         " album_artist FROM album_artist"
		         " WHERE album_artist IS NOT NULL AND album_artist != ''");
		snprintf(sql_store_artist_full, sizeof sql_store_artist_full, "%s", SQL_STORE_ARTIST);
	}

	snprintf(sql_search, sizeof sql_search,
	         "SELECT %s, COALESCE(NULLIF(%s, ''), aa.album_artist, ''),"
	         " COALESCE(a.album, '')"
	         " FROM item i%s%s"
	         " LEFT JOIN album a ON a.album_pid = i.album_pid"
	         " LEFT JOIN album_artist aa ON aa.album_artist_pid = i.album_artist_pid"
	         " WHERE i.media_type = 8"
	         "   AND (%s LIKE ?1 ESCAPE '\\' OR %s LIKE ?1 ESCAPE '\\'"
	         "        OR aa.album_artist LIKE ?1 ESCAPE '\\')"
	         " ORDER BY %s COLLATE NOCASE LIMIT ?2",
	         title, artist, tj, aj, title, artist, title);

	snprintf(sql_try_songs, sizeof sql_try_songs,
	         "SELECT %s FROM item i%s WHERE i.media_type = 8"
	         " AND %s LIKE ?1 ESCAPE '\\' LIMIT 5", title, tj, title);

	snprintf(sql_all_songs, sizeof sql_all_songs,
	         "SELECT i.item_pid,"
	         " (CASE WHEN EXISTS (SELECT 1 FROM item_store s WHERE s.item_pid = i.item_pid"
	         "   AND coalesce(nullif(s.subscription_store_item_id,0), s.asset_store_item_id) > 0)"
	         "  THEN 1000000 ELSE 0 END)"
	         " + (SELECT COUNT(*) FROM item x WHERE x.album_pid = i.album_pid"
	         "  AND x.media_type = 8),"
	         " %s FROM item i%s WHERE i.media_type = 8", title, tj);
}

static void ensure_schema(sqlite3 *h) {
	static int ready;
	if (ready) return;
	sch.item_title = has_column(h, "item", "title");
	sch.extra_title = has_column(h, "item_extra", "title");
	sch.item_artist = has_column(h, "item_artist", "item_artist");
	sch.person_name = has_column(h, "person", "name");
	sch.genre_table = has_table(h, "genre") && has_column(h, "item", "genre_id");
	sch.container_table = has_table(h, "container");
	sch.container_item_table = has_table(h, "container_item");
	sch.item_stats_table = has_table(h, "item_stats");
	if (!sch.item_title && !sch.extra_title)
		local_fail("library database has no song title column");
	build_sql();
	ready = 1;
}

/* ASCII-only case folding, matching COLLATE NOCASE on the SQL side. */
static int ieq(const char *a, const char *b) {
	size_t n = strlen(a);
	return n == strlen(b) && sqlite3_strnicmp(a, b, (int)n) == 0;
}

static int icontains(const char *hay, const char *needle) {
	size_t n = strlen(needle);
	if (n == 0) return 1;
	for (; *hay; hay++)
		if (sqlite3_strnicmp(hay, needle, (int)n) == 0) return 1;
	return 0;
}

/* Builds "%q%" with LIKE metacharacters escaped; -1 when q is too long. */
static int like_pattern(char *out, size_t n, const char *q) {
	size_t j = 0;
	if (strlen(q) > MAX_QUERY || n < MAX_QUERY * 2 + 4) return -1;
	out[j++] = '%';
	for (const char *p = q; *p; p++) {
		if (*p == '\\' || *p == '%' || *p == '_') out[j++] = '\\';
		out[j++] = *p;
	}
	out[j++] = '%';
	out[j] = '\0';
	return 0;
}

static void cands_free(cands_t *c) {
	free(c->v);
	c->v = NULL;
	c->n = 0;
	c->cap = 0;
}

static void cands_add(cands_t *c, sqlite3_int64 id, long long count, const char *title) {
	for (int i = 0; i < c->n; i++)
		if (c->v[i].id == id) return;
	if (c->n >= c->cap) {
		int ncap = c->cap ? c->cap * 2 : 64;
		cand_t *nv = realloc(c->v, (size_t)ncap * sizeof(*nv));
		if (!nv) oom();
		c->v = nv;
		c->cap = ncap;
	}
	c->v[c->n].id = id;
	c->v[c->n].count = count;
	snprintf(c->v[c->n].title, sizeof c->v[c->n].title, "%s", title ? title : "");
	c->n++;
}

/* Reads (pid, item count, title) rows into c. */
static void cands_read(sqlite3 *h, sqlite3_stmt *st, cands_t *c) {
	int rc;
	while ((rc = sqlite3_step(st)) == SQLITE_ROW) {
		const unsigned char *t = sqlite3_column_text(st, 2);
		/* Negative album/artist pids are normal; keep the raw int64. */
		cands_add(c, sqlite3_column_int64(st, 0),
		          (long long)sqlite3_column_int64(st, 1),
		          t ? (const char *)t : "");
	}
	if (rc != SQLITE_DONE) local_fail("library query failed: %s", sqlite3_errmsg(h));
}

static int match_score(const char *q, const char *cand);

/* Highest match_score wins; ties break by item count. */
static const cand_t *pick_match(const cands_t *c, const char *q, int *hits) {
	const cand_t *best = NULL;
	int best_score = 0;
	*hits = 0;
	for (int i = 0; i < c->n; i++) {
		int sc = match_score(q, c->v[i].title);
		if (sc <= 0) continue;
		(*hits)++;
		if (!best || sc > best_score || (sc == best_score && c->v[i].count > best->count)) {
			best = &c->v[i];
			best_score = sc;
		}
	}
	return best;
}

/* Normalizes ASCII alphanumerics into space-separated lowercase words. */
static void normalize_ascii(const char *src, char *dst, size_t dstsz) {
	size_t j = 0;
	int need_space = 0;
	for (const unsigned char *p = (const unsigned char *)src; *p && j + 1 < dstsz; p++) {
		if (isalnum(*p)) {
			if (need_space && j > 0 && j + 2 < dstsz) dst[j++] = ' ';
			dst[j++] = (char)tolower(*p);
			need_space = 0;
		} else if (j > 0) {
			need_space = 1;
		}
	}
	dst[j] = '\0';
}

/* Damerau-Levenshtein edit distance on short ASCII strings (up to 64 bytes). */
static int edit_distance(const char *a, const char *b) {
	size_t la = strlen(a), lb = strlen(b);
	if (la == 0) return (int)lb;
	if (lb == 0) return (int)la;
	if (la > 64 || lb > 64) {
		long diff = (long)la - (long)lb;
		return (int)(diff < 0 ? -diff : diff) + 10;
	}
	int d[65][65];
	for (size_t i = 0; i <= la; i++) d[i][0] = (int)i;
	for (size_t j = 0; j <= lb; j++) d[0][j] = (int)j;
	for (size_t i = 1; i <= la; i++) {
		for (size_t j = 1; j <= lb; j++) {
			int cost = (a[i - 1] == b[j - 1]) ? 0 : 1;
			int del = d[i - 1][j] + 1;
			int ins = d[i][j - 1] + 1;
			int sub = d[i - 1][j - 1] + cost;
			int m = del < ins ? del : ins;
			if (sub < m) m = sub;
			if (i > 1 && j > 1 && a[i - 1] == b[j - 2] && a[i - 2] == b[j - 1]) {
				int tr = d[i - 2][j - 2] + cost;
				if (tr < m) m = tr;
			}
			d[i][j] = m;
		}
	}
	return d[la][lb];
}

static int split_words_buf(char *buf, char *words[], int max_words) {
	int n = 0;
	char *save = NULL;
	for (char *w = strtok_r(buf, " ", &save); w && n < max_words; w = strtok_r(NULL, " ", &save))
		words[n++] = w;
	return n;
}

/* Scores a candidate against q: 100 exact, 90 prefix, 82 all-words, 75 substring,
 * 65..74 fuzzy typo match, 0 no match. */
static int match_score(const char *q, const char *cand) {
	if (ieq(cand, q)) return 100;
	char nq[256], nc[256];
	normalize_ascii(q, nq, sizeof nq);
	normalize_ascii(cand, nc, sizeof nc);
	if (!nq[0] || !nc[0]) return 0;
	if (!strcmp(nc, nq)) return 100;
	size_t lq = strlen(nq), lc = strlen(nc);
	if (lc >= lq && !strncmp(nc, nq, lq)) return 90;

	char qbuf[256], cbuf[256];
	snprintf(qbuf, sizeof qbuf, "%s", nq);
	snprintf(cbuf, sizeof cbuf, "%s", nc);
	char *qw[24], *cw[32];
	int nqw = split_words_buf(qbuf, qw, 24);
	int ncw = split_words_buf(cbuf, cw, 32);

	int all_sub = nqw > 0;
	for (int i = 0; i < nqw; i++) {
		if (!strstr(nc, qw[i])) { all_sub = 0; break; }
	}
	if (all_sub) {
		int ratio = lc > 0 ? (int)((lq * 12) / lc) : 0;
		if (ratio > 12) ratio = 12;
		return 75 + ratio;
	}
	if (icontains(cand, q) || strstr(nc, nq)) return 75;

	/* Typo-tolerant fallback: full-string edit distance or per-word fuzzy match. */
	size_t max_len = lq > lc ? lq : lc;
	if (max_len >= 4 && max_len <= 64) {
		int dist = edit_distance(nq, nc);
		int allowed = max_len >= 7 ? 2 : 1;
		if (dist <= allowed) {
			int sc = 74 - dist * 2;
			return sc >= 65 ? sc : 65;
		}
	}
	if (nqw > 0 && ncw > 0) {
		int total_dist = 0;
		int matched_words = 0;
		for (int i = 0; i < nqw; i++) {
			size_t lw = strlen(qw[i]);
			int best_wd = 99;
			for (int j = 0; j < ncw; j++) {
				size_t lcw = strlen(cw[j]);
				if (!strcmp(qw[i], cw[j])) { best_wd = 0; break; }
				if (lw >= 3 && lcw >= lw && !strncmp(cw[j], qw[i], lw)) {
					if (best_wd > 1) best_wd = 1;
					continue;
				}
				size_t mw = lw > lcw ? lw : lcw;
				if (mw >= 4) {
					int d = edit_distance(qw[i], cw[j]);
					int allowed = mw >= 7 ? 2 : 1;
					if (d <= allowed && d < best_wd) best_wd = d;
				}
			}
			if (best_wd <= 2) {
				matched_words++;
				total_dist += best_wd;
			}
		}
		if (matched_words == nqw) {
			int base = (nqw == ncw) ? 74 : 71;
			int sc = base - total_dist;
			return sc >= 65 ? sc : 65;
		}
	}
	return 0;
}

/* ---------- catalogue name resolution ---------- */

/* A subject is what the user named, resolved from the library or from Apple
 * Music. The play shape (the match itself, or the album it is on) is applied
 * to the subject before it is queued, so a new shape does not touch the
 * resolvers and a new subject kind does not touch the queue path. */
typedef enum { SUB_ARTIST, SUB_ALBUM, SUB_SONG, SUB_PLAYLIST, SUB_GENRE } subject_kind_t;

typedef struct {
	subject_kind_t kind;
	int catalog;               /* 1 = Apple Music catalogue, 0 = library */
	sqlite3_int64 pid;         /* library pid */
	long long store_id;        /* catalogue: artistId, collectionId or trackId */
	long long artist_id;       /* catalogue: artistId of the subject */
	long long collection_id;   /* catalogue song: the album it is on */
	char title[256];
	char artist[256];
	char album[256];
	int score;
	int rank;                  /* position in the search results, 0 = first */
	long long tracks[MAX_STORE_IDS];
	int n_tracks;
} subject_t;

typedef struct {
	long long id, artist_id, collection_id;
	int track, disc, track_count, year;
	char title[256], artist[256], album[256];
	char collection_artist[256];
} catalog_hit_t;

static int ids_contains(const long long *ids, int n, long long id);
static void shuffle_ids(long long *arr, int n);

/* The subject the name commands resolved, kept here so the name parsers and
 * the queue path do not pass a dozen locals between them. */
static subject_t g_subject;
static int g_have_subject;

/* want: 0 songs, 1 albums, 2 artists. */
static int catalog_parse_hits(const char *json, int want, catalog_hit_t *out, int max) {
	const char *results = json_value(json, "results");
	if (!results || *results != '[') return 0;
	int n = 0;
	const char *p = results + 1;
	for (;;) {
		p = skip_ws(p);
		if (*p == ',') { p++; continue; }
		if (*p != '{') break;
		const char *end = skip_value(p);
		if (!end) break;
		char wrapper[32] = "", kind[32] = "", ctype[32] = "";
		json_str(p, "wrapperType", wrapper, sizeof wrapper);
		json_str(p, "kind", kind, sizeof kind);
		json_str(p, "collectionType", ctype, sizeof ctype);
		int ok;
		if (want == 0) ok = !strcmp(wrapper, "track") && (!kind[0] || !strcmp(kind, "song"));
		else if (want == 1) ok = !strcmp(wrapper, "collection") && (!ctype[0] || !strcmp(ctype, "Album"));
		else ok = !strcmp(wrapper, "artist");
		if (ok && n < max) {
			catalog_hit_t h;
			memset(&h, 0, sizeof h);
			double v = 0;
			if (want == 0) {
				if (json_num(p, "trackId", &v)) h.id = (long long)v;
				json_str(p, "trackName", h.title, sizeof h.title);
				h.disc = (json_num(p, "discNumber", &v) && v >= 1) ? (int)v : 1;
				h.track = json_num(p, "trackNumber", &v) ? (int)v : 0;
			} else if (want == 1) {
				if (json_num(p, "collectionId", &v)) h.id = (long long)v;
				json_str(p, "collectionName", h.title, sizeof h.title);
				h.track_count = json_num(p, "trackCount", &v) ? (int)v : 0;
			} else {
				if (json_num(p, "artistId", &v)) h.id = (long long)v;
				json_str(p, "artistName", h.title, sizeof h.title);
			}
			if (json_num(p, "artistId", &v)) h.artist_id = (long long)v;
			if (json_num(p, "collectionId", &v)) h.collection_id = (long long)v;
			json_str(p, "artistName", h.artist, sizeof h.artist);
			json_str(p, "collectionName", h.album, sizeof h.album);
			json_str(p, "collectionArtistName", h.collection_artist, sizeof h.collection_artist);
			char date[32] = "";
			if (json_str(p, "releaseDate", date, sizeof date)) h.year = atoi(date);
			if (h.id > 0) out[n++] = h;
		}
		p = end;
	}
	return n;
}

/* Catalogue titles carry release qualifiers the library names do not:
 * " (Remastered 2011)", " - Single", " feat. X". Scoring uses the raw name and
 * a trimmed one, so an exact title still matches. Album names keep " - ..."
 * tails: there the dash usually separates the artist from a descriptive
 * single title ("Scott Joplin - 'The Entertainer' on grand piano - Single"),
 * which would otherwise look like an album called "Scott Joplin". */
static void catalog_trim_name(const char *in, int album, char *out, size_t n) {
	snprintf(out, n, "%s", in ? in : "");
	for (size_t i = 1; out[i]; i++) {
		if (out[i - 1] != ' ') continue;
		char c = out[i];
		if (c == '(' || c == '[' || (unsigned char)c == 0xE2 ||
		    (!album && c == '-' && out[i + 1] == ' ')) {
			out[i - 1] = '\0';
			break;
		}
	}
	char *feat = strstr(out, " feat. ");
	if (!feat) feat = strstr(out, " Feat. ");
	if (!feat) feat = strstr(out, " ft. ");
	if (feat) *feat = '\0';
	size_t len = strlen(out);
	while (len > 0 && out[len - 1] == ' ') out[--len] = '\0';
}

/* "Simon & Garfunkel" should match "Simon and Garfunkel" and back. */
static int catalog_swap_and(const char *in, char *out, size_t n) {
	const char *a = strstr(in, " & "), *b = strstr(in, " and ");
	if (!a && !b) return 0;
	const char *hit = a ? a : b;
	const char *rep = a ? " and " : " & ";
	size_t pre = (size_t)(hit - in);
	if (pre + strlen(rep) + strlen(hit + 3) + 1 > n) return 0;
	memcpy(out, in, pre);
	snprintf(out + pre, n - pre, "%s%s", rep, hit + 3);
	return 1;
}

static int catalog_name_score(const char *q, const char *name, int album) {
	int best = match_score(q, name);
	char t[256], alt[256];
	catalog_trim_name(name, album, t, sizeof t);
	if (strcmp(t, name)) {
		int sc = match_score(q, t);
		if (sc > best) best = sc;
	}
	if (!strncmp(t, "the ", 4)) {
		int sc = match_score(q, t + 4);
		if (sc > best) best = sc;
	}
	if (!strncmp(q, "the ", 4)) {
		int sc = match_score(q + 4, t);
		if (sc > best) best = sc;
	}
	if (catalog_swap_and(t, alt, sizeof alt)) {
		int sc = match_score(q, alt);
		if (sc > best) best = sc;
	}
	return best;
}

/* Whole-word phrase match on the normalized name, so "gold" does not match
 * "Goldberg". */
static int catalog_has_phrase(const char *name, const char *phrase) {
	char norm[256], wrapped[260], needle[96];
	normalize_ascii(name, norm, sizeof norm);
	snprintf(wrapped, sizeof wrapped, " %s ", norm);
	snprintf(needle, sizeof needle, " %s ", phrase);
	return strstr(wrapped, needle) != NULL;
}

static int catalog_is_compilation(const char *name) {
	static const char *const words[] = {
		"greatest", "best of", "very best", "ultimate", "complete", "anthology",
		"collection", "essential", "gold", "hits", "classics", "definitive",
		"masters", "selected", "retrospective", "box set", "compilation", NULL
	};
	for (int i = 0; words[i]; i++)
		if (catalog_has_phrase(name, words[i])) return 1;
	return 0;
}

static int catalog_is_tribute(const char *name) {
	static const char *const words[] = {
		"karaoke", "tribute", "lullaby", "in the style of", "made famous",
		"cover version", "8 bit", "background music", "workout", "meditation",
		"white noise", NULL
	};
	for (int i = 0; words[i]; i++)
		if (catalog_has_phrase(name, words[i])) return 1;
	return 0;
}

/* Equal-scoring albums: a studio album beats a compilation, otherwise Apple's
 * relevance order (popularity) is kept. Release dates are not used: catalogue
 * metadata carries original recording years on modern reissues, so a 1911
 * date on a 2014 compilation would win every time. */
static int catalog_album_better(const catalog_hit_t *a, const catalog_hit_t *b) {
	int ac = catalog_is_compilation(a->title), bc = catalog_is_compilation(b->title);
	return ac != bc && !ac;
}

/* Equal-scoring songs: only a tribute/karaoke album loses; relevance order
 * decides otherwise (Apple ranks the best-known recording first). */
static int catalog_song_better(const catalog_hit_t *a, const catalog_hit_t *b) {
	int at = catalog_is_tribute(a->album), bt = catalog_is_tribute(b->album);
	return at != bt && !at;
}

/* For --play album: a studio album by the artist beats a compilation; ties
 * keep relevance order. */
static int catalog_album_pick_better(const char *a, const char *b) {
	int ac = catalog_is_compilation(a), bc = catalog_is_compilation(b);
	return ac != bc && !ac;
}

/* Finds the artist whose name best matches q from the artist-term song search
 * (popularity-ranked, one request) and keeps that artist's tracks from the
 * same response. */
static int catalog_resolve_artist(const char *q, subject_t *out) {
	char *body = catalog_search("song", "artistTerm", q, 200);
	if (!body) return 0;
	catalog_hit_t *hits = malloc(sizeof(*hits) * 200);
	if (!hits) oom();
	int n = catalog_parse_hits(body, 0, hits, 200);
	free(body);
	int best_score = 0, best_count = 0, best_rank = 0;
	long long best_artist = 0;
	char best_name[256] = "", best_norm[256] = "";
	for (int i = 0; i < n; i++) {
		int sc = catalog_name_score(q, hits[i].artist, 0);
		if (sc < CATALOG_MIN_SCORE) continue;
		char norm[256];
		normalize_ascii(hits[i].artist, norm, sizeof norm);
		int count = 0;
		for (int j = 0; j < n; j++) {
			char nj[256];
			normalize_ascii(hits[j].artist, nj, sizeof nj);
			if (hits[j].artist_id == hits[i].artist_id && !strcmp(nj, norm)) count++;
		}
		if (sc > best_score || (sc == best_score && count > best_count)) {
			best_score = sc;
			best_count = count;
			best_rank = i;
			best_artist = hits[i].artist_id;
			snprintf(best_name, sizeof best_name, "%s", hits[i].artist);
			snprintf(best_norm, sizeof best_norm, "%s", norm);
		}
	}
	if (best_score < CATALOG_MIN_SCORE) { free(hits); return 0; }
	memset(out, 0, sizeof *out);
	out->kind = SUB_ARTIST;
	out->catalog = 1;
	out->store_id = best_artist;
	out->artist_id = best_artist;
	out->score = best_score;
	out->rank = best_rank;
	snprintf(out->title, sizeof out->title, "%s", best_name);
	snprintf(out->artist, sizeof out->artist, "%s", best_name);
	int nt = 0;
	for (int i = 0; i < n && nt < MAX_STORE_IDS; i++) {
		char nj[256];
		normalize_ascii(hits[i].artist, nj, sizeof nj);
		if (strcmp(nj, best_norm)) continue;
		if (hits[i].id <= 0 || ids_contains(out->tracks, nt, hits[i].id)) continue;
		out->tracks[nt++] = hits[i].id;
	}
	free(hits);
	if (nt == 0) return 0;
	out->n_tracks = nt;
	return 1;
}

static int catalog_resolve_album(const char *q, const char *artist_hint, subject_t *out) {
	char *body = catalog_search("album", "albumTerm", q, 25);
	if (!body) return 0;
	catalog_hit_t hits[25];
	int n = catalog_parse_hits(body, 1, hits, 25);
	free(body);
	int best = -1, best_score = 0;
	for (int i = 0; i < n; i++) {
		if (artist_hint && *artist_hint &&
		    catalog_name_score(artist_hint, hits[i].artist, 0) < CATALOG_MIN_SCORE) continue;
		int sc = catalog_name_score(q, hits[i].title, 1);
		if (sc < CATALOG_MIN_SCORE) continue;
		if (best < 0 || sc > best_score ||
		    (sc == best_score && catalog_album_better(&hits[i], &hits[best]))) {
			best = i;
			best_score = sc;
		}
	}
	if (best < 0) return 0;
	memset(out, 0, sizeof *out);
	out->kind = SUB_ALBUM;
	out->catalog = 1;
	out->store_id = hits[best].id;
	out->artist_id = hits[best].artist_id;
	out->score = best_score;
	out->rank = best;
	snprintf(out->title, sizeof out->title, "%s", hits[best].title);
	snprintf(out->artist, sizeof out->artist, "%s", hits[best].artist);
	snprintf(out->album, sizeof out->album, "%s", hits[best].title);
	out->n_tracks = catalog_collection_tracks(out->store_id, out->tracks, MAX_STORE_IDS);
	return out->n_tracks > 0;
}

static int catalog_resolve_song(const char *q, const char *artist_hint, const char *album_hint,
                                subject_t *out) {
	char *body = catalog_search("song", "songTerm", q, 100);
	if (!body) return 0;
	catalog_hit_t *hits = malloc(sizeof(*hits) * 100);
	if (!hits) oom();
	int n = catalog_parse_hits(body, 0, hits, 100);
	free(body);
	int best = -1, best_score = 0;
	for (int i = 0; i < n; i++) {
		if (artist_hint && *artist_hint &&
		    catalog_name_score(artist_hint, hits[i].artist, 0) < CATALOG_MIN_SCORE) continue;
		if (album_hint && *album_hint &&
		    catalog_name_score(album_hint, hits[i].album, 1) < CATALOG_MIN_SCORE) continue;
		int sc = catalog_name_score(q, hits[i].title, 0);
		if (sc < CATALOG_MIN_SCORE) continue;
		if (best < 0 || sc > best_score ||
		    (sc == best_score && catalog_song_better(&hits[i], &hits[best]))) {
			best = i;
			best_score = sc;
		}
	}
	if (best < 0) { free(hits); return 0; }
	memset(out, 0, sizeof *out);
	out->kind = SUB_SONG;
	out->catalog = 1;
	out->store_id = hits[best].id;
	out->collection_id = hits[best].collection_id;
	out->artist_id = hits[best].artist_id;
	out->score = best_score;
	out->rank = best;
	snprintf(out->title, sizeof out->title, "%s", hits[best].title);
	snprintf(out->artist, sizeof out->artist, "%s", hits[best].artist);
	snprintf(out->album, sizeof out->album, "%s", hits[best].album);
	out->tracks[0] = hits[best].id;
	out->n_tracks = 1;
	free(hits);
	return 1;
}

/* A beats b when it scores higher, or scores the same and sits closer to the
 * top of its own result list. A full tie keeps the earlier candidate, so the
 * evaluation order (artist, song, album) is the kind preference. */
static int catalog_cand_beats(const subject_t *a, const subject_t *b) {
	if (a->score != b->score) return a->score > b->score;
	if (a->rank != b->rank) return a->rank < b->rank;
	return 0;
}

/* Best catalogue subject for q across artist, song and album. Ties go artist
 * first, then song, then album: "Play Thriller" means the song more often
 * than the album, while "Kind of Blue" only matches an album by name.
 * Relevance position matters: a deep obscure artist or a minor song that
 * merely shares an album's name must not beat the top hit of another kind.
 * An exact first hit stops the search, since nothing later can beat it. */
static int catalog_resolve_any(const char *q, const char *artist_hint, const char *album_hint,
                               subject_t *out) {
	subject_t cand;
	int have = 0;
	if (catalog_resolve_artist(q, &cand)) {
		*out = cand;
		have = 1;
		if (cand.score >= 100 && cand.rank == 0) return 1;
	}
	if (catalog_resolve_song(q, artist_hint, album_hint, &cand)) {
		if (!have || catalog_cand_beats(&cand, out)) *out = cand;
		have = 1;
		if (cand.score >= 100 && cand.rank == 0) return 1;
	}
	if (catalog_resolve_album(q, artist_hint, &cand) &&
	    (!have || catalog_cand_beats(&cand, out))) { *out = cand; have = 1; }
	return have;
}

static int catalog_resolve(const char *want, const char *q, const char *artist_hint,
                           const char *album_hint, subject_t *out) {
	if (!strcmp(want, "artist")) return catalog_resolve_artist(q, out);
	if (!strcmp(want, "album")) return catalog_resolve_album(q, artist_hint, out);
	if (!strcmp(want, "song")) return catalog_resolve_song(q, artist_hint, album_hint, out);
	return catalog_resolve_any(q, artist_hint, album_hint, out);
}

/* Rewrites a resolved song into the album it is on, for --play album. A
 * library song uses its own album row; a catalogue song picks among the
 * albums that carry it, skipping various-artists sets and tribute/karaoke
 * albums and preferring a studio album over compilations. */
static int subject_to_album(sqlite3 *h, subject_t *s, const char *album_hint) {
	if (s->kind == SUB_ALBUM) return 1;
	if (s->kind != SUB_SONG) return 0;
	if (!s->catalog) {
		sqlite3_stmt *st = prepare(h, "SELECT i.album_pid, COALESCE(a.album, '') FROM item i"
		                              " LEFT JOIN album a ON a.album_pid = i.album_pid"
		                              " WHERE i.item_pid = ?1");
		sqlite3_bind_int64(st, 1, s->pid);
		int ok = 0;
		if (sqlite3_step(st) == SQLITE_ROW) {
			sqlite3_int64 album_pid = sqlite3_column_int64(st, 0);
			const unsigned char *t = sqlite3_column_text(st, 1);
			if (album_pid != 0) {
				s->kind = SUB_ALBUM;
				s->pid = album_pid;
				snprintf(s->title, sizeof s->title, "%s", t && *t ? (const char *)t : "");
				ok = 1;
			}
		}
		sqlite3_finalize(st);
		return ok;
	}

	catalog_hit_t *hits = malloc(sizeof(*hits) * 200);
	if (!hits) oom();
	char *body = catalog_search("song", "songTerm", s->title, 200);
	int n = body ? catalog_parse_hits(body, 0, hits, 200) : 0;
	free(body);
	char want_artist[256] = "";
	normalize_ascii(s->artist, want_artist, sizeof want_artist);
	int best = -1;
	for (int i = 0; i < n; i++) {
		char na[256] = "";
		normalize_ascii(hits[i].artist, na, sizeof na);
		if (hits[i].artist_id != s->artist_id && strcmp(na, want_artist)) continue;
		if (catalog_name_score(s->title, hits[i].title, 0) < 85) continue;
		if (album_hint && *album_hint &&
		    catalog_name_score(album_hint, hits[i].album, 1) < CATALOG_MIN_SCORE) continue;
		if (catalog_is_tribute(hits[i].album)) continue;
		if (hits[i].collection_artist[0]) {
			char ca[256] = "";
			normalize_ascii(hits[i].collection_artist, ca, sizeof ca);
			if (strcmp(ca, want_artist)) continue;
		}
		if (best < 0 || catalog_album_pick_better(hits[i].album, hits[best].album))
			best = i;
	}
	long long collection = best >= 0 ? hits[best].collection_id : s->collection_id;
	char album_title[256] = "";
	snprintf(album_title, sizeof album_title, "%s",
	         best >= 0 ? hits[best].album : s->album);
	free(hits);
	if (collection <= 0) return 0;
	s->kind = SUB_ALBUM;
	s->store_id = collection;
	s->collection_id = collection;
	snprintf(s->title, sizeof s->title, "%s", album_title);
	s->n_tracks = catalog_collection_tracks(collection, s->tracks, MAX_STORE_IDS);
	return s->n_tracks > 0;
}

/* Notes ambiguous substring matches on stderr; stdout stays clean for --json. */
static void note_others(const cands_t *c, const cand_t *best, const char *q,
                        const char *what, int hits, int show_count) {
	if (hits < 2) return;
	fprintf(stderr, "note: %d %ss match \"%s\"; using \"%s\"", hits, what, q, best->title);
	if (show_count) fprintf(stderr, " (%lld tracks)", best->count);
	int shown = 0;
	for (int i = 0; i < c->n && shown < 3; i++) {
		if (&c->v[i] == best || !icontains(c->v[i].title, q)) continue;
		fprintf(stderr, "%s\"%s\"", shown ? ", " : "; others: ", c->v[i].title);
		shown++;
	}
	fputc('\n', stderr);
}

/* Up to 5 titles matching any word of q, for a "no match" hint. */
static void suggest(sqlite3 *h, const char *sql, const char *q, char *out, size_t outsz) {
	char words[MAX_QUERY + 1], found[SUGGEST_MAX][256];
	int nf = 0;
	snprintf(words, sizeof words, "%s", q);
	char *save = NULL;
	for (char *w = strtok_r(words, " \t", &save); w && nf < SUGGEST_MAX;
	     w = strtok_r(NULL, " \t", &save)) {
		char pat[MAX_QUERY * 2 + 4];
		if (like_pattern(pat, sizeof pat, w) < 0) continue;
		sqlite3_stmt *st = prepare(h, sql);
		sqlite3_bind_text(st, 1, pat, -1, SQLITE_TRANSIENT);
		int rc;
		while (nf < SUGGEST_MAX && (rc = sqlite3_step(st)) == SQLITE_ROW) {
			const unsigned char *t = sqlite3_column_text(st, 0);
			if (!t || !*t) continue;
			int dup = 0;
			for (int i = 0; i < nf; i++)
				if (ieq(found[i], (const char *)t)) dup = 1;
			if (!dup) snprintf(found[nf++], sizeof found[0], "%s", (const char *)t);
		}
		sqlite3_finalize(st);
	}
	out[0] = '\0';
	for (int i = 0; i < nf; i++) {
		size_t used = strlen(out), room = used < outsz ? outsz - used : 0;
		if (room < 2) break;
		snprintf(out + used, room, "%s\"%s\"", i ? ", " : " (closest: ", found[i]);
	}
	if (nf) {
		size_t used = strlen(out), room = used < outsz ? outsz - used : 0;
		if (room >= 2) snprintf(out + used, room, ")");
	}
}

/* Scans all rows from st and returns the best fuzzy match (score >= 65). */
static int fuzzy_scan(sqlite3 *h, sqlite3_stmt *st, const char *q,
                      cand_t *out, int *out_score) {
	int best_score = 0;
	cand_t best = {0};
	int rc;
	while ((rc = sqlite3_step(st)) == SQLITE_ROW) {
		const unsigned char *t = sqlite3_column_text(st, 2);
		if (!t || !*t) continue;
		int sc = match_score(q, (const char *)t);
		if (sc < 65) continue;
		long long cnt = (long long)sqlite3_column_int64(st, 1);
		if (sc > best_score || (sc == best_score && cnt > best.count)) {
			best_score = sc;
			best.id = sqlite3_column_int64(st, 0);
			best.count = cnt;
			snprintf(best.title, sizeof best.title, "%s", (const char *)t);
		}
	}
	if (rc != SQLITE_DONE) local_fail("library query failed: %s", sqlite3_errmsg(h));
	if (best_score >= 65) {
		*out = best;
		if (out_score) *out_score = best_score;
		return 1;
	}
	if (out_score) *out_score = 0;
	return 0;
}

static int resolve_named_try(sqlite3 *h, const char *what, const char *q,
                             const char *sql, const char *sql_all,
                             const char *sql_try, int fail_on_miss, int notes,
                             sqlite3_int64 *out_pid, int *out_score,
                             long long *out_count,
                             char *out_title, size_t out_title_sz) {
	char pat[MAX_QUERY * 2 + 4];
	if (!*q) {
		if (fail_on_miss) local_fail("%s name is empty", what);
		return 0;
	}
	if (like_pattern(pat, sizeof pat, q) < 0) {
		if (fail_on_miss) local_fail("%s name is too long (max %d bytes)", what, MAX_QUERY);
		return 0;
	}
	cands_t c = {0};
	sqlite3_stmt *st = prepare(h, sql);
	sqlite3_bind_text(st, 1, q, -1, SQLITE_TRANSIENT);
	sqlite3_bind_text(st, 2, pat, -1, SQLITE_TRANSIENT);
	cands_read(h, st, &c);
	sqlite3_finalize(st);

	int hits = 0;
	const cand_t *best = pick_match(&c, q, &hits);
	if (best) {
		if (notes) note_others(&c, best, q, what, hits, 1);
		*out_pid = best->id;
		if (out_score) *out_score = match_score(q, best->title);
		if (out_count) *out_count = best->count;
		if (out_title && out_title_sz) snprintf(out_title, out_title_sz, "%s", best->title);
		cands_free(&c);
		return 1;
	}
	cands_free(&c);

	if (sql_all) {
		cand_t fbest = {0};
		int fscore = 0;
		sqlite3_stmt *fst = prepare(h, sql_all);
		int ok = fuzzy_scan(h, fst, q, &fbest, &fscore);
		sqlite3_finalize(fst);
		if (ok) {
			*out_pid = fbest.id;
			if (out_score) *out_score = fscore;
			if (out_count) *out_count = fbest.count;
			if (out_title && out_title_sz) snprintf(out_title, out_title_sz, "%s", fbest.title);
			return 1;
		}
	}

	if (fail_on_miss && sql_try) {
		char hint[512] = "", msg[768];
		suggest(h, sql_try, q, hint, sizeof hint);
		snprintf(msg, sizeof msg, "no %s matched \"%s\"%s", what, q, hint);
		local_fail("%s", msg);
	} else if (fail_on_miss) {
		local_fail("no %s matched \"%s\"", what, q);
	}
	if (out_score) *out_score = 0;
	if (out_count) *out_count = 0;
	return 0;
}

static int resolve_song_try(sqlite3 *h, const char *q, const char *artist,
                            const char *album, int fail_on_miss, int notes,
                            sqlite3_int64 *out_pid, int *out_score,
                            long long *out_count,
                            char *out_title, size_t out_title_sz) {
	char pat[MAX_QUERY * 2 + 4], apat[MAX_QUERY * 2 + 4], lpat[MAX_QUERY * 2 + 4];
	if (!*q) {
		if (fail_on_miss) local_fail("song name is empty");
		return 0;
	}
	if (like_pattern(pat, sizeof pat, q) < 0) {
		if (fail_on_miss) local_fail("song name is too long (max %d bytes)", MAX_QUERY);
		return 0;
	}
	if (artist && !sql_song_artist[0]) {
		if (fail_on_miss) local_fail("library database has no track artist column to filter on");
		return 0;
	}
	if (artist && like_pattern(apat, sizeof apat, artist) < 0) {
		if (fail_on_miss) local_fail("artist name is too long (max %d bytes)", MAX_QUERY);
		return 0;
	}
	if (album && like_pattern(lpat, sizeof lpat, album) < 0) {
		if (fail_on_miss) local_fail("album name is too long (max %d bytes)", MAX_QUERY);
		return 0;
	}

	char sql[MAX_SQL * 2];
	snprintf(sql, sizeof sql, "%s%s%s" SQL_SONG_TAIL, sql_songs,
	         artist ? sql_song_artist : "", album ? SQL_SONG_ALBUM : "");
	cands_t c = {0};
	sqlite3_stmt *st = prepare(h, sql);
	sqlite3_bind_text(st, 1, q, -1, SQLITE_TRANSIENT);
	sqlite3_bind_text(st, 2, pat, -1, SQLITE_TRANSIENT);
	if (artist) sqlite3_bind_text(st, 3, apat, -1, SQLITE_TRANSIENT);
	if (album) sqlite3_bind_text(st, 4, lpat, -1, SQLITE_TRANSIENT);
	cands_read(h, st, &c);
	sqlite3_finalize(st);

	int hits = 0;
	const cand_t *best = pick_match(&c, q, &hits);
	if (best) {
		if (notes) note_others(&c, best, q, "song", hits, 0);
		*out_pid = best->id;
		if (out_score) *out_score = match_score(q, best->title);
		if (out_count) *out_count = 1;
		if (out_title && out_title_sz) snprintf(out_title, out_title_sz, "%s", best->title);
		cands_free(&c);
		return 1;
	}
	cands_free(&c);

	/* Fuzzy fallback when LIKE found nothing (when unfiltered, or with same artist/album filters). */
	char fsql[MAX_SQL * 2];
	snprintf(fsql, sizeof fsql, "%s AND (?1 IS NULL OR 1=1) AND (?2 IS NULL OR 1=1)%s%s",
	         sql_all_songs, artist ? sql_song_artist : "", album ? SQL_SONG_ALBUM : "");
	cand_t fbest = {0};
	int fscore = 0;
	sqlite3_stmt *fst = prepare(h, fsql);
	sqlite3_bind_null(fst, 1);
	sqlite3_bind_null(fst, 2);
	if (artist) sqlite3_bind_text(fst, 3, apat, -1, SQLITE_TRANSIENT);
	if (album) sqlite3_bind_text(fst, 4, lpat, -1, SQLITE_TRANSIENT);
	int ok = fuzzy_scan(h, fst, q, &fbest, &fscore);
	sqlite3_finalize(fst);
	if (ok) {
		*out_pid = fbest.id;
		if (out_score) *out_score = fscore;
		if (out_count) *out_count = 1;
		if (out_title && out_title_sz) snprintf(out_title, out_title_sz, "%s", fbest.title);
		return 1;
	}

	if (fail_on_miss) {
		char hint[512] = "", msg[768], by[MAX_QUERY + 16] = "", on[MAX_QUERY + 16] = "";
		suggest(h, sql_try_songs, q, hint, sizeof hint);
		if (artist) snprintf(by, sizeof by, " by \"%s\"", artist);
		if (album) snprintf(on, sizeof on, " on \"%s\"", album);
		snprintf(msg, sizeof msg, "no song matched \"%s\"%s%s%s", q, by, on, hint);
		local_fail("%s", msg);
	}
	if (out_score) *out_score = 0;
	if (out_count) *out_count = 0;
	return 0;
}

/* Library side of name resolution: fills g_subject from a library match. */
static int local_named(sqlite3 *h, const char *what, const char *q,
                       const char *sql, const char *sql_all, const char *sql_try,
                       subject_kind_t kind, int notes) {
	sqlite3_int64 pid = 0;
	char title[256] = "";
	if (!resolve_named_try(h, what, q, sql, sql_all, sql_try, 0, notes, &pid, NULL, NULL,
	                       title, sizeof title))
		return 0;
	memset(&g_subject, 0, sizeof g_subject);
	g_subject.kind = kind;
	g_subject.pid = pid;
	snprintf(g_subject.title, sizeof g_subject.title, "%s", title);
	g_have_subject = 1;
	return 1;
}

static int local_song(sqlite3 *h, const char *q, const char *artist, const char *album,
                      int notes) {
	sqlite3_int64 pid = 0;
	char title[256] = "";
	if (!resolve_song_try(h, q, artist, album, 0, notes, &pid, NULL, NULL, title, sizeof title))
		return 0;
	memset(&g_subject, 0, sizeof g_subject);
	g_subject.kind = SUB_SONG;
	g_subject.pid = pid;
	snprintf(g_subject.title, sizeof g_subject.title, "%s", title);
	g_have_subject = 1;
	return 1;
}

/* Collects up to MAX_STORE_IDS usable store IDs in play order. Errors when the
 * selection is bigger, with the real count, so the caller can narrow it. */
static int store_ids(sqlite3 *h, const char *sql, sqlite3_int64 pid,
                     long long *ids, const char *what) {
	sqlite3_stmt *st = prepare(h, sql);
	sqlite3_bind_int64(st, 1, pid);
	int n = 0, rc;
	while ((rc = sqlite3_step(st)) == SQLITE_ROW) {
		if (sqlite3_column_type(st, 0) == SQLITE_NULL) continue;
		long long id = (long long)sqlite3_column_int64(st, 0);
		if (id == 0) continue;
		if (n < MAX_STORE_IDS) ids[n] = id;
		n++;
	}
	if (rc != SQLITE_DONE) {
		sqlite3_finalize(st);
		local_fail("library query failed: %s", sqlite3_errmsg(h));
	}
	sqlite3_finalize(st);
	if (n > MAX_STORE_IDS)
		local_fail("that %s has %d tracks, over the %d limit", what, n, MAX_STORE_IDS);
	return n;
}

/* {"ids":["1099438666",...],"start":"1099438683","mode":"replace"}; the start
 * key is omitted when start is NULL. A non-zero album_collection adds
 * "albumID" and "country" so the tweak opens that album's page too. Caller
 * frees. */
static char *store_args(const long long *ids, int n, const char *mode,
                        const long long *start, long long album_collection) {
	dbuf d = {0};
	dbuf_add(&d, "{\"ids\":[");
	for (int i = 0; i < n; i++) {
		char num[32];
		snprintf(num, sizeof num, "%s%lld\"", i ? ",\"" : "\"", ids[i]);
		dbuf_add(&d, num);
	}
	dbuf_add(&d, "],");
	if (start) {
		char num[32];
		snprintf(num, sizeof num, "\"start\":\"%lld\",", *start);
		dbuf_add(&d, num);
	}
	dbuf_add(&d, "\"mode\":\"");
	dbuf_add(&d, mode);
	if (album_collection > 0) {
		dbuf_addf(&d, "\",\"albumID\":\"%lld\",\"country\":\"%s",
		          album_collection, catalog_country_lower());
	}
	dbuf_add(&d, "\"}");
	return d.buf;
}

/* Persistent IDs go on the wire as unsigned decimals: SQLite may hand back a
 * negative int64 and the tweak parses the string with strtoull. */
static void pid_string(sqlite3_int64 pid, char *out, size_t n) {
	snprintf(out, n, "%llu", (unsigned long long)(uint64_t)pid);
}

/* The status payload carries 64-bit IDs as decimal strings, normally the
 * unsigned form of a pid. strtoull folds either sign back to the same bits. */
static sqlite3_int64 parse_pid(const char *s) {
	return (sqlite3_int64)strtoull(s, NULL, 10);
}

/* Position of id in an ordered store list, or -1. */
static int index_of_id(const long long *ids, int n, long long id) {
	for (int i = 0; i < n; i++)
		if (ids[i] == id) return i;
	return -1;
}

/* One-row text lookup; out is empty when the pid has no row. */
static void lookup_name(sqlite3 *h, const char *sql, sqlite3_int64 pid,
                        char *out, size_t n) {
	out[0] = '\0';
	sqlite3_stmt *st = prepare(h, sql);
	sqlite3_bind_int64(st, 1, pid);
	int rc = sqlite3_step(st);
	if (rc == SQLITE_ROW) {
		const unsigned char *t = sqlite3_column_text(st, 0);
		if (t) snprintf(out, n, "%s", (const char *)t);
	} else if (rc != SQLITE_DONE) {
		sqlite3_finalize(st);
		local_fail("library query failed: %s", sqlite3_errmsg(h));
	}
	sqlite3_finalize(st);
}

static long long db_count(sqlite3 *h, const char *sql) {
	sqlite3_stmt *st = prepare(h, sql);
	int rc = sqlite3_step(st);
	if (rc != SQLITE_ROW) {
		sqlite3_finalize(st);
		local_fail("library query failed: %s", sqlite3_errmsg(h));
	}
	long long n = (long long)sqlite3_column_int64(st, 0);
	sqlite3_finalize(st);
	return n;
}

static int cmd_library(int as_json) {
	sqlite3 *h = open_db();
	long long songs = db_count(h, "SELECT COUNT(*) FROM item WHERE media_type = 8");
	long long albums = db_count(h, "SELECT COUNT(*) FROM album");
	long long artists = db_count(h, "SELECT COUNT(*) FROM album_artist");
	close_db(h);
	if (as_json)
		printf("{\"songs\":%lld,\"albums\":%lld,\"artists\":%lld}\n", songs, albums, artists);
	else
		printf("%lld songs, %lld albums, %lld artists\n", songs, albums, artists);
	return 0;
}

typedef struct { char title[256], artist[256], album[256]; } row_t;

static int cmd_search(const char *q, long limit, int as_json) {
	char pat[MAX_QUERY * 2 + 4];
	if (!*q) local_fail("search query is empty");
	if (like_pattern(pat, sizeof pat, q) < 0)
		local_fail("search query is too long (max %d bytes)", MAX_QUERY);
	sqlite3 *h = open_db();
	ensure_schema(h);

	static row_t rows[SEARCH_MAX];
	int n = 0, rc;
	sqlite3_stmt *st = prepare(h, sql_search);
	sqlite3_bind_text(st, 1, pat, -1, SQLITE_TRANSIENT);
	sqlite3_bind_int(st, 2, (int)limit);
	while ((rc = sqlite3_step(st)) == SQLITE_ROW) {
		if (n == SEARCH_MAX) break;
		const unsigned char *t = sqlite3_column_text(st, 0);
		const unsigned char *a = sqlite3_column_text(st, 1);
		const unsigned char *b = sqlite3_column_text(st, 2);
		snprintf(rows[n].title, sizeof rows[n].title, "%s", t ? (const char *)t : "");
		snprintf(rows[n].artist, sizeof rows[n].artist, "%s", a ? (const char *)a : "");
		snprintf(rows[n].album, sizeof rows[n].album, "%s", b ? (const char *)b : "");
		n++;
	}
	if (rc != SQLITE_DONE && rc != SQLITE_ROW) {
		sqlite3_finalize(st);
		local_fail("library query failed: %s", sqlite3_errmsg(h));
	}
	sqlite3_finalize(st);
	close_db(h);

	if (as_json) {
		printf("{\"count\":%d,\"items\":[", n);
		for (int i = 0; i < n; i++) {
			printf("%s{\"title\":", i ? "," : "");
			put_json_string(rows[i].title);
			fputs(",\"artist\":", stdout);
			put_json_string(rows[i].artist);
			fputs(",\"album\":", stdout);
			put_json_string(rows[i].album);
			putchar('}');
		}
		puts("]}");
		return 0;
	}
	printf("%d result%s\n", n, n == 1 ? "" : "s");
	for (int i = 0; i < n; i++) {
		printf("%d. %s", i + 1, rows[i].title[0] ? rows[i].title : "(untitled)");
		if (rows[i].artist[0]) printf(" - %s", rows[i].artist);
		if (rows[i].album[0]) printf("  [%s]", rows[i].album);
		putchar('\n');
	}
	return 0;
}

/* ---------- commands ---------- */

static void usage(void) {
	fputs("usage: musicremote [--json] [--dry-run] <command> [args]\n"
	      "  status\n"
	      "  play | pause | toggle | next | prev\n"
	      "  find <query> [--as any|artist|album|song] [--play match|album] [--source catalog|mix|library]\n"
	      "               [--limit N] [--replace|--append|--next]\n"
	      "  genre <query> [--source catalog|mix|library] [--limit N] [--replace|--append|--next]\n"
	      "  playlist <query> [--shuffle] [--limit N] [--replace|--append|--next]\n"
	      "  album|artist <query> [--play match|album] [--replace|--append|--next]\n"
	      "  song <query> [--artist <name>] [--album <name>] [--play match|album] [--replace|--append|--next]\n"
	      "  albumof <song> [--artist <name>] [--album <name>] [--replace|--append|--next]\n"
	      "  queue album [--next | --rest | --append | --from-start]\n"
	      "  queue artist [--next | --append]\n"
	      "  transfer [target] [--to <target>] [--from <source>] [--overlap <sec>] [--sync <sec>] [--play|--pause]\n"
	      "  pull [source] [--from <source>] [--overlap <sec>] [--sync <sec>] [--play|--pause]\n"
	      "  snapshot\n"
	      "  receive [--b64 <payload> | --data <json>] [--play|--pause]\n"
	      "  search <query> [--limit N]\n"
	      "  library\n"
	      "  state\n"
	      "  wait [playing|paused|stopped] [--timeout <sec>]\n"
	      "  seek <seconds>\n"
	      "  count songs|albums|artists\n"
	      "  love [on|off|toggle|status]\n"
	      "  volume <0.0-1.0>\n"
	      "  raw '<json object containing \"action\">'\n"
	      "--json prints the raw response data\n"
	      "--dry-run prints the resolved queue without sending it\n"
	      "MUSICREMOTE_DIR and MUSICREMOTE_DB override the paths (testing)\n", stderr);
}

static int usage_error(const char *msg) { fprintf(stderr, "%s\n", msg); usage(); return 64; }

static const char *mode_flag(const char *a) {
	if (!strcmp(a, "--replace")) return "replace";
	if (!strcmp(a, "--append")) return "append";
	if (!strcmp(a, "--next")) return "next";
	return NULL;
}

/* Sends one request over the shared transport and stores the response data in
 * *out (never NULL on success). Transport errors are printed here, honouring
 * --json, and returned as the exit code. Nothing is printed on success. */
static int exec_request(const request_t *req, int as_json, char **out) {
	*out = NULL;
	if (mkdir_p(dir_path) != 0) {
		fprintf(stderr, "cannot create %s: %s\n", dir_path, strerror(errno));
		return 1;
	}
	if (take_lock() < 0) {
		fputs("another musicremote request is in progress\n", stderr);
		return 2;
	}

	/* The body grows with the id list: a 600-track store queue is far past
	 * the old 8 KB stack buffer. Caller caps the list at MAX_STORE_IDS. */
	char id[17];
	snprintf(id, sizeof id, "%08X%08X", (unsigned)arc4random(), (unsigned)arc4random());
	size_t blen = strlen(req->action) + strlen(req->args) + 96;
	char *body = malloc(blen);
	if (!body) oom();
	/* "ts" lets the bridge discard this request if it only gets to it long
	 * after we gave up waiting (see the no-answer path below). */
	int n = snprintf(body, blen, "{\"id\":\"%s\",\"action\":\"%s\",\"args\":%s,\"ts\":%lld}",
	                 id, req->action, req->args, (long long)time(NULL));
	if (n < 0 || (size_t)n >= blen) {
		fputs("request too large\n", stderr);
		free(body);
		return 1;
	}
	if (write_atomic(req_path, tmp_path, body, (size_t)n) != 0) {
		fprintf(stderr, "cannot write %s: %s\n", req_path, strerror(errno));
		free(body);
		return 1;
	}
	free(body);

	char *data = NULL, *error = NULL;
	int r = RESP_NONE;
	// Darwin notifications can be coalesced or missed, and the tweak ignores a
	// request whose file it already consumed, so re-posting is safe.
	for (int attempt = 0; attempt < MAX_ATTEMPTS && r == RESP_NONE; attempt++) {
		int wait_ms = ATTEMPT_MS_LIST[attempt];
		if (g_cmd_start_s > 0.0) {
			double rem_ms = 18000.0 - (now_seconds() - g_cmd_start_s) * 1000.0;
			if (attempt > 0 && rem_ms <= 0.0) break;
			if (rem_ms < (double)wait_ms) wait_ms = rem_ms > 2500.0 ? (int)rem_ms : (attempt == 0 ? 2500 : (int)rem_ms);
			if (wait_ms <= 0) break;
		}
		CFStringRef note = CFStringCreateWithCString(NULL, NOTIFY_REQ, kCFStringEncodingUTF8);
		if (note) {
			CFNotificationCenterPostNotification(CFNotificationCenterGetDarwinNotifyCenter(),
			                                    note, NULL, NULL, true);
			CFRelease(note);
		}
		r = poll_response(id, &data, &error, wait_ms);
	}
	if (r != RESP_NONE) unlink(req_path);
	/* On no answer, leave req.json in place: SpringBoard can be unresponsive
	 * for tens of seconds (locked device, unlock or app-launch transition),
	 * and the bridge claims it when it frees up. It discards requests older
	 * than two minutes, so a stale command never fires later. */

	if (r == RESP_NONE) {
		fputs("no answer from SpringBoard, the tweak is not loaded\n", stderr);
		return 2;
	}
	if (r == RESP_ERR) {
		if (as_json) print_json_error(error);
		else fprintf(stderr, "%s\n", error);
		free(error);
		return 1;
	}
	if (!data) {
		data = strdup("{}");
		if (!data) oom();
	}
	*out = data;
	return 0;
}

static int run_request(const request_t *req, int as_json) {
	if (opt_dry_run) {
		if (as_json)
			printf("{\"dryRun\":true,\"action\":\"%s\",\"args\":%s}\n", req->action, req->args);
		else
			printf("dry run: %s %s\n", req->action, req->args);
		return 0;
	}
	char *data = NULL;
	int rc = exec_request(req, as_json, &data);
	if (rc != 0) return rc;
	if (as_json) printf("%s\n", data);
	else print_data(req->action, data);
	free(data);
	return 0;
}

static int cmd_raw(int ac, char **av, int as_json) {
	if (ac < 2) return usage_error("raw needs a JSON args object");
	char action[64];
	if (!json_str(av[1], "action", action, sizeof action) || !action[0])
		return usage_error("raw object must contain an \"action\" string");
	const char *p = skip_ws(av[1]), *e = skip_value(p);
	if (*p != '{' || !e || *skip_ws(e))
		return usage_error("raw argument must be a single JSON object");
	request_t req = { action, av[1] };
	return run_request(&req, as_json);
}

/* ---------- current ---------- */

typedef struct {
	char state[32], title[256], album[256], artist[256];
	char album_id[24], album_artist_id[24], track_id[24], store_id[24];
} now_playing_t;

static void read_now_playing(const char *data, now_playing_t *np) {
	memset(np, 0, sizeof *np);
	json_str(data, "state", np->state, sizeof np->state);
	json_str(data, "title", np->title, sizeof np->title);
	json_str(data, "album", np->album, sizeof np->album);
	json_str(data, "artist", np->artist, sizeof np->artist);
	json_str(data, "albumID", np->album_id, sizeof np->album_id);
	json_str(data, "albumArtistID", np->album_artist_id, sizeof np->album_artist_id);
	json_str(data, "trackID", np->track_id, sizeof np->track_id);
	json_str(data, "storeID", np->store_id, sizeof np->store_id);
}

static double now_seconds(void) {
	struct timespec ts;
	if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0) return 0.0;
	return (double)ts.tv_sec + (double)ts.tv_nsec / 1000000000.0;
}

/* Poll the local player until it reports `want`. A handoff uses this so the
 * other device is paused only once this one is actually playing, instead of
 * after a fixed delay. Returns 0 when it reaches the state, 1 on timeout. */
static int wait_for_state(const char *want, double timeout) {
	double deadline = now_seconds() + timeout;
	for (;;) {
		request_t req = { "status", "{}" };
		char *data = NULL;
		if (exec_request(&req, 0, &data) == 0) {
			now_playing_t np;
			read_now_playing(data, &np);
			free(data);
			if (!strcmp(np.state[0] ? np.state : "unknown", want)) return 0;
		} else {
			free(data);
		}
		if (now_seconds() >= deadline) return 1;
		usleep(150000);
	}
}

/* Store ID of the item that is playing right now, or 0 when unknown. Used to
 * keep the playing track out of an album/artist queue so it is not heard twice. */
static long long playing_store_id(void) {
	request_t sreq = { "status", "{}" };
	char *status = NULL;
	if (exec_request(&sreq, 0, &status) != 0) {
		free(status);
		return 0;
	}
	now_playing_t np;
	read_now_playing(status, &np);
	free(status);
	/* A catalogue-only track reports no persistent ID, but it does report the
	 * store ID, which is all the queue needs. */
	if (np.store_id[0]) return parse_pid(np.store_id);
	if (!np.track_id[0]) return 0;
	sqlite3 *h = open_db();
	long long one[1] = { 0 };
	int n = store_ids(h, SQL_STORE_SONG, parse_pid(np.track_id), one, "song");
	close_db(h);
	return n > 0 ? one[0] : 0;
}

/* One word for the add-on's condition, and a number for the count conditions. */
static int cmd_state(int as_json) {
	request_t req = { "status", "{}" };
	char *data = NULL;
	int rc = exec_request(&req, as_json, &data);
	if (rc != 0) return rc;
	now_playing_t np;
	read_now_playing(data, &np);
	free(data);
	if (as_json) printf("{\"state\":\"%s\"}\n", np.state[0] ? np.state : "unknown");
	else printf("%s\n", np.state[0] ? np.state : "unknown");
	return 0;
}

static int cmd_wait(int ac, char **av, int as_json) {
	const char *want = "playing";
	double timeout = HANDOFF_WAIT_S;
	for (int i = 1; i < ac; i++) {
		if (!strcmp(av[i], "--timeout")) {
			if (++i >= ac) return usage_error("--timeout needs seconds");
			char *end = NULL;
			double v = strtod(av[i], &end);
			if (end == av[i] || *end || !isfinite(v) || v <= 0.0 || v > 30.0)
				return usage_error("--timeout must be between 0 and 30");
			timeout = v;
		} else if (!strcmp(av[i], "playing") || !strcmp(av[i], "paused") ||
		           !strcmp(av[i], "stopped") || !strcmp(av[i], "interrupted") ||
		           !strcmp(av[i], "seeking")) {
			want = av[i];
		} else {
			return usage_error("wait takes a state and --timeout");
		}
	}
	int ok = wait_for_state(want, timeout) == 0;
	if (as_json) printf("{\"ok\":%s,\"state\":\"%s\"}\n", ok ? "true" : "false", want);
	else if (ok) printf("%s\n", want);
	if (!ok) {
		fprintf(stderr, "timed out waiting for %s\n", want);
		return 1;
	}
	return 0;
}

static int cmd_seek(int ac, char **av, int as_json) {
	if (ac < 2) return usage_error("seek needs a position in seconds");
	char *end = NULL;
	double position = strtod(av[1], &end);
	if (end == av[1] || *end || !isfinite(position) || position < 0.0)
		return usage_error("seek needs a position in seconds");
	char args[64];
	snprintf(args, sizeof args, "{\"position\":%.3f}", position);
	request_t req = { "seek", args };
	return run_request(&req, as_json);
}

static int cmd_count(const char *what, int as_json) {
	const char *sql = !strcmp(what, "songs")
		? "SELECT count(*) FROM item WHERE media_type = 8"
		: !strcmp(what, "albums") ? "SELECT count(*) FROM album"
		: !strcmp(what, "artists") ? "SELECT count(*) FROM album_artist" : NULL;
	if (sql == NULL) return usage_error("count needs songs, albums or artists");
	sqlite3 *h = open_db();
	ensure_schema(h);
	sqlite3_stmt *st = prepare(h, sql);
	long long n = 0;
	if (sqlite3_step(st) == SQLITE_ROW) n = sqlite3_column_int64(st, 0);
	sqlite3_finalize(st);
	close_db(h);
	if (as_json) printf("{\"count\":%lld}\n", n);
	else printf("%lld\n", n);
	return 0;
}

/* liked_state in item_stats: 2 is loved, 0 is not. The column name is
 * Apple's; the command and the output say love. The track id the player
 * reports is the same item_pid the database uses. */
static int db_loved_state(sqlite3 *h, sqlite3_int64 pid) {
	sqlite3_stmt *st = prepare(h, "SELECT liked_state FROM item_stats WHERE item_pid = ?");
	sqlite3_bind_int64(st, 1, pid);
	int loved = -1;
	if (sqlite3_step(st) == SQLITE_ROW) loved = sqlite3_column_int(st, 0) != 0;
	sqlite3_finalize(st);
	return loved;
}

static int cmd_love(int ac, char **av, int as_json) {
	const char *what = ac > 1 ? av[1] : "on";
	if (strcmp(what, "on") && strcmp(what, "off") && strcmp(what, "toggle") &&
	    strcmp(what, "status"))
		return usage_error("love takes on, off, toggle or status");

	request_t sreq = { "status", "{}" };
	char *status = NULL;
	int rc = exec_request(&sreq, 0, &status);
	if (rc != 0) return rc;
	now_playing_t np;
	read_now_playing(status, &np);
	free(status);
	if (!np.track_id[0]) local_fail("nothing is playing");
	sqlite3_int64 pid = parse_pid(np.track_id);

	if (!strcmp(what, "status")) {
		sqlite3 *h = open_db();
		int loved = db_loved_state(h, pid);
		close_db(h);
		if (loved < 0) local_fail("this track is not in the library");
		if (as_json) printf("{\"loved\":%s}\n", loved ? "true" : "false");
		else printf("%s\n", loved ? "loved" : "not loved");
		return 0;
	}

	if (!strcmp(what, "toggle")) {
		sqlite3 *h = open_db();
		int loved = db_loved_state(h, pid);
		close_db(h);
		if (loved < 0) local_fail("this track is not in the library");
		what = loved ? "off" : "on";
	}
	int on = !strcmp(what, "on");
	request_t req = { "love", on ? "{\"on\":true}" : "{\"on\":false}" };
	char *data = NULL;
	rc = exec_request(&req, as_json, &data);
	if (rc != 0) return rc;
	free(data);

	/* Read back from the library so the answer is what was stored, not what
	 * was asked for. The player's own cached property does not refresh. */
	sqlite3 *h = open_db();
	int loved = db_loved_state(h, pid);
	close_db(h);
	if (loved < 0) local_fail("this track is not in the library");
	if (as_json) {
		printf("{\"loved\":%s}\n", loved ? "true" : "false");
		return 0;
	}
	printf("%s  %s", loved ? "loved" : "not loved", np.title);
	if (np.artist[0]) printf(" - %s", np.artist);
	putchar('\n');
	return 0;
}

enum { CUR_FROM_START = 1, CUR_REST = 2, CUR_APPEND = 4, CUR_NEXT = 8 };

/* queue album|artist turns a status reply into a queueByStore request. The
 * track list comes from the same database resolution as the name commands, so
 * the queue matches the library's own album/artist and play order. `current`
 * is kept as an alias. */
static int cmd_current(int ac, char **av, int as_json) {
	if (ac < 2 || (strcmp(av[1], "album") && strcmp(av[1], "artist")))
		return usage_error("queue needs album or artist");
	const char *what = av[1];
	int is_album = !strcmp(what, "album");
	int flags = 0;
	for (int i = 2; i < ac; i++) {
		int bit = !strcmp(av[i], "--from-start") ? CUR_FROM_START
		        : !strcmp(av[i], "--rest") ? CUR_REST
		        : !strcmp(av[i], "--append") ? CUR_APPEND
		        : !strcmp(av[i], "--next") ? CUR_NEXT : 0;
		if (!bit)
			return usage_error(is_album
			                   ? "queue album takes --next, --rest, --append or --from-start"
			                   : "queue artist takes only --append or --next");
		if (!is_album && (bit == CUR_FROM_START || bit == CUR_REST))
			return usage_error("queue artist takes only --append or --next");
		if (flags & bit) return usage_error("duplicate flag");
		flags |= bit;
	}
	if (flags && (flags & (flags - 1)))
		return usage_error("pick one of --from-start, --rest, --append or --next");
	/* queue album|artist plays the rest of it next, which is what "queue"
	 * means. Only an explicit flag changes that. */
	if (flags == 0) flags = CUR_NEXT;

	request_t sreq = { "status", "{}" };
	char *status = NULL;
	int rc = exec_request(&sreq, as_json, &status);
	if (rc != 0) return rc;
	now_playing_t np;
	read_now_playing(status, &np);
	free(status);
	/* A catalogue-only track has no library album ID, but it carries a store
	 * ID, which is enough to find the album. */
	int have_anchor = is_album ? (np.album_id[0] != 0 || np.store_id[0] != 0)
	                           : np.album_artist_id[0] != 0;
	if (!have_anchor || (!np.state[0] && !np.album_id[0] && !np.store_id[0]))
		local_fail("nothing is playing");

	sqlite3_int64 pid = is_album
		? (np.album_id[0] ? parse_pid(np.album_id) : 0)
		: parse_pid(np.album_artist_id);
	sqlite3 *h = open_db();
	ensure_schema(h);
	long long ids[MAX_STORE_IDS];
	int n = pid != 0 ? store_ids(h, is_album ? SQL_STORE_ALBUM : sql_store_artist_full, pid, ids, what) : 0;
	char name[256] = "";
	if (pid != 0)
		lookup_name(h, is_album ? SQL_ALBUM_NAME : SQL_ARTIST_NAME, pid, name, sizeof name);
	if (!name[0]) snprintf(name, sizeof name, "%s", is_album ? np.album : np.artist);
	if (!name[0]) snprintf(name, sizeof name, "(unknown)");
	long long playing_store = np.store_id[0] ? parse_pid(np.store_id) : 0;
	if (playing_store == 0 && np.track_id[0]) {
		long long one[1];
		if (store_ids(h, SQL_STORE_SONG, parse_pid(np.track_id), one, "song") > 0)
			playing_store = one[0];
	}
	close_db(h);

	/* queue album asks the catalogue for the album's full running order, so a
	 * partly added album still plays end to end. The library list stays as the
	 * fallback when the lookup fails or the store has a different edition. */
	long long album_collection = 0;
	if (is_album && playing_store != 0) {
		long long full[MAX_STORE_IDS];
		int full_n = catalog_album_ids(playing_store, full, MAX_STORE_IDS, &album_collection);
		if (full_n > 0 && (n == 0 || index_of_id(full, full_n, playing_store) >= 0)) {
			memcpy(ids, full, sizeof(long long) * (size_t)full_n);
			n = full_n;
		}
	}
	if (n == 0) local_fail("no stream ids for this %s", what);

	/* --rest and the default both need the playing track's store ID, found by
	 * position in the ordered list. That position is exactly what the player
	 * will play, so disc/track numbers are not used for it. */
	int track_index = playing_store != 0 ? index_of_id(ids, n, playing_store) : -1;

	const long long *send_ids = ids;
	int send_n = n;
	const char *mode = "replace";
	long long start_id = 0;
	const long long *start = NULL;

	if (flags & CUR_REST) {
		if (track_index < 0 || track_index + 1 >= n)
			local_fail("nothing after this track");
		send_ids = ids + track_index + 1;
		send_n = n - track_index - 1;
		mode = "append";
	} else if (flags & CUR_NEXT) {
		/* The whole album, in album order, with the playing song left out so
		 * it is not heard twice. It starts when this song ends. --rest is the
		 * flag for "only the tracks after this one". */
		mode = "next";
		if (track_index >= 0) {
			int kept = 0;
			for (int i = 0; i < n; i++)
				if (i != track_index) ids[kept++] = ids[i];
			n = kept;
			send_n = n;
			if (send_n == 0)
				local_fail("that track is the only one and it is already playing");
		}
	} else if (flags & CUR_APPEND) {
		mode = "append";
		/* Keep the playing track out of the appended copy. */
		if (track_index >= 0) {
			int kept = 0;
			for (int i = 0; i < n; i++)
				if (i != track_index) ids[kept++] = ids[i];
			n = kept;
			send_n = n;
			if (send_n == 0) local_fail("that track is the only one and it is already playing");
		}
	} else if (!(flags & CUR_FROM_START)) {
		if (track_index >= 0) {
			start_id = ids[track_index];
			start = &start_id;
		}
	}

	char *qargs = store_args(send_ids, send_n, mode, start,
	                         is_album && strcmp(mode, "replace") != 0 ? album_collection : 0);
	request_t qreq = { "queueByStore", qargs };
	char *qdata = NULL;
	rc = exec_request(&qreq, as_json, &qdata);
	free(qargs);
	if (rc != 0) return rc;
	if (as_json) {
		printf("%s\n", qdata);
	} else {
		printf("%s: %s\n", what, name);
		print_data("queueByStore", qdata);
	}
	free(qdata);
	return 0;
}

/* ---------- handoff / transfer ---------- */

#define RC_PLIST_PATH_NEW     "/var/mobile/Documents/RemoteCompanion/rc_triggers.plist"
#define RC_PLIST_PATH_LEGACY  "/var/mobile/Documents/rc_triggers.plist"
#define RC_MIGRATION_MARKER   "/var/mobile/Documents/RemoteCompanion/.migration-v1-complete"
#define ADDON_DOMAIN          "com.saihgupr.musicremote.addon"
#define SSH_TIMEOUT_MS        20000
#define MAX_RC_TARGETS        64

static int rc_documents_migration_complete(void) {
	FILE *marker = fopen(RC_MIGRATION_MARKER, "rb");
	if (!marker) return 0;
	char version[3] = {0};
	size_t length = fread(version, 1, sizeof version, marker);
	int failed = ferror(marker);
	fclose(marker);
	return !failed && ((length == 1 && version[0] == '1') ||
	                   (length == 2 && version[0] == '1' && version[1] == '\n'));
}

static const char *default_rc_plist_path(void) {
	if (rc_documents_migration_complete()) {
		return access(RC_PLIST_PATH_NEW, R_OK) == 0 ? RC_PLIST_PATH_NEW : RC_PLIST_PATH_LEGACY;
	}
	return access(RC_PLIST_PATH_LEGACY, R_OK) == 0 ? RC_PLIST_PATH_LEGACY : RC_PLIST_PATH_NEW;
}

typedef enum { TGT_NONE = 0, TGT_SSH, TGT_RC } target_kind_t;

typedef struct {
	target_kind_t kind;
	char id[96];
	char name[128];
	char host[256];
	char user[128];
	char password[256];
	char key_path[PATH_MAX];
	char token[256];
	int port;
	int has_password;
	int has_key;
} rc_target_t;

typedef struct {
	char target[256];
	double overlap;
	double sync;
	int always_play;
	char genre_source[32];
} addon_prefs_t;

static const char *effective_home(void) {
	const char *h = getenv("HOME");
	return (h && *h) ? h : "/var/mobile";
}

static void expand_tilde(const char *in, char *out, size_t n) {
	if (in[0] == '~' && (in[1] == '/' || in[1] == '\0')) {
		snprintf(out, n, "%s%s", effective_home(), in + 1);
	} else {
		snprintf(out, n, "%s", in);
	}
}

static int find_bin(const char *name, char *out, size_t n) {
	static const char *const dirs[] = {
		"/var/jb/usr/bin", "/var/jb/usr/local/bin", "/var/jb/bin",
		"/usr/bin", "/usr/local/bin", "/bin"
	};
	for (size_t i = 0; i < sizeof(dirs) / sizeof(dirs[0]); i++) {
		snprintf(out, n, "%s/%s", dirs[i], name);
		if (access(out, X_OK) == 0) return 1;
	}
	out[0] = '\0';
	return 0;
}

static const char B64URL[] =
	"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

static char *b64url_encode(const unsigned char *in, size_t len) {
	size_t cap = ((len + 2) / 3) * 4 + 1;
	char *out = malloc(cap);
	if (!out) oom();
	size_t j = 0;
	for (size_t i = 0; i < len; i += 3) {
		unsigned v = (unsigned)in[i] << 16;
		int rem = (int)(len - i);
		if (rem > 1) v |= (unsigned)in[i + 1] << 8;
		if (rem > 2) v |= (unsigned)in[i + 2];
		out[j++] = B64URL[(v >> 18) & 63];
		out[j++] = B64URL[(v >> 12) & 63];
		if (rem > 1) out[j++] = B64URL[(v >> 6) & 63];
		if (rem > 2) out[j++] = B64URL[v & 63];
	}
	out[j] = '\0';
	return out;
}

static int b64_val(unsigned char c) {
	if (c >= 'A' && c <= 'Z') return c - 'A';
	if (c >= 'a' && c <= 'z') return c - 'a' + 26;
	if (c >= '0' && c <= '9') return c - '0' + 52;
	if (c == '-' || c == '+') return 62;
	if (c == '_' || c == '/') return 63;
	return -1;
}

static char *b64_decode(const char *in, size_t *out_len) {
	size_t slen = strlen(in);
	unsigned char *out = malloc((slen * 3) / 4 + 4);
	if (!out) oom();
	unsigned val = 0;
	int bits = -8;
	size_t j = 0;
	for (size_t i = 0; i < slen; i++) {
		unsigned char c = (unsigned char)in[i];
		if (c == '=' || isspace(c)) continue;
		int d = b64_val(c);
		if (d < 0) { free(out); return NULL; }
		val = (val << 6) | (unsigned)d;
		bits += 6;
		if (bits >= 0) {
			out[j++] = (unsigned char)((val >> bits) & 0xFF);
			bits -= 8;
		}
	}
	out[j] = '\0';
	if (out_len) *out_len = j;
	return (char *)out;
}

static char *read_stdin_all(size_t max_bytes) {
	dbuf d = {0};
	char chunk[4096];
	for (;;) {
		ssize_t r = read(STDIN_FILENO, chunk, sizeof chunk);
		if (r < 0 && errno == EINTR) continue;
		if (r <= 0) break;
		if (d.len + (size_t)r > max_bytes) {
			free(d.buf);
			local_fail("input exceeds %zu bytes", max_bytes);
		}
		dbuf_reserve(&d, (size_t)r);
		memcpy(d.buf + d.len, chunk, (size_t)r);
		d.len += (size_t)r;
		d.buf[d.len] = '\0';
	}
	return d.buf ? d.buf : strdup("");
}

static int cf_to_cstr(CFTypeRef ref, char *out, size_t n) {
	out[0] = '\0';
	if (!ref) return 0;
	CFTypeID tid = CFGetTypeID(ref);
	if (tid == CFStringGetTypeID()) {
		if (!CFStringGetCString((CFStringRef)ref, out, (CFIndex)n, kCFStringEncodingUTF8)) {
			out[0] = '\0';
			return 0;
		}
		return out[0] != '\0';
	}
	if (tid == CFNumberGetTypeID()) {
		long long v = 0;
		if (CFNumberGetValue((CFNumberRef)ref, kCFNumberLongLongType, &v)) {
			snprintf(out, n, "%lld", v);
			return 1;
		}
	}
	return 0;
}

static void read_addon_prefs(addon_prefs_t *prefs) {
	memset(prefs, 0, sizeof *prefs);
	prefs->overlap = 0.0;
	prefs->sync = 0.0;
	prefs->always_play = 0;
	snprintf(prefs->genre_source, sizeof prefs->genre_source, "catalog");

	CFStringRef domain = CFSTR(ADDON_DOMAIN);
	CFPreferencesAppSynchronize(domain);

	CFTypeRef v = CFPreferencesCopyAppValue(CFSTR("target"), domain);
	if (v) {
		cf_to_cstr(v, prefs->target, sizeof prefs->target);
		CFRelease(v);
	}
	v = CFPreferencesCopyAppValue(CFSTR("genreSource"), domain);
	if (v) {
		char gs[32] = "";
		if (cf_to_cstr(v, gs, sizeof gs) &&
		    (!strcmp(gs, "catalog") || !strcmp(gs, "mix") || !strcmp(gs, "library"))) {
			snprintf(prefs->genre_source, sizeof prefs->genre_source, "%s", gs);
		}
		CFRelease(v);
	}
	v = CFPreferencesCopyAppValue(CFSTR("overlap"), domain);
	if (v) {
		if (CFGetTypeID(v) == CFNumberGetTypeID()) {
			double d = 1.0;
			if (CFNumberGetValue((CFNumberRef)v, kCFNumberDoubleType, &d) && isfinite(d)) {
				if (d < 0.0) d = 0.0;
				if (d > 5.0) d = 5.0;
				prefs->overlap = d;
			}
		} else if (CFGetTypeID(v) == CFStringGetTypeID()) {
			char buf[64];
			if (cf_to_cstr(v, buf, sizeof buf)) {
				char *end = NULL;
				double d = strtod(buf, &end);
				if (end != buf && isfinite(d)) {
					if (d < 0.0) d = 0.0;
					if (d > 5.0) d = 5.0;
					prefs->overlap = d;
				}
			}
		}
		CFRelease(v);
	}
	v = CFPreferencesCopyAppValue(CFSTR("sync"), domain);
	if (v) {
		double d = 0.0;
		int have = 0;
		if (CFGetTypeID(v) == CFNumberGetTypeID()) {
			have = CFNumberGetValue((CFNumberRef)v, kCFNumberDoubleType, &d) != 0;
		} else if (CFGetTypeID(v) == CFStringGetTypeID()) {
			char buf[64];
			if (cf_to_cstr(v, buf, sizeof buf)) {
				char *end = NULL;
				d = strtod(buf, &end);
				have = end != buf;
			}
		}
		if (have && isfinite(d)) {
			if (d < -5.0) d = -5.0;
			if (d > 5.0) d = 5.0;
			prefs->sync = d;
		}
		CFRelease(v);
	}
	v = CFPreferencesCopyAppValue(CFSTR("alwaysPlay"), domain);
	if (v) {
		if (CFGetTypeID(v) == CFBooleanGetTypeID()) {
			prefs->always_play = CFBooleanGetValue((CFBooleanRef)v) ? 1 : 0;
		} else if (CFGetTypeID(v) == CFNumberGetTypeID()) {
			int b = 0;
			if (CFNumberGetValue((CFNumberRef)v, kCFNumberIntType, &b)) prefs->always_play = b != 0;
		}
		CFRelease(v);
	}
}

static int dict_str(CFDictionaryRef d, CFStringRef k, char *out, size_t n) {
	return cf_to_cstr(CFDictionaryGetValue(d, k), out, n);
}

static int dict_int(CFDictionaryRef d, CFStringRef k, int def) {
	CFTypeRef v = CFDictionaryGetValue(d, k);
	if (!v) return def;
	if (CFGetTypeID(v) == CFNumberGetTypeID()) {
		int x = def;
		if (CFNumberGetValue((CFNumberRef)v, kCFNumberIntType, &x)) return x;
	} else if (CFGetTypeID(v) == CFStringGetTypeID()) {
		char buf[32];
		if (cf_to_cstr(v, buf, sizeof buf)) {
			long x = strtol(buf, NULL, 10);
			if (x > 0 && x <= 65535) return (int)x;
		}
	}
	return def;
}

static void parse_ssh_dict(CFDictionaryRef d, rc_target_t *t) {
	memset(t, 0, sizeof *t);
	t->kind = TGT_SSH;
	dict_str(d, CFSTR("id"), t->id, sizeof t->id);
	dict_str(d, CFSTR("name"), t->name, sizeof t->name);
	dict_str(d, CFSTR("host"), t->host, sizeof t->host);
	if (!dict_str(d, CFSTR("user"), t->user, sizeof t->user))
		snprintf(t->user, sizeof t->user, "mobile");
	t->port = dict_int(d, CFSTR("port"), 22);
	if (t->port <= 0 || t->port > 65535) t->port = 22;

	char auth[32] = "";
	dict_str(d, CFSTR("authType"), auth, sizeof auth);
	dict_str(d, CFSTR("keyPath"), t->key_path, sizeof t->key_path);
	dict_str(d, CFSTR("password"), t->password, sizeof t->password);
	if (ieq(auth, "key") && t->key_path[0]) {
		t->has_key = 1;
	} else if (t->password[0]) {
		t->has_password = 1;
	}
	if (!t->name[0]) snprintf(t->name, sizeof t->name, "%s", t->host);
}

static void parse_rc_dict(CFDictionaryRef d, rc_target_t *t) {
	memset(t, 0, sizeof *t);
	t->kind = TGT_RC;
	dict_str(d, CFSTR("id"), t->id, sizeof t->id);
	dict_str(d, CFSTR("name"), t->name, sizeof t->name);
	dict_str(d, CFSTR("host"), t->host, sizeof t->host);
	dict_str(d, CFSTR("token"), t->token, sizeof t->token);
	t->port = dict_int(d, CFSTR("port"), 8080);
	if (t->port <= 0 || t->port > 65535) t->port = 8080;
	if (!t->name[0]) snprintf(t->name, sizeof t->name, "%s", t->host);
}

static int load_rc_targets(rc_target_t *ssh, int max_ssh, int *n_ssh,
                           rc_target_t *rc, int max_rc, int *n_rc) {
	*n_ssh = 0;
	*n_rc = 0;
	const char *plist_path = getenv("MUSICREMOTE_RC_PLIST");
	if (!plist_path || !*plist_path) plist_path = default_rc_plist_path();

	FILE *f = fopen(plist_path, "rb");
	if (!f) return 0;
	if (fseek(f, 0, SEEK_END) != 0) { fclose(f); return 0; }
	long sz = ftell(f);
	if (sz <= 0 || sz > 8 * 1024 * 1024) { fclose(f); return 0; }
	rewind(f);
	unsigned char *buf = malloc((size_t)sz);
	if (!buf) { fclose(f); oom(); }
	size_t got = fread(buf, 1, (size_t)sz, f);
	fclose(f);

	CFDataRef data = CFDataCreateWithBytesNoCopy(kCFAllocatorDefault, buf, (CFIndex)got, kCFAllocatorNull);
	CFPropertyListRef plist = data ? CFPropertyListCreateWithData(kCFAllocatorDefault, data, kCFPropertyListImmutable, NULL, NULL) : NULL;
	if (data) CFRelease(data);
	free(buf);
	if (!plist) return 0;

	if (CFGetTypeID(plist) == CFDictionaryGetTypeID()) {
		CFDictionaryRef root = (CFDictionaryRef)plist;
		CFTypeRef arr = CFDictionaryGetValue(root, CFSTR("sshHosts"));
		if (arr && CFGetTypeID(arr) == CFArrayGetTypeID()) {
			CFIndex count = CFArrayGetCount((CFArrayRef)arr);
			for (CFIndex i = 0; i < count && *n_ssh < max_ssh; i++) {
				CFTypeRef item = CFArrayGetValueAtIndex((CFArrayRef)arr, i);
				if (item && CFGetTypeID(item) == CFDictionaryGetTypeID()) {
					rc_target_t t;
					parse_ssh_dict((CFDictionaryRef)item, &t);
					if (t.host[0]) ssh[(*n_ssh)++] = t;
				}
			}
		}
		arr = CFDictionaryGetValue(root, CFSTR("rcClients"));
		if (arr && CFGetTypeID(arr) == CFArrayGetTypeID()) {
			CFIndex count = CFArrayGetCount((CFArrayRef)arr);
			for (CFIndex i = 0; i < count && *n_rc < max_rc; i++) {
				CFTypeRef item = CFArrayGetValueAtIndex((CFArrayRef)arr, i);
				if (item && CFGetTypeID(item) == CFDictionaryGetTypeID()) {
					rc_target_t t;
					parse_rc_dict((CFDictionaryRef)item, &t);
					if (t.host[0]) rc[(*n_rc)++] = t;
				}
			}
		}
	}
	CFRelease(plist);
	return 1;
}

static int matches_target(const rc_target_t *t, const char *q) {
	return (t->id[0] && ieq(t->id, q)) ||
	       (t->name[0] && ieq(t->name, q)) ||
	       (t->host[0] && ieq(t->host, q));
}

static int looks_ios_ssh(const rc_target_t *t, const rc_target_t *rc, int n_rc) {
	if (ieq(t->user, "mobile")) return 1;
	if (icontains(t->name, "iphone") || icontains(t->name, "ipad") || icontains(t->name, "ipod"))
		return 1;
	if (icontains(t->host, "iphone") || icontains(t->host, "ipad") || icontains(t->host, "ipod"))
		return 1;
	for (int i = 0; i < n_rc; i++) {
		if (ieq(rc[i].host, t->host)) return 1;
	}
	return 0;
}

static const char *trim_copy(const char *s, char *out, size_t n) {
	while (*s && isspace((unsigned char)*s)) s++;
	snprintf(out, n, "%s", s);
	size_t len = strlen(out);
	while (len > 0 && isspace((unsigned char)out[len - 1])) out[--len] = '\0';
	return out;
}

static void parse_direct_ssh(const char *spec, rc_target_t *out) {
	memset(out, 0, sizeof *out);
	out->kind = TGT_SSH;
	out->port = 22;
	snprintf(out->user, sizeof out->user, "mobile");

	const char *at = strchr(spec, '@');
	const char *hostpart = spec;
	if (at && at != spec) {
		size_t ulen = (size_t)(at - spec);
		if (ulen >= sizeof out->user) ulen = sizeof out->user - 1;
		memcpy(out->user, spec, ulen);
		out->user[ulen] = '\0';
		hostpart = at + 1;
	}
	const char *colon = strchr(hostpart, ':');
	if (colon && !strchr(colon + 1, ':')) {
		size_t hlen = (size_t)(colon - hostpart);
		if (hlen >= sizeof out->host) hlen = sizeof out->host - 1;
		memcpy(out->host, hostpart, hlen);
		out->host[hlen] = '\0';
		long p = strtol(colon + 1, NULL, 10);
		if (p > 0 && p <= 65535) out->port = (int)p;
	} else {
		snprintf(out->host, sizeof out->host, "%s", hostpart);
	}
	if (!out->host[0] || out->host[0] == '-' || strchr(out->host, ' ') ||
	    out->user[0] == '-' || strchr(out->user, ' ')) {
		local_fail("invalid target host \"%s\"", spec);
	}
	snprintf(out->name, sizeof out->name, "%s", out->host);
}

static void resolve_target(const char *explicit_target, const addon_prefs_t *prefs,
                           int require_ssh, rc_target_t *out) {
	rc_target_t ssh[MAX_RC_TARGETS], rc[MAX_RC_TARGETS];
	int n_ssh = 0, n_rc = 0;
	load_rc_targets(ssh, MAX_RC_TARGETS, &n_ssh, rc, MAX_RC_TARGETS, &n_rc);

	char qbuf[256];
	const char *raw = (explicit_target && *explicit_target) ? explicit_target : prefs->target;
	trim_copy(raw ? raw : "", qbuf, sizeof qbuf);

	if (qbuf[0] && !ieq(qbuf, "auto")) {
		for (int i = 0; i < n_ssh; i++) {
			if (matches_target(&ssh[i], qbuf)) { *out = ssh[i]; return; }
		}
		if (!require_ssh) {
			for (int i = 0; i < n_rc; i++) {
				if (matches_target(&rc[i], qbuf)) { *out = rc[i]; return; }
			}
		}
		parse_direct_ssh(qbuf, out);
		return;
	}

	for (int i = 0; i < n_ssh; i++) {
		if (looks_ios_ssh(&ssh[i], rc, n_rc)) { *out = ssh[i]; return; }
	}
	if (!require_ssh && n_rc > 0) {
		*out = rc[0];
		return;
	}
	if (require_ssh && n_rc > 0) {
		local_fail("pull requires SSH access to %s (add it under RemoteCompanion > Settings > Integrations > SSH Hosts)",
		           rc[0].name);
	}
	local_fail("no target device configured (add an SSH Host or Remote RC Client in RemoteCompanion, set Transfer Target in Add-ons > MusicRemote, or pass --to <host>)");
}

static int run_ssh_command(const rc_target_t *t, const char *remote_cmd,
                           const char *stdin_data, size_t stdin_len,
                           char **stdout_out, char **stderr_out) {
	*stdout_out = NULL;
	*stderr_out = NULL;

	char ssh_bin[PATH_MAX], sshpass_bin[PATH_MAX];
	if (!find_bin("ssh", ssh_bin, sizeof ssh_bin))
		local_fail("openssh-client is not installed (install openssh-client from Sileo or Zebra)");
	if (t->has_password && !find_bin("sshpass", sshpass_bin, sizeof sshpass_bin))
		local_fail("sshpass is not installed (install sshpass for password SSH auth, or use SSH keys)");

	char key_expanded[PATH_MAX] = "";
	if (t->has_key) expand_tilde(t->key_path, key_expanded, sizeof key_expanded);

	char dest[512], port_str[16];
	if (t->user[0]) snprintf(dest, sizeof dest, "%s@%s", t->user, t->host);
	else snprintf(dest, sizeof dest, "%s", t->host);
	snprintf(port_str, sizeof port_str, "%d", t->port > 0 ? t->port : 22);

	const char *argv[24];
	int argc = 0;
	if (t->has_password) {
		argv[argc++] = sshpass_bin;
		argv[argc++] = "-e";
	}
	argv[argc++] = ssh_bin;
	if (t->has_key && key_expanded[0]) {
		argv[argc++] = "-i";
		argv[argc++] = key_expanded;
	}
	argv[argc++] = "-p";
	argv[argc++] = port_str;
	argv[argc++] = "-o";
	argv[argc++] = "StrictHostKeyChecking=no";
	argv[argc++] = "-o";
	argv[argc++] = "UserKnownHostsFile=/dev/null";
	argv[argc++] = "-o";
	argv[argc++] = "ConnectTimeout=4";
	argv[argc++] = "-o";
	argv[argc++] = "LogLevel=ERROR";
	if (!t->has_password && !t->has_key) {
		argv[argc++] = "-o";
		argv[argc++] = "BatchMode=yes";
	}
	argv[argc++] = dest;
	argv[argc++] = remote_cmd;
	argv[argc] = NULL;

	int in_pipe[2] = {-1, -1}, out_pipe[2] = {-1, -1}, err_pipe[2] = {-1, -1};
	if (pipe(in_pipe) != 0 || pipe(out_pipe) != 0 || pipe(err_pipe) != 0) {
		for (int i = 0; i < 2; i++) {
			if (in_pipe[i] >= 0) close(in_pipe[i]);
			if (out_pipe[i] >= 0) close(out_pipe[i]);
			if (err_pipe[i] >= 0) close(err_pipe[i]);
		}
		local_fail("failed to create pipes for ssh");
	}

	posix_spawn_file_actions_t fa;
	posix_spawn_file_actions_init(&fa);
	posix_spawn_file_actions_adddup2(&fa, in_pipe[0], STDIN_FILENO);
	posix_spawn_file_actions_adddup2(&fa, out_pipe[1], STDOUT_FILENO);
	posix_spawn_file_actions_adddup2(&fa, err_pipe[1], STDERR_FILENO);
	posix_spawn_file_actions_addclose(&fa, in_pipe[0]);
	posix_spawn_file_actions_addclose(&fa, in_pipe[1]);
	posix_spawn_file_actions_addclose(&fa, out_pipe[0]);
	posix_spawn_file_actions_addclose(&fa, out_pipe[1]);
	posix_spawn_file_actions_addclose(&fa, err_pipe[0]);
	posix_spawn_file_actions_addclose(&fa, err_pipe[1]);

	/* Build child environment with SSHPASS when needed, without touching parent env. */
	size_t env_count = 0;
	for (char **e = environ; e && *e; e++) env_count++;
	char **child_env = calloc(env_count + 3, sizeof(char *));
	if (!child_env) oom();
	size_t ei = 0;
	for (char **e = environ; e && *e; e++) {
		if (!strncmp(*e, "SSHPASS=", 8) || !strncmp(*e, "PATH=", 5)) continue;
		child_env[ei++] = strdup(*e);
	}
	child_env[ei++] = strdup("PATH=/var/jb/usr/local/bin:/var/jb/usr/bin:/var/jb/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin");
	if (t->has_password) {
		size_t plen = strlen(t->password) + 9;
		char *sp = malloc(plen);
		if (!sp) oom();
		snprintf(sp, plen, "SSHPASS=%s", t->password);
		child_env[ei++] = sp;
	}
	child_env[ei] = NULL;

	signal(SIGPIPE, SIG_IGN);
	pid_t pid = 0;
	int serr = posix_spawn(&pid, argv[0], &fa, NULL, (char *const *)argv, child_env);
	posix_spawn_file_actions_destroy(&fa);
	for (size_t i = 0; i < ei; i++) free(child_env[i]);
	free(child_env);

	close(in_pipe[0]);
	close(out_pipe[1]);
	close(err_pipe[1]);

	if (serr != 0) {
		close(in_pipe[1]);
		close(out_pipe[0]);
		close(err_pipe[0]);
		*stderr_out = strdup(strerror(serr));
		return -1;
	}

	int fds[3] = { in_pipe[1], out_pipe[0], err_pipe[0] };
	for (int i = 0; i < 3; i++) {
		int fl = fcntl(fds[i], F_GETFL, 0);
		if (fl >= 0) fcntl(fds[i], F_SETFL, fl | O_NONBLOCK);
	}
	if (!stdin_data || stdin_len == 0) {
		close(fds[0]);
		fds[0] = -1;
	}

	dbuf ob = {0}, eb = {0};
	size_t in_off = 0;
	int elapsed_ms = 0;

	while (fds[0] >= 0 || fds[1] >= 0 || fds[2] >= 0) {
		struct pollfd pfds[3];
		int idx_map[3];
		nfds_t nfds = 0;
		if (fds[0] >= 0) { pfds[nfds] = (struct pollfd){ fds[0], POLLOUT, 0 }; idx_map[nfds++] = 0; }
		if (fds[1] >= 0) { pfds[nfds] = (struct pollfd){ fds[1], POLLIN, 0 }; idx_map[nfds++] = 1; }
		if (fds[2] >= 0) { pfds[nfds] = (struct pollfd){ fds[2], POLLIN, 0 }; idx_map[nfds++] = 2; }
		if (nfds == 0) break;

		int pr = poll(pfds, nfds, 200);
		if (pr < 0) {
			if (errno == EINTR) continue;
			break;
		}
		if (pr == 0) {
			elapsed_ms += 200;
			if (elapsed_ms >= SSH_TIMEOUT_MS) {
				kill(pid, SIGKILL);
				break;
			}
			continue;
		}

		for (nfds_t i = 0; i < nfds; i++) {
			int k = idx_map[i];
			short rev = pfds[i].revents;
			if (!rev) continue;
			if (k == 0) {
				if (rev & (POLLERR | POLLHUP | POLLNVAL)) {
					close(fds[0]);
					fds[0] = -1;
					continue;
				}
				ssize_t w = write(fds[0], stdin_data + in_off, stdin_len - in_off);
				if (w > 0) {
					in_off += (size_t)w;
					if (in_off >= stdin_len) { close(fds[0]); fds[0] = -1; }
				} else if (w < 0 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) {
					close(fds[0]);
					fds[0] = -1;
				}
			} else {
				dbuf *dst = (k == 1) ? &ob : &eb;
				char buf[4096];
				for (;;) {
					ssize_t r = read(fds[k], buf, sizeof buf);
					if (r > 0) {
						if (dst->len + (size_t)r < MAX_FILE_BYTES) {
							dbuf_reserve(dst, (size_t)r);
							memcpy(dst->buf + dst->len, buf, (size_t)r);
							dst->len += (size_t)r;
							dst->buf[dst->len] = '\0';
						}
					} else if (r == 0 || (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR)) {
						close(fds[k]);
						fds[k] = -1;
						break;
					} else {
						break;
					}
				}
			}
		}
	}

	for (int i = 0; i < 3; i++) if (fds[i] >= 0) close(fds[i]);

	int status = 0;
	waitpid(pid, &status, 0);
	*stdout_out = ob.buf ? ob.buf : strdup("");
	*stderr_out = eb.buf ? eb.buf : strdup("");
	if (WIFEXITED(status)) return WEXITSTATUS(status);
	return -1;
}

static void trim_trailing_ws(char *s) {
	if (!s) return;
	size_t n = strlen(s);
	while (n > 0 && isspace((unsigned char)s[n - 1])) s[--n] = '\0';
}

/* ---------- handoff position calibration ---------- */

typedef struct {
	double elapsed;
	char state[32];
} playback_position_t;

/* Read the local player's position. `sampled_at` gets the middle of the call,
 * which is when the position was actually true. */
static int read_local_position(playback_position_t *p, double *sampled_at) {
	memset(p, 0, sizeof *p);
	p->elapsed = -1.0;
	double t0 = now_seconds();
	request_t req = { "status", "{}" };
	char *data = NULL;
	if (exec_request(&req, 0, &data) != 0) {
		free(data);
		return 1;
	}
	json_num(data, "elapsed", &p->elapsed);
	json_str(data, "state", p->state, sizeof p->state);
	free(data);
	if (sampled_at) *sampled_at = (t0 + now_seconds()) / 2.0;
	return p->elapsed >= 0.0 ? 0 : 1;
}

/* Same, over SSH. A Remote RC Client has no status API, so callers skip it. */
static int read_remote_position(const rc_target_t *t, playback_position_t *p, double *sampled_at) {
	memset(p, 0, sizeof *p);
	p->elapsed = -1.0;
	double t0 = now_seconds();
	char *out = NULL, *err = NULL;
	int rc = run_ssh_command(t, "musicremote --json status", NULL, 0, &out, &err);
	free(err);
	if (rc == 0 && out) {
		json_num(out, "elapsed", &p->elapsed);
		json_str(out, "state", p->state, sizeof p->state);
	}
	free(out);
	if (sampled_at) *sampled_at = (t0 + now_seconds()) / 2.0;
	return (rc == 0 && p->elapsed >= 0.0) ? 0 : 1;
}

static void seek_local_to(double position) {
	char args[64];
	snprintf(args, sizeof args, "{\"position\":%.3f}", position);
	request_t req = { "seek", args };
	char *data = NULL;
	if (exec_request(&req, 0, &data) == 0) free(data);
}

static void seek_remote_to(const rc_target_t *t, double position) {
	char cmd[96];
	snprintf(cmd, sizeof cmd, "musicremote seek %.3f", position);
	char *out = NULL, *err = NULL;
	(void)run_ssh_command(t, cmd, NULL, 0, &out, &err);
	free(out);
	free(err);
}

static int run_rc_http_receive(const rc_target_t *t, const char *snapshot_json,
                               int force_play, char **err_out) {
	*err_out = NULL;
	char curl_bin[PATH_MAX];
	if (!find_bin("curl", curl_bin, sizeof curl_bin)) {
		*err_out = strdup("curl is not installed");
		return 1;
	}
	if (mkdir_p(dir_path) != 0) {
		*err_out = strdup("cannot create work directory");
		return 1;
	}

	char *b64 = b64url_encode((const unsigned char *)snapshot_json, strlen(snapshot_json));
	dbuf cmd = {0};
	dbuf_add(&cmd, "exec musicremote receive --json ");
	dbuf_add(&cmd, force_play ? "--play " : "--pause ");
	dbuf_add(&cmd, "--b64 ");
	dbuf_add(&cmd, b64);
	free(b64);

	dbuf body = {0};
	dbuf_add(&body, "{\"command\":");
	dbuf_add_escaped(&body, cmd.buf);
	dbuf_add(&body, "}");
	free(cmd.buf);

	char body_path[PATH_MAX], cfg_path[PATH_MAX], out_path[PATH_MAX], url[512];
	unsigned r = (unsigned)arc4random();
	snprintf(body_path, sizeof body_path, "%s/rc_body_%u.json", dir_path, r);
	snprintf(cfg_path, sizeof cfg_path, "%s/rc_cfg_%u.txt", dir_path, r);
	snprintf(out_path, sizeof out_path, "%s/rc_resp_%u.txt", dir_path, r);
	snprintf(url, sizeof url, "http://%s:%d/api/command", t->host, t->port > 0 ? t->port : 8080);

	int fd = open(body_path, O_WRONLY | O_CREAT | O_TRUNC, 0600);
	if (fd < 0 || write(fd, body.buf, body.len) != (ssize_t)body.len) {
		if (fd >= 0) close(fd);
		free(body.buf);
		unlink(body_path);
		*err_out = strdup("cannot write request payload");
		return 1;
	}
	close(fd);
	free(body.buf);

	dbuf cfg = {0};
	dbuf_add(&cfg, "header = \"Content-Type: application/json\"\n");
	if (t->token[0]) {
		dbuf_add(&cfg, "header = \"Authorization: Bearer ");
		for (const char *p = t->token; *p; p++) {
			if (*p == '"' || *p == '\\') dbuf_addc(&cfg, '\\');
			dbuf_addc(&cfg, *p);
		}
		dbuf_add(&cfg, "\"\n");
	}
	fd = open(cfg_path, O_WRONLY | O_CREAT | O_TRUNC, 0600);
	if (fd < 0 || write(fd, cfg.buf, cfg.len) != (ssize_t)cfg.len) {
		if (fd >= 0) close(fd);
		free(cfg.buf);
		unlink(body_path);
		unlink(cfg_path);
		*err_out = strdup("cannot write curl config");
		return 1;
	}
	close(fd);
	free(cfg.buf);

	char *argv[] = {
		curl_bin, (char *)"-sS", (char *)"--max-time", (char *)"6",
		(char *)"-w", (char *)"%{http_code}",
		(char *)"-K", cfg_path,
		(char *)"--data-binary", NULL,
		(char *)"-o", out_path,
		url, NULL
	};
	char at_body[PATH_MAX + 2];
	snprintf(at_body, sizeof at_body, "@%s", body_path);
	argv[9] = at_body;

	int out_pipe[2] = {-1, -1}, err_pipe[2] = {-1, -1};
	if (pipe(out_pipe) != 0 || pipe(err_pipe) != 0) {
		unlink(body_path);
		unlink(cfg_path);
		*err_out = strdup("pipe failed");
		return 1;
	}
	posix_spawn_file_actions_t fa;
	posix_spawn_file_actions_init(&fa);
	posix_spawn_file_actions_adddup2(&fa, out_pipe[1], STDOUT_FILENO);
	posix_spawn_file_actions_adddup2(&fa, err_pipe[1], STDERR_FILENO);
	posix_spawn_file_actions_addclose(&fa, out_pipe[0]);
	posix_spawn_file_actions_addclose(&fa, out_pipe[1]);
	posix_spawn_file_actions_addclose(&fa, err_pipe[0]);
	posix_spawn_file_actions_addclose(&fa, err_pipe[1]);

	pid_t pid = 0;
	int serr = posix_spawn(&pid, curl_bin, &fa, NULL, argv, environ);
	posix_spawn_file_actions_destroy(&fa);
	close(out_pipe[1]);
	close(err_pipe[1]);

	char code_buf[32] = "", curl_err[512] = "";
	if (serr == 0) {
		ssize_t rn = read(out_pipe[0], code_buf, sizeof code_buf - 1);
		if (rn > 0) code_buf[rn] = '\0';
		rn = read(err_pipe[0], curl_err, sizeof curl_err - 1);
		if (rn > 0) curl_err[rn] = '\0';
		int st = 0;
		waitpid(pid, &st, 0);
	}
	close(out_pipe[0]);
	close(err_pipe[0]);

	char *resp_body = read_text_file(out_path);
	unlink(body_path);
	unlink(cfg_path);
	unlink(out_path);

	long http_code = strtol(code_buf, NULL, 10);
	if (serr != 0 || http_code == 0) {
		trim_trailing_ws(curl_err);
		char msg[768];
		snprintf(msg, sizeof msg, "could not reach %s (%s)", t->name,
		         curl_err[0] ? curl_err : "check Web UI is enabled");
		*err_out = strdup(msg);
		free(resp_body);
		return 1;
	}
	if (http_code == 403) {
		char msg[512];
		if (resp_body && strstr(resp_body, "disabled")) {
			snprintf(msg, sizeof msg, "RemoteCompanion Web UI is disabled on %s", t->name);
		} else {
			snprintf(msg, sizeof msg,
			         "Remote RC client \"%s\" requires its Web UI API token (or add it under SSH Hosts)",
			         t->name);
		}
		*err_out = strdup(msg);
		free(resp_body);
		return 1;
	}
	if (http_code < 200 || http_code >= 300) {
		char msg[512];
		snprintf(msg, sizeof msg, "%s returned HTTP %ld", t->name, http_code);
		*err_out = strdup(msg);
		free(resp_body);
		return 1;
	}
	free(resp_body);
	return 0;
}

static int resolve_local_track(sqlite3 *h, const char *title, const char *artist,
                               const char *album, long long *out_store,
                               sqlite3_int64 *out_pid) {
	*out_store = 0;
	*out_pid = 0;
	if (!h || !title || !*title) return 0;
	ensure_schema(h);
	const char *tcol = sch.item_title ? "i.title" : "e.title";
	const char *tj = sch.item_title ? "" : " LEFT JOIN item_extra e ON e.item_pid = i.item_pid";
	const char *acol = sch.item_artist ? "ia.item_artist" : sch.person_name ? "p.name" : "''";
	const char *aj = sch.item_artist ? " LEFT JOIN item_artist ia ON ia.item_artist_pid = i.item_artist_pid"
	                                 : sch.person_name ? " LEFT JOIN person p ON p.person_pid = i.item_artist_pid" : "";
	char sql[MAX_SQL];
	snprintf(sql, sizeof sql,
	         "SELECT i.item_pid,"
	         " coalesce(nullif(s.subscription_store_item_id,0), s.asset_store_item_id, 0),"
	         " coalesce(nullif(%s,''), aa.album_artist, ''),"
	         " coalesce(a.album, '')"
	         " FROM item i%s%s"
	         " LEFT JOIN item_store s ON s.item_pid = i.item_pid"
	         " LEFT JOIN album a ON a.album_pid = i.album_pid"
	         " LEFT JOIN album_artist aa ON aa.album_artist_pid = i.album_artist_pid"
	         " WHERE i.media_type = 8 AND %s = ?1 COLLATE NOCASE"
	         " LIMIT 32",
	         acol, tj, aj, tcol);

	sqlite3_stmt *st = prepare(h, sql);
	sqlite3_bind_text(st, 1, title, -1, SQLITE_TRANSIENT);
	int best_score = -1;
	while (sqlite3_step(st) == SQLITE_ROW) {
		sqlite3_int64 pid = sqlite3_column_int64(st, 0);
		long long sid = (long long)sqlite3_column_int64(st, 1);
		const char *ra = (const char *)sqlite3_column_text(st, 2);
		const char *ral = (const char *)sqlite3_column_text(st, 3);
		int score = 0;
		if (artist && *artist && ra && ieq(ra, artist)) score += 2;
		else if (artist && *artist && ra && icontains(ra, artist)) score += 1;
		if (album && *album && ral && ieq(ral, album)) score += 2;
		if (sid > 0) score += 1;
		if (score > best_score) {
			best_score = score;
			*out_pid = pid;
			*out_store = sid;
		}
	}
	sqlite3_finalize(st);
	return best_score >= 0;
}

/* A copy of a handoff snapshot whose "elapsed" is shifted by sync seconds, so
 * the receiving device starts where the sending one actually is by the time it
 * plays. Clamped to the track. NULL for a radio snapshot (no elapsed) or a bad
 * value; callers then send the snapshot unchanged. */
static char *json_adjust_elapsed(const char *snap, double sync_adjust) {
	const char *value = json_value(snap, "elapsed");
	if (!value) return NULL;
	char *num_end = NULL;
	double elapsed = strtod(value, &num_end);
	if (num_end == value || !isfinite(elapsed)) return NULL;
	const char *value_end = skip_value(value);
	if (!value_end) return NULL;

	double adjusted = elapsed + sync_adjust;
	if (adjusted < 0.0) adjusted = 0.0;
	double duration = 0.0;
	if (json_num(snap, "duration", &duration) && isfinite(duration) && duration > 1.0) {
		double latest = duration - 0.5;
		if (adjusted > latest) adjusted = latest;
	}

	size_t prefix = (size_t)(value - snap);
	size_t cap = prefix + strlen(value_end) + 64;
	char *out = malloc(cap);
	if (!out) oom();
	int n = snprintf(out, cap, "%.*s%.3f%s", (int)prefix, snap, adjusted, value_end);
	if (n < 0 || (size_t)n >= cap) {
		free(out);
		return NULL;
	}
	return out;
}

static int apply_handoff_payload(const char *snap, int force_play, int as_json, char **resp_out) {
	*resp_out = NULL;
	char state[32] = "", shuffle[32] = "off", repeat[32] = "none";
	char title[256] = "", artist[256] = "", album[256] = "", top_store[24] = "";
	char station_id[128] = "", station_numeric[32] = "", station_hash[128] = "", station_name[256] = "";
	double elapsed = 0.0, qidx_d = -1.0;

	json_str(snap, "state", state, sizeof state);
	json_str(snap, "shuffle", shuffle, sizeof shuffle);
	json_str(snap, "repeat", repeat, sizeof repeat);
	json_str(snap, "title", title, sizeof title);
	json_str(snap, "artist", artist, sizeof artist);
	json_str(snap, "album", album, sizeof album);
	json_str(snap, "storeID", top_store, sizeof top_store);
	json_str(snap, "stationID", station_id, sizeof station_id);
	json_str(snap, "stationNumericID", station_numeric, sizeof station_numeric);
	json_str(snap, "stationHash", station_hash, sizeof station_hash);
	json_str(snap, "stationName", station_name, sizeof station_name);
	json_num(snap, "elapsed", &elapsed);
	json_num(snap, "queueIndex", &qidx_d);
	if (elapsed < 0.0 || !isfinite(elapsed)) elapsed = 0.0;

	int should_play = 1;
	if (force_play >= 0) {
		should_play = force_play;
	} else {
		int explicit_play = 0;
		if (json_bool(snap, "play", &explicit_play)) should_play = explicit_play;
		else should_play = !strcmp(state, "playing") ? 1 : 0;
	}

	if (station_id[0] || station_numeric[0]) {
		dbuf args = {0};
		dbuf_add(&args, "{");
		if (station_id[0]) {
			dbuf_add(&args, "\"stationID\":");
			dbuf_add_escaped(&args, station_id);
			dbuf_add(&args, ",");
		}
		if (station_numeric[0]) {
			dbuf_add(&args, "\"stationNumericID\":");
			dbuf_add_escaped(&args, station_numeric);
			dbuf_add(&args, ",");
		}
		if (station_hash[0]) {
			dbuf_add(&args, "\"stationHash\":");
			dbuf_add_escaped(&args, station_hash);
			dbuf_add(&args, ",");
		}
		if (station_name[0]) {
			dbuf_add(&args, "\"stationName\":");
			dbuf_add_escaped(&args, station_name);
			dbuf_add(&args, ",");
		}
		dbuf_addf(&args, "\"play\":%s}", should_play ? "true" : "false");

		request_t req = { "handoff", args.buf };
		int rc = exec_request(&req, as_json, resp_out);
		free(args.buf);
		return rc;
	}

	int qidx = (qidx_d >= 0.0) ? (int)qidx_d : -1;
	long long store_ids_arr[MAX_STORE_IDS];
	int n_store = 0, start_store_pos = -1;
	sqlite3_int64 pid_arr[MAX_STORE_IDS];
	int n_pid = 0, start_pid_pos = -1;
	sqlite3 *local_db = NULL;

	const char *queue = json_value(snap, "queue");
	if (queue && *queue == '[') {
		const char *p = queue + 1;
		int idx = 0;
		for (;;) {
			p = skip_ws(p);
			if (*p == ',') { p++; continue; }
			if (*p != '{') break;
			const char *end = skip_value(p);
			if (!end) break;

			char qsid[24] = "", qt[256] = "", qa[256] = "", qal[256] = "";
			json_str(p, "storeID", qsid, sizeof qsid);
			long long sid = qsid[0] ? strtoll(qsid, NULL, 10) : 0;
			sqlite3_int64 pid = 0;

			if (sid <= 0) {
				json_str(p, "title", qt, sizeof qt);
				json_str(p, "artist", qa, sizeof qa);
				json_str(p, "album", qal, sizeof qal);
				if (qt[0]) {
					if (!local_db) local_db = open_db();
					resolve_local_track(local_db, qt, qa, qal, &sid, &pid);
				}
			}

			if (sid > 0 && n_store < MAX_STORE_IDS) {
				if (idx == qidx) start_store_pos = n_store;
				store_ids_arr[n_store++] = sid;
			} else if (pid != 0 && n_pid < MAX_STORE_IDS) {
				if (idx == qidx) start_pid_pos = n_pid;
				pid_arr[n_pid++] = pid;
			}
			idx++;
			p = end;
		}
	}

	long long top_sid = top_store[0] ? strtoll(top_store, NULL, 10) : 0;
	if (n_store == 0 && n_pid == 0) {
		sqlite3_int64 pid = 0;
		if (top_sid <= 0 && title[0]) {
			if (!local_db) local_db = open_db();
			resolve_local_track(local_db, title, artist, album, &top_sid, &pid);
		}
		if (top_sid > 0) {
			store_ids_arr[0] = top_sid;
			n_store = 1;
			start_store_pos = 0;
		} else if (pid != 0) {
			pid_arr[0] = pid;
			n_pid = 1;
			start_pid_pos = 0;
		}
	}
	if (local_db) close_db(local_db);

	if (n_store == 0 && n_pid == 0) {
		local_fail("that song is not playable on this device");
	}

	dbuf args = {0};
	dbuf_add(&args, "{");
	if (n_store > 0) {
		int slice_from = 0;
		if (start_store_pos < 0 && top_sid > 0) {
			start_store_pos = index_of_id(store_ids_arr, n_store, top_sid);
		}
		if (start_store_pos < 0) start_store_pos = 0;
		long long start_id = store_ids_arr[start_store_pos];
		/* startItemID matches the first occurrence; slice if the same track appeared earlier. */
		for (int i = 0; i < start_store_pos; i++) {
			if (store_ids_arr[i] == start_id) { slice_from = start_store_pos; break; }
		}
		dbuf_add(&args, "\"ids\":[");
		for (int i = slice_from; i < n_store; i++) {
			dbuf_addf(&args, "%s\"%lld\"", i > slice_from ? "," : "", store_ids_arr[i]);
		}
		dbuf_addf(&args, "],\"start\":\"%lld\",", start_id);
	} else {
		if (start_pid_pos < 0) start_pid_pos = 0;
		char pbuf[24];
		dbuf_add(&args, "\"pids\":[");
		for (int i = 0; i < n_pid; i++) {
			pid_string(pid_arr[i], pbuf, sizeof pbuf);
			dbuf_addf(&args, "%s\"%s\"", i ? "," : "", pbuf);
		}
		pid_string(pid_arr[start_pid_pos], pbuf, sizeof pbuf);
		dbuf_addf(&args, "],\"start\":\"%s\",", pbuf);
	}
	dbuf_addf(&args, "\"elapsed\":%.3f,\"play\":%s,\"shuffle\":",
	          elapsed, should_play ? "true" : "false");
	dbuf_add_escaped(&args, shuffle[0] ? shuffle : "off");
	dbuf_add(&args, ",\"repeat\":");
	dbuf_add_escaped(&args, repeat[0] ? repeat : "none");
	dbuf_add(&args, "}");

	request_t req = { "handoff", args.buf };
	int rc = exec_request(&req, as_json, resp_out);
	free(args.buf);
	return rc;
}

static int cmd_snapshot(int as_json) {
	request_t req = { "snapshot", "{}" };
	char *data = NULL;
	int rc = exec_request(&req, as_json, &data);
	if (rc != 0) return rc;
	if (as_json) {
		printf("%s\n", data);
	} else {
		print_status(data);
	}
	free(data);
	return 0;
}

static int cmd_receive(int ac, char **av, int as_json) {
	int force_play = -1;
	const char *b64_arg = NULL, *raw_arg = NULL;
	for (int i = 1; i < ac; i++) {
		if (!strcmp(av[i], "--play")) force_play = 1;
		else if (!strcmp(av[i], "--pause")) force_play = 0;
		else if (!strcmp(av[i], "--match")) force_play = -1;
		else if (!strcmp(av[i], "--b64")) {
			if (++i >= ac) return usage_error("--b64 needs a payload");
			b64_arg = av[i];
		} else if (!strcmp(av[i], "--data")) {
			if (++i >= ac) return usage_error("--data needs JSON");
			raw_arg = av[i];
		} else {
			return usage_error("receive takes --play, --pause, --match, --b64 or --data");
		}
	}

	char *owned = NULL;
	const char *snap = NULL;
	if (b64_arg) {
		owned = b64_decode(b64_arg, NULL);
		if (!owned) local_fail("invalid base64 handoff payload");
		snap = owned;
	} else if (raw_arg) {
		snap = raw_arg;
	} else {
		owned = read_stdin_all(MAX_FILE_BYTES);
		snap = owned;
	}

	const char *ws = skip_ws(snap);
	if (*ws != '{') {
		free(owned);
		local_fail("handoff payload is not a JSON object");
	}

	char *resp = NULL;
	int rc = apply_handoff_payload(ws, force_play, as_json, &resp);
	free(owned);
	if (rc != 0) return rc;
	if (as_json) printf("%s\n", resp);
	else print_status(resp);
	free(resp);
	return 0;
}

static char *inject_play_flag(const char *snap, int should_play) {
	const char *p = skip_ws(snap);
	if (*p != '{') return strdup(snap);
	dbuf d = {0};
	dbuf_addf(&d, "{\"play\":%s,", should_play ? "true" : "false");
	dbuf_add(&d, p + 1);
	return d.buf;
}

typedef struct {
	int valid;
	double total;
	double waited;
	double behind;
	double residual;
} handoff_timing_t;

static void print_transfer_result(const char *verb, const char *peer, const char *title,
                                  const char *artist, int played, int paused_peer, int as_json,
                                  const handoff_timing_t *timing) {
	if (as_json) {
		dbuf d = {0};
		dbuf_add(&d, "{\"ok\":true,\"target\":");
		dbuf_add_escaped(&d, peer);
		dbuf_add(&d, ",\"title\":");
		dbuf_add_escaped(&d, title);
		dbuf_add(&d, ",\"artist\":");
		dbuf_add_escaped(&d, artist);
		dbuf_addf(&d, ",\"played\":%s,\"pausedSource\":%s",
		          played ? "true" : "false", paused_peer ? "true" : "false");
		if (timing && timing->valid) {
			dbuf_addf(&d, ",\"timings\":{\"total\":%.2f,\"waited\":%.2f,\"behind\":%.2f,\"residual\":%.2f}",
			          timing->total, timing->waited, timing->behind, timing->residual);
		}
		dbuf_add(&d, "}");
		printf("%s\n", d.buf);
		free(d.buf);
		return;
	}
	printf("%s %s", verb, peer);
	if (title && *title) printf(" — %s", title);
	if (!played) printf(" (paused)");
	putchar('\n');
}

/* Line the receiving side up with the sending side once it is playing. The
 * source keeps running during the sample, so the remote position is compared
 * against where the source was at the moment that sample was taken. Returns
 * how far behind the target was, in seconds. */
static double align_remote_target(const rc_target_t *dst) {
	playback_position_t src, tgt;
	double t_src = 0.0, t_tgt = 0.0;
	if (read_local_position(&src, &t_src) != 0) return 0.0;
	if (read_remote_position(dst, &tgt, &t_tgt) != 0) return 0.0;
	double source_then = src.elapsed + (t_tgt - t_src);
	double behind = source_then - tgt.elapsed;
	if (fabs(behind) > 0.12) seek_remote_to(dst, source_then);
	return behind;
}

/* After the source is paused its position is frozen. If the target ended up
 * behind it, seek forward; a target that is already ahead keeps playing rather
 * than being rewound. Returns the missing seconds (negative means ahead). */
static double refine_remote_target(const rc_target_t *dst) {
	playback_position_t src, tgt;
	if (read_local_position(&src, NULL) != 0) return 0.0;
	if (read_remote_position(dst, &tgt, NULL) != 0) return 0.0;
	double missing = src.elapsed - tgt.elapsed;
	if (missing > 0.12) seek_remote_to(dst, src.elapsed);
	return missing;
}

static double align_local_target_from(const rc_target_t *source) {
	playback_position_t src, tgt;
	double t_src = 0.0, t_tgt = 0.0;
	if (read_remote_position(source, &src, &t_src) != 0) return 0.0;
	if (read_local_position(&tgt, &t_tgt) != 0) return 0.0;
	double source_then = src.elapsed + (t_tgt - t_src);
	double behind = source_then - tgt.elapsed;
	if (fabs(behind) > 0.12) seek_local_to(source_then);
	return behind;
}

static double refine_local_target_from(const rc_target_t *source) {
	playback_position_t src, tgt;
	if (read_remote_position(source, &src, NULL) != 0) return 0.0;
	if (read_local_position(&tgt, NULL) != 0) return 0.0;
	double missing = src.elapsed - tgt.elapsed;
	if (missing > 0.12) seek_local_to(src.elapsed);
	return missing;
}

static int cmd_pull(int ac, char **av, int as_json) {
	addon_prefs_t prefs;
	read_addon_prefs(&prefs);
	char target_buf[256] = "";
	double overlap = prefs.overlap;
	double sync_adjust = prefs.sync;
	int force_play = -1;

	for (int i = 1; i < ac; i++) {
		if (!strcmp(av[i], "--from") || !strcmp(av[i], "--to")) {
			if (++i >= ac) return usage_error("--from needs a device name or host");
			snprintf(target_buf, sizeof target_buf, "%s", av[i]);
		} else if (!strcmp(av[i], "--overlap")) {
			if (++i >= ac) return usage_error("--overlap needs seconds");
			char *end = NULL;
			double v = strtod(av[i], &end);
			if (end == av[i] || *end || !isfinite(v) || v < 0.0 || v > 5.0)
				return usage_error("--overlap must be between 0 and 5");
			overlap = v;
		} else if (!strcmp(av[i], "--sync")) {
			if (++i >= ac) return usage_error("--sync needs seconds");
			char *end = NULL;
			double v = strtod(av[i], &end);
			if (end == av[i] || *end || !isfinite(v) || v < -5.0 || v > 5.0)
				return usage_error("--sync must be between -5 and 5");
			sync_adjust = v;
		} else if (!strcmp(av[i], "--play")) {
			force_play = 1;
		} else if (!strcmp(av[i], "--pause")) {
			force_play = 0;
		} else if (av[i][0] == '-' && av[i][1] == '-') {
			return usage_error("unknown flag for pull");
		} else if (query_add(target_buf, sizeof target_buf, av[i]) != 0) {
			return usage_error("target name is too long");
		}
	}

	rc_target_t src;
	resolve_target(target_buf[0] ? target_buf : NULL, &prefs, 1, &src);

	char *snap = NULL, *serr = NULL;
	int ssh_rc = run_ssh_command(&src, "musicremote snapshot --json", NULL, 0, &snap, &serr);
	if (ssh_rc != 0) {
		trim_trailing_ws(serr);
		trim_trailing_ws(snap);
		const char *why = (serr && *serr) ? serr : (snap && *snap) ? snap : "SSH command failed";
		char msg[768];
		snprintf(msg, sizeof msg, "%s: %s", src.name, why);
		free(snap);
		free(serr);
		local_fail("%s", msg);
	}
	free(serr);

	char state[32] = "", title[256] = "", artist[256] = "", station[256] = "";
	json_str(snap, "state", state, sizeof state);
	json_str(snap, "title", title, sizeof title);
	json_str(snap, "artist", artist, sizeof artist);
	json_str(snap, "stationName", station, sizeof station);
	int was_playing = !strcmp(state, "playing");
	int target_play = force_play >= 0 ? force_play : (was_playing || prefs.always_play);

	/* Start the target ahead of the snapshot when it will play, so playback
	 * lands where the source actually is by the time it is heard. */
	if (target_play && fabs(sync_adjust) > 0.001) {
		char *adjusted = json_adjust_elapsed(snap, sync_adjust);
		if (adjusted) {
			free(snap);
			snap = adjusted;
		}
	}

	double cmd_start = now_seconds();
	handoff_timing_t timing = {0};
	char *resp = NULL;
	int lrc = apply_handoff_payload(snap, target_play, as_json, &resp);
	free(snap);
	if (lrc != 0) return lrc;
	free(resp);

	if (was_playing && target_play) {
		/* This device is the receiving one: do not stop the source until it
		 * is actually playing, however long Music took to start. */
		double wait_start = now_seconds();
		if (wait_for_state("playing", HANDOFF_WAIT_S) != 0) {
			fputs("warning: target did not report playing; pausing the source anyway\n", stderr);
		}
		timing.waited = now_seconds() - wait_start;
		if (overlap > 0.0) usleep((useconds_t)(overlap * 1000000.0));
		timing.behind = align_local_target_from(&src);
		timing.valid = 1;
	}
	if (was_playing) {
		char *pout = NULL, *perr = NULL;
		(void)run_ssh_command(&src, "musicremote pause", NULL, 0, &pout, &perr);
		free(pout);
		free(perr);
	}
	if (timing.valid) {
		/* The source is frozen now; close any gap the pause left behind. */
		timing.residual = refine_local_target_from(&src);
		timing.total = now_seconds() - cmd_start;
	}

	const char *label = title[0] ? title : station;
	print_transfer_result("Pulled from", src.name, label, artist, target_play, was_playing, as_json, &timing);
	return 0;
}

static int cmd_transfer(int ac, char **av, int as_json) {
	addon_prefs_t prefs;
	read_addon_prefs(&prefs);
	char target_buf[256] = "";
	double overlap = prefs.overlap;
	double sync_adjust = prefs.sync;
	int force_play = -1;

	for (int i = 1; i < ac; i++) {
		if (!strcmp(av[i], "--from")) {
			/* Delegate transfer --from <source> cleanly to pull. */
			return cmd_pull(ac, av, as_json);
		} else if (!strcmp(av[i], "--to")) {
			if (++i >= ac) return usage_error("--to needs a device name or host");
			snprintf(target_buf, sizeof target_buf, "%s", av[i]);
		} else if (!strcmp(av[i], "--overlap")) {
			if (++i >= ac) return usage_error("--overlap needs seconds");
			char *end = NULL;
			double v = strtod(av[i], &end);
			if (end == av[i] || *end || !isfinite(v) || v < 0.0 || v > 5.0)
				return usage_error("--overlap must be between 0 and 5");
			overlap = v;
		} else if (!strcmp(av[i], "--sync")) {
			if (++i >= ac) return usage_error("--sync needs seconds");
			char *end = NULL;
			double v = strtod(av[i], &end);
			if (end == av[i] || *end || !isfinite(v) || v < -5.0 || v > 5.0)
				return usage_error("--sync must be between -5 and 5");
			sync_adjust = v;
		} else if (!strcmp(av[i], "--play")) {
			force_play = 1;
		} else if (!strcmp(av[i], "--pause")) {
			force_play = 0;
		} else if (av[i][0] == '-' && av[i][1] == '-') {
			return usage_error("expected --to, --from, --overlap, --sync, --play or --pause");
		} else if (query_add(target_buf, sizeof target_buf, av[i]) != 0) {
			return usage_error("target name is too long");
		}
	}

	rc_target_t dst;
	resolve_target(target_buf[0] ? target_buf : NULL, &prefs, 0, &dst);

	request_t sreq = { "snapshot", "{}" };
	char *snap = NULL;
	int rc = exec_request(&sreq, as_json, &snap);
	if (rc != 0) return rc;

	char state[32] = "", title[256] = "", artist[256] = "", station[256] = "";
	json_str(snap, "state", state, sizeof state);
	json_str(snap, "title", title, sizeof title);
	json_str(snap, "artist", artist, sizeof artist);
	json_str(snap, "stationName", station, sizeof station);
	int was_playing = !strcmp(state, "playing");
	int target_play = force_play >= 0 ? force_play : (was_playing || prefs.always_play);

	double cmd_start = now_seconds();
	handoff_timing_t timing = {0};
	char *payload = inject_play_flag(snap, target_play);
	free(snap);
	/* Applied here as well as in pull: the payload travels to the target, so
	 * the position has to be shifted before it is sent. */
	if (target_play && fabs(sync_adjust) > 0.001) {
		char *adjusted = json_adjust_elapsed(payload, sync_adjust);
		if (adjusted) {
			free(payload);
			payload = adjusted;
		}
	}

	if (dst.kind == TGT_SSH) {
		char *rout = NULL, *rerr = NULL;
		/* One ssh round trip: apply the handoff, then have the target wait for
		 * its own player to report playing before the source is paused. A wait
		 * timeout must not turn a successful handoff into a failure. */
		char rcmd[256];
		if (!target_play) {
			snprintf(rcmd, sizeof rcmd, "musicremote receive --json --pause");
		} else if (was_playing) {
			snprintf(rcmd, sizeof rcmd,
			         "musicremote receive --json --play && { musicremote wait playing --timeout %.0f >/dev/null 2>&1 || true; }",
			         HANDOFF_WAIT_S);
		} else {
			snprintf(rcmd, sizeof rcmd, "musicremote receive --json --play");
		}
		double wait_start = now_seconds();
		int ssh_rc = run_ssh_command(&dst, rcmd, payload, strlen(payload), &rout, &rerr);
		timing.waited = now_seconds() - wait_start;
		free(payload);
		if (ssh_rc != 0) {
			trim_trailing_ws(rerr);
			trim_trailing_ws(rout);
			const char *why = (rerr && *rerr) ? rerr : (rout && *rout) ? rout : "transfer failed on target";
			char msg[768];
			snprintf(msg, sizeof msg, "%s: %s", dst.name, why);
			free(rout);
			free(rerr);
			local_fail("%s", msg);
		}
		free(rout);
		free(rerr);
		if (was_playing && target_play) {
			if (overlap > 0.0) usleep((useconds_t)(overlap * 1000000.0));
			timing.behind = align_remote_target(&dst);
			timing.valid = 1;
		}
	} else {
		char *herr = NULL;
		int hrc = run_rc_http_receive(&dst, payload, target_play, &herr);
		free(payload);
		if (hrc != 0) {
			char msg[768];
			snprintf(msg, sizeof msg, "%s", herr ? herr : "Remote RC request failed");
			free(herr);
			local_fail("%s", msg);
		}
		/* /api/command returns on accept and a Remote RC Client cannot report
		 * playback state, so this path has no better signal than a timed wait.
		 * SSH targets wait for the player itself instead. */
		if (was_playing && target_play) {
			double wait_s = RC_START_WAIT_S + overlap;
			if (wait_s > 0.0) usleep((useconds_t)(wait_s * 1000000.0));
		}
	}

	if (was_playing) {
		request_t preq = { "pause", "{}" };
		char *pdata = NULL;
		if (exec_request(&preq, 0, &pdata) == 0) free(pdata);
	}
	if (timing.valid) {
		/* The source is frozen now; close any gap the pause left behind. */
		timing.residual = refine_remote_target(&dst);
		timing.total = now_seconds() - cmd_start;
	}

	const char *label = title[0] ? title : station;
	print_transfer_result("Sent to", dst.name, label, artist, target_play, was_playing, as_json, &timing);
	return 0;
}

/* ---------- genre, playlist, freshness & discovery ---------- */

typedef struct {
	char id[24];
	char name[96];
	int parent_idx;
	int depth;
} genre_node_t;

typedef struct {
	long long ids[MAX_RECENT_IDS];
	int n_ids;
	char subs[MAX_RECENT_SUBS][24];
	int n_subs;
} recent_picks_t;

typedef struct {
	long long id;
	char artist[128];
	char title[128];
	int play_count;
	double date_played;
	int skip_count;
	int liked;
	int is_owned;
	int is_recent;
} track_pick_t;

typedef struct {
	track_pick_t *v;
	int n, cap;
} track_pool_t;

static void pool_free(track_pool_t *p) {
	free(p->v);
	p->v = NULL;
	p->n = 0;
	p->cap = 0;
}

static int pool_has_id(const track_pool_t *p, long long id) {
	for (int i = 0; i < p->n; i++)
		if (p->v[i].id == id) return 1;
	return 0;
}

static void pool_add(track_pool_t *p, const track_pick_t *t) {
	if (t->id <= 0 || pool_has_id(p, t->id)) return;
	if (p->n >= p->cap) {
		int ncap = p->cap ? p->cap * 2 : 64;
		track_pick_t *nv = realloc(p->v, (size_t)ncap * sizeof(*nv));
		if (!nv) oom();
		p->v = nv;
		p->cap = ncap;
	}
	p->v[p->n++] = *t;
}

static void shuffle_picks(track_pick_t *arr, int n) {
	for (int i = n - 1; i > 0; i--) {
		int j = (int)arc4random_uniform((uint32_t)(i + 1));
		track_pick_t tmp = arr[i];
		arr[i] = arr[j];
		arr[j] = tmp;
	}
}

static void shuffle_ids(long long *arr, int n) {
	for (int i = n - 1; i > 0; i--) {
		int j = (int)arc4random_uniform((uint32_t)(i + 1));
		long long tmp = arr[i];
		arr[i] = arr[j];
		arr[j] = tmp;
	}
}

static int cmp_ll(const void *a, const void *b) {
	long long x = *(const long long *)a, y = *(const long long *)b;
	return (x > y) - (x < y);
}

static int has_id_sorted(const long long *arr, int n, long long id) {
	return n > 0 && bsearch(&id, arr, (size_t)n, sizeof(long long), cmp_ll) != NULL;
}

static int load_owned_store_ids(sqlite3 *h, long long **out) {
	*out = NULL;
	sqlite3_stmt *st = prepare(h,
		"SELECT coalesce(nullif(s.subscription_store_item_id,0), s.asset_store_item_id)"
		" FROM item i JOIN item_store s ON s.item_pid = i.item_pid"
		" WHERE i.media_type = 8");
	int n = 0, cap = 0, rc;
	long long *arr = NULL;
	while ((rc = sqlite3_step(st)) == SQLITE_ROW) {
		long long id = (long long)sqlite3_column_int64(st, 0);
		if (id <= 0) continue;
		if (n >= cap) {
			int ncap = cap ? cap * 2 : 256;
			long long *na = realloc(arr, (size_t)ncap * sizeof(long long));
			if (!na) oom();
			arr = na;
			cap = ncap;
		}
		arr[n++] = id;
	}
	sqlite3_finalize(st);
	if (n > 1) qsort(arr, (size_t)n, sizeof(long long), cmp_ll);
	*out = arr;
	return n;
}

/* Iterate "key": value pairs inside a JSON object; *cursor starts after '{'. */
static int json_obj_next(const char **cursor, char *key_out, size_t key_sz,
                         const char **val_out) {
	const char *p = skip_ws(*cursor);
	if (*p == ',') p = skip_ws(p + 1);
	if (*p != '"') return 0;
	const char *ke = skip_string(p);
	if (!ke) return 0;
	json_copy_string(p, key_out, key_sz);
	p = skip_ws(ke);
	if (*p != ':') return 0;
	p = skip_ws(p + 1);
	const char *ve = skip_value(p);
	if (!ve) return 0;
	*val_out = p;
	*cursor = ve;
	return 1;
}

static void recent_load(recent_picks_t *r) {
	memset(r, 0, sizeof *r);
	char *body = read_text_file(recent_path);
	if (!body) return;
	const char *ids = json_value(body, "ids");
	if (ids && *ids == '[') {
		const char *p = ids + 1;
		while (r->n_ids < MAX_RECENT_IDS) {
			p = skip_ws(p);
			if (*p == ',') { p++; continue; }
			if (*p != '"') break;
			char num[32] = "";
			json_copy_string(p, num, sizeof num);
			long long id = strtoll(num, NULL, 10);
			if (id > 0) r->ids[r->n_ids++] = id;
			const char *next = skip_string(p);
			if (!next) break;
			p = next;
		}
	}
	const char *subs = json_value(body, "subgenres");
	if (subs && *subs == '[') {
		const char *p = subs + 1;
		while (r->n_subs < MAX_RECENT_SUBS) {
			p = skip_ws(p);
			if (*p == ',') { p++; continue; }
			if (*p != '"') break;
			json_copy_string(p, r->subs[r->n_subs], sizeof r->subs[0]);
			if (r->subs[r->n_subs][0]) r->n_subs++;
			const char *next = skip_string(p);
			if (!next) break;
			p = next;
		}
	}
	free(body);
}

static int recent_has_id(const recent_picks_t *r, long long id) {
	for (int i = 0; i < r->n_ids; i++)
		if (r->ids[i] == id) return 1;
	return 0;
}

static int recent_has_sub(const recent_picks_t *r, const char *gid) {
	for (int i = 0; i < r->n_subs; i++)
		if (!strcmp(r->subs[i], gid)) return 1;
	return 0;
}

static void recent_add_ids(recent_picks_t *r, const long long *new_ids, int n_new) {
	long long merged[MAX_RECENT_IDS];
	int m = 0;
	for (int i = 0; i < n_new && m < MAX_RECENT_IDS; i++) {
		if (new_ids[i] <= 0) continue;
		int dup = 0;
		for (int j = 0; j < m; j++) if (merged[j] == new_ids[i]) { dup = 1; break; }
		if (!dup) merged[m++] = new_ids[i];
	}
	for (int i = 0; i < r->n_ids && m < MAX_RECENT_IDS; i++) {
		int dup = 0;
		for (int j = 0; j < m; j++) if (merged[j] == r->ids[i]) { dup = 1; break; }
		if (!dup) merged[m++] = r->ids[i];
	}
	memcpy(r->ids, merged, (size_t)m * sizeof(long long));
	r->n_ids = m;
}

static void recent_add_sub(recent_picks_t *r, const char *gid) {
	if (!gid || !*gid) return;
	char merged[MAX_RECENT_SUBS][24];
	int m = 0;
	snprintf(merged[m++], sizeof merged[0], "%s", gid);
	for (int i = 0; i < r->n_subs && m < MAX_RECENT_SUBS; i++) {
		if (!strcmp(r->subs[i], gid)) continue;
		snprintf(merged[m++], sizeof merged[0], "%s", r->subs[i]);
	}
	memcpy(r->subs, merged, sizeof merged);
	r->n_subs = m;
}

static void recent_save(const recent_picks_t *r) {
	if (mkdir_p(dir_path) != 0) return;
	dbuf d = {0};
	dbuf_add(&d, "{\"ids\":[");
	for (int i = 0; i < r->n_ids; i++)
		dbuf_addf(&d, "%s\"%lld\"", i ? "," : "", r->ids[i]);
	dbuf_add(&d, "],\"subgenres\":[");
	for (int i = 0; i < r->n_subs; i++) {
		if (i) dbuf_addc(&d, ',');
		dbuf_add_escaped(&d, r->subs[i]);
	}
	dbuf_add(&d, "]}");
	char tmp[PATH_MAX];
	snprintf(tmp, sizeof tmp, "%s.tmp", recent_path);
	write_atomic(recent_path, tmp, d.buf, d.len);
	free(d.buf);
}

static int is_holiday_query(const char *q) {
	return icontains(q, "holiday") || icontains(q, "christmas") ||
	       icontains(q, "xmas") || icontains(q, "seasonal") ||
	       icontains(q, "carol") || icontains(q, "hanukkah") ||
	       icontains(q, "kwanzaa") || icontains(q, "noel");
}

static int is_holiday_text(const char *s) {
	return icontains(s, "holiday") || icontains(s, "christmas") ||
	       icontains(s, "xmas") || icontains(s, "jingle bell") ||
	       icontains(s, "santa claus") || icontains(s, "silent night");
}

static void parse_genre_map(const char *obj, genre_node_t *nodes, int *n_nodes,
                            int parent_idx, int depth) {
	if (!obj || *obj != '{' || depth > 8) return;
	const char *cur = obj + 1;
	char key[32];
	const char *val = NULL;
	while (json_obj_next(&cur, key, sizeof key, &val)) {
		if (*n_nodes >= MAX_GENRE_NODES) return;
		if (*val != '{') continue;
		genre_node_t *gn = &nodes[*n_nodes];
		memset(gn, 0, sizeof *gn);
		gn->parent_idx = parent_idx;
		gn->depth = depth;
		if (!json_str(val, "id", gn->id, sizeof gn->id) || !gn->id[0])
			snprintf(gn->id, sizeof gn->id, "%s", key);
		if (!json_str(val, "name", gn->name, sizeof gn->name) || !gn->name[0]) continue;
		int my_idx = (*n_nodes)++;
		const char *subs = json_value(val, "subgenres");
		if (subs && *subs == '{')
			parse_genre_map(subs, nodes, n_nodes, my_idx, depth + 1);
	}
}

static int genre_tree_parse_file(const char *path, genre_node_t *nodes, int max_nodes) {
	(void)max_nodes;
	char *body = read_text_file(path);
	if (!body) return 0;
	int n = 0;
	if (*skip_ws(body) == '{')
		parse_genre_map(body, nodes, &n, -1, 0);
	free(body);
	return n;
}

static int genre_tree_load(genre_node_t *nodes, int max_nodes, int allow_fetch,
                           int *did_fetch) {
	if (did_fetch) *did_fetch = 0;
	struct stat st;
	int have_file = (stat(genres_path, &st) == 0 && st.st_size > 0);
	int fresh = have_file && ((long long)time(NULL) - (long long)st.st_mtime < GENRES_TTL_S);

	if (allow_fetch && !fresh) {
		if (mkdir_p(dir_path) == 0) {
			char tmp[PATH_MAX];
			snprintf(tmp, sizeof tmp, "%s.tmp", genres_path);
			unlink(tmp);
			if (curl_get_timeout(GENRES_URL, tmp, "4")) {
				int check_n = genre_tree_parse_file(tmp, nodes, max_nodes);
				if (check_n >= 10) {
					if (rename(tmp, genres_path) == 0) {
						if (did_fetch) *did_fetch = 1;
						return check_n;
					}
				}
			}
			unlink(tmp);
		}
	}
	if (have_file) return genre_tree_parse_file(genres_path, nodes, max_nodes);
	return 0;
}

static int genre_name_score(const char *q, const char *name) {
	char nq[256], nn[256];
	normalize_ascii(q, nq, sizeof nq);
	normalize_ascii(name, nn, sizeof nn);
	if (!nq[0] || !nn[0]) return 0;
	if (!strcmp(nq, "rnb")) snprintf(nq, sizeof nq, "r b");
	if (!strcmp(nq, nn)) return 100;

	/* Exact match against any slash-delimited component (e.g. "Hip-Hop/Rap"). */
	char copy[256];
	snprintf(copy, sizeof copy, "%s", name);
	char *save = NULL;
	for (char *part = strtok_r(copy, "/", &save); part; part = strtok_r(NULL, "/", &save)) {
		char np[128];
		normalize_ascii(part, np, sizeof np);
		if (np[0] && !strcmp(nq, np)) return 100;
	}

	int sc = match_score(q, name);
	return sc >= 100 ? 95 : sc;
}

static int genre_child_count(const genre_node_t *nodes, int n_nodes, int idx) {
	int cnt = 0;
	for (int i = 0; i < n_nodes; i++)
		if (nodes[i].parent_idx == idx) cnt++;
	return cnt;
}

static int genre_tree_match(const genre_node_t *nodes, int n_nodes, const char *q,
                            int min_score, int *out_score) {
	int best_idx = -1, best_score = 0, best_depth = 99, best_kids = -1;
	for (int i = 0; i < n_nodes; i++) {
		if (nodes[i].depth == 0) continue; /* skip root "Music" node */
		int sc = genre_name_score(q, nodes[i].name);
		if (sc < min_score) continue;
		int kids = genre_child_count(nodes, n_nodes, i);
		if (best_idx < 0 || sc > best_score ||
		    (sc == best_score && nodes[i].depth < best_depth) ||
		    (sc == best_score && nodes[i].depth == best_depth && kids > best_kids)) {
			best_idx = i;
			best_score = sc;
			best_depth = nodes[i].depth;
			best_kids = kids;
		}
	}
	if (out_score) *out_score = best_score;
	return best_idx;
}

static int parse_rss_entry(const char *obj, int excl_holiday,
                           const long long *owned, int n_owned,
                           const recent_picks_t *recent, track_pool_t *pool) {
	if (!obj || *obj != '{') return 0;
	const char *id_obj = json_value(obj, "id");
	if (!id_obj || *id_obj != '{') return 0;
	const char *id_attr = json_value(id_obj, "attributes");
	if (!id_attr || *id_attr != '{') return 0;
	char id_str[32] = "";
	if (!json_str(id_attr, "im:id", id_str, sizeof id_str)) return 0;
	long long sid = strtoll(id_str, NULL, 10);
	if (sid <= 0) return 0;

	char title[128] = "", artist[128] = "", cat_term[64] = "";
	const char *name_obj = json_value(obj, "im:name");
	if (name_obj && *name_obj == '{') json_str(name_obj, "label", title, sizeof title);
	const char *art_obj = json_value(obj, "im:artist");
	if (art_obj && *art_obj == '{') json_str(art_obj, "label", artist, sizeof artist);
	const char *cat_obj = json_value(obj, "category");
	if (cat_obj && *cat_obj == '{') {
		const char *cat_attr = json_value(cat_obj, "attributes");
		if (cat_attr && *cat_attr == '{')
			json_str(cat_attr, "term", cat_term, sizeof cat_term);
	}

	if (excl_holiday && (is_holiday_text(cat_term) || is_holiday_text(title)))
		return 0;

	track_pick_t t;
	memset(&t, 0, sizeof t);
	t.id = sid;
	snprintf(t.artist, sizeof t.artist, "%s", artist);
	snprintf(t.title, sizeof t.title, "%s", title);
	t.is_owned = has_id_sorted(owned, n_owned, sid);
	t.is_recent = recent_has_id(recent, sid);
	pool_add(pool, &t);
	return 1;
}

static int fetch_rss_genre(const char *gid, int excl_holiday,
                           const long long *owned, int n_owned,
                           const recent_picks_t *recent, track_pool_t *pool) {
	char url[256], path[PATH_MAX];
	snprintf(path, sizeof path, "%s/rss.json", dir_path);
	snprintf(url, sizeof url,
	         "https://itunes.apple.com/us/rss/topsongs/limit=100/genre=%s/json", gid);
	if (mkdir_p(dir_path) != 0) return 0;
	unlink(path);
	if (!curl_get_timeout(url, path, "3")) { unlink(path); return 0; }
	char *body = read_text_file(path);
	unlink(path);
	if (!body) return 0;

	int before = pool->n;
	const char *feed = json_value(body, "feed");
	if (feed && *feed == '{') {
		const char *entry = json_value(feed, "entry");
		if (entry && *entry == '[') {
			const char *p = entry + 1;
			for (;;) {
				p = skip_ws(p);
				if (*p == ',') { p++; continue; }
				if (*p != '{') break;
				const char *end = skip_value(p);
				if (!end) break;
				parse_rss_entry(p, excl_holiday, owned, n_owned, recent, pool);
				p = end;
			}
		} else if (entry && *entry == '{') {
			parse_rss_entry(entry, excl_holiday, owned, n_owned, recent, pool);
		}
	}
	free(body);
	return pool->n - before;
}

static int pick_rss_feeds(const genre_node_t *nodes, int n_nodes, int match_idx,
                          int excl_holiday, const recent_picks_t *recent,
                          int max_feeds, const genre_node_t **out_nodes, int *out_n) {
	int kids_fresh[128], nk_fresh = 0;
	int kids_old[128], nk_old = 0;
	for (int i = 0; i < n_nodes; i++) {
		if (nodes[i].parent_idx != match_idx) continue;
		if (excl_holiday && is_holiday_text(nodes[i].name)) continue;
		if (!recent_has_sub(recent, nodes[i].id)) {
			if (nk_fresh < 128) kids_fresh[nk_fresh++] = i;
		} else {
			if (nk_old < 128) kids_old[nk_old++] = i;
		}
	}
	/* Shuffle each bucket with Fisher-Yates. */
	for (int i = nk_fresh - 1; i > 0; i--) {
		int j = (int)arc4random_uniform((uint32_t)(i + 1));
		int t = kids_fresh[i]; kids_fresh[i] = kids_fresh[j]; kids_fresh[j] = t;
	}
	for (int i = nk_old - 1; i > 0; i--) {
		int j = (int)arc4random_uniform((uint32_t)(i + 1));
		int t = kids_old[i]; kids_old[i] = kids_old[j]; kids_old[j] = t;
	}

	int n = 0;
	if (nk_fresh + nk_old >= 2) {
		for (int i = 0; i < nk_fresh && n < max_feeds; i++)
			out_nodes[n++] = &nodes[kids_fresh[i]];
		for (int i = 0; i < nk_old && n < max_feeds; i++)
			out_nodes[n++] = &nodes[kids_old[i]];
	} else if (nk_fresh + nk_old == 1) {
		int only = nk_fresh ? kids_fresh[0] : kids_old[0];
		out_nodes[n++] = &nodes[only];
		if (n < max_feeds) out_nodes[n++] = &nodes[match_idx];
	} else {
		out_nodes[n++] = &nodes[match_idx];
	}
	*out_n = n;
	return n;
}

static int ids_contains(const long long *ids, int n, long long id) {
	for (int i = 0; i < n; i++)
		if (ids[i] == id) return 1;
	return 0;
}

static int artist_pick_count(char artists[][128], int n_artists, const char *norm_a) {
	if (!norm_a[0]) return 0;
	int cnt = 0;
	for (int i = 0; i < n_artists; i++)
		if (!strcmp(artists[i], norm_a)) cnt++;
	return cnt;
}

static void append_diversified(const track_pick_t *tier, int nt, int max_per_artist,
                               int limit, long long *out_ids, char out_artists[][128],
                               int *out_n) {
	/* Pass 1: respect max_per_artist for diversity. */
	for (int i = 0; i < nt && *out_n < limit; i++) {
		if (ids_contains(out_ids, *out_n, tier[i].id)) continue;
		char na[128];
		normalize_ascii(tier[i].artist, na, sizeof na);
		if (max_per_artist > 0 && na[0] &&
		    artist_pick_count(out_artists, *out_n, na) >= max_per_artist) continue;
		out_ids[*out_n] = tier[i].id;
		snprintf(out_artists[*out_n], sizeof out_artists[0], "%s", na);
		(*out_n)++;
	}
	/* Pass 2: overflow if still under limit. */
	for (int i = 0; i < nt && *out_n < limit; i++) {
		if (ids_contains(out_ids, *out_n, tier[i].id)) continue;
		char na[128];
		normalize_ascii(tier[i].artist, na, sizeof na);
		out_ids[*out_n] = tier[i].id;
		snprintf(out_artists[*out_n], sizeof out_artists[0], "%s", na);
		(*out_n)++;
	}
}

static int cmp_date_played(const void *a, const void *b) {
	const track_pick_t *x = (const track_pick_t *)a;
	const track_pick_t *y = (const track_pick_t *)b;
	return (x->date_played > y->date_played) - (x->date_played < y->date_played);
}

static int sample_catalog_pool(track_pool_t *pool, int exclude_owned, int limit,
                               long long *out_ids) {
	if (pool->n == 0 || limit <= 0) return 0;
	if (limit > MAX_STORE_IDS) limit = MAX_STORE_IDS;
	shuffle_picks(pool->v, pool->n);

	track_pick_t *t1 = malloc((size_t)pool->n * sizeof(*t1));
	track_pick_t *t2 = malloc((size_t)pool->n * sizeof(*t2));
	track_pick_t *t3 = malloc((size_t)pool->n * sizeof(*t3));
	char (*artists)[128] = calloc((size_t)limit, 128);
	if (!t1 || !t2 || !t3 || !artists) oom();
	int n1 = 0, n2 = 0, n3 = 0;
	for (int i = 0; i < pool->n; i++) {
		if (!pool->v[i].is_recent && (!exclude_owned || !pool->v[i].is_owned))
			t1[n1++] = pool->v[i];
		else if (!pool->v[i].is_recent)
			t2[n2++] = pool->v[i];
		else
			t3[n3++] = pool->v[i];
	}
	int out_n = 0;
	append_diversified(t1, n1, 1, limit, out_ids, artists, &out_n);
	append_diversified(t2, n2, 1, limit, out_ids, artists, &out_n);
	append_diversified(t3, n3, 1, limit, out_ids, artists, &out_n);
	free(t1); free(t2); free(t3); free(artists);
	shuffle_ids(out_ids, out_n);
	return out_n;
}

static int load_library_genre_pool(sqlite3 *h, const char *q,
                                   const recent_picks_t *recent,
                                   track_pool_t *pool, char *matched_name,
                                   size_t matched_sz) {
	if (!sch.genre_table) return 0;
	sqlite3_stmt *gst = prepare(h, SQL_ALL_GENRES);
	sqlite3_int64 gids[128];
	int n_gids = 0, rc;
	char exact_name[96] = "", short_name[96] = "";
	int best_len = 9999;

	char nq[256];
	normalize_ascii(q, nq, sizeof nq);
	if (!strcmp(nq, "rnb")) snprintf(nq, sizeof nq, "r b");

	while ((rc = sqlite3_step(gst)) == SQLITE_ROW) {
		const unsigned char *gt = sqlite3_column_text(gst, 2);
		long long cnt = (long long)sqlite3_column_int64(gst, 1);
		if (!gt || !*gt || cnt <= 0) continue;
		const char *gname = (const char *)gt;
		int sc = genre_name_score(q, gname);
		char ng[256];
		normalize_ascii(gname, ng, sizeof ng);
		int word_hit = (sc == 100);
		if (!word_hit && nq[0] && ng[0]) {
			/* Include subgenres containing all query words (e.g. "Jazz" -> "Latin Jazz"). */
			char qbuf[256];
			snprintf(qbuf, sizeof qbuf, "%s", nq);
			char *qw[16];
			int nqw = split_words_buf(qbuf, qw, 16);
			word_hit = (nqw > 0);
			for (int i = 0; i < nqw; i++) {
				if (!strstr(ng, qw[i])) { word_hit = 0; break; }
			}
		}
		if (!word_hit) continue;
		if (sc == 100 && !exact_name[0]) snprintf(exact_name, sizeof exact_name, "%s", gname);
		int len = (int)strlen(gname);
		if (len < best_len) { best_len = len; snprintf(short_name, sizeof short_name, "%s", gname); }
		if (n_gids < 128) gids[n_gids++] = sqlite3_column_int64(gst, 0);
	}
	sqlite3_finalize(gst);
	if (n_gids == 0) return 0;

	if (matched_name && matched_sz)
		snprintf(matched_name, matched_sz, "%s", exact_name[0] ? exact_name : short_name);

	const char *title = sch.item_title ? "i.title" : "e.title";
	const char *tj = sch.item_title ? "" : " LEFT JOIN item_extra e ON e.item_pid = i.item_pid";
	const char *artist = sch.item_artist ? "COALESCE(NULLIF(ia.item_artist,''), aa.album_artist, '')" :
	                     sch.person_name ? "COALESCE(NULLIF(p.name,''), aa.album_artist, '')" :
	                     "COALESCE(aa.album_artist, '')";
	const char *aj = sch.item_artist ? " LEFT JOIN item_artist ia ON ia.item_artist_pid = i.item_artist_pid" :
	                 sch.person_name ? " LEFT JOIN person p ON p.person_pid = i.item_artist_pid" : "";
	const char *stats_cols = sch.item_stats_table
		? "COALESCE(st.play_count_user,0), COALESCE(st.date_played,0), COALESCE(st.skip_count_user,0), COALESCE(st.liked_state,0)"
		: "0, 0, 0, 0";
	const char *sj = sch.item_stats_table ? " LEFT JOIN item_stats st ON st.item_pid = i.item_pid" : "";

	dbuf sql = {0};
	dbuf_addf(&sql,
	          "SELECT coalesce(nullif(s.subscription_store_item_id,0), s.asset_store_item_id),"
	          " %s, %s, %s"
	          " FROM item i JOIN item_store s ON s.item_pid = i.item_pid%s%s"
	          " LEFT JOIN album_artist aa ON aa.album_artist_pid = i.album_artist_pid%s"
	          " WHERE i.media_type = 8 AND i.genre_id IN (",
	          artist, title, stats_cols, tj, aj, sj);
	for (int i = 0; i < n_gids; i++)
		dbuf_addf(&sql, "%s%lld", i ? "," : "", (long long)gids[i]);
	dbuf_add(&sql, ")");

	sqlite3_stmt *st = prepare(h, sql.buf);
	free(sql.buf);
	while ((rc = sqlite3_step(st)) == SQLITE_ROW) {
		long long sid = (long long)sqlite3_column_int64(st, 0);
		if (sid <= 0) continue;
		const unsigned char *art = sqlite3_column_text(st, 1);
		const unsigned char *ttl = sqlite3_column_text(st, 2);
		track_pick_t t;
		memset(&t, 0, sizeof t);
		t.id = sid;
		snprintf(t.artist, sizeof t.artist, "%s", art ? (const char *)art : "");
		snprintf(t.title, sizeof t.title, "%s", ttl ? (const char *)ttl : "");
		t.play_count = sqlite3_column_int(st, 3);
		t.date_played = sqlite3_column_double(st, 4);
		t.skip_count = sqlite3_column_int(st, 5);
		t.liked = sqlite3_column_int(st, 6);
		t.is_owned = 1;
		t.is_recent = recent_has_id(recent, sid);
		pool_add(pool, &t);
	}
	sqlite3_finalize(st);
	return pool->n;
}

static int sample_library_pool(track_pool_t *pool, int limit, long long *out_ids) {
	if (pool->n == 0 || limit <= 0) return 0;
	if (limit > MAX_STORE_IDS) limit = MAX_STORE_IDS;
	shuffle_picks(pool->v, pool->n);

	track_pick_t *unplayed = malloc((size_t)pool->n * sizeof(*unplayed));
	track_pick_t *played = malloc((size_t)pool->n * sizeof(*played));
	track_pick_t *fallback = malloc((size_t)pool->n * sizeof(*fallback));
	char (*artists)[128] = calloc((size_t)limit, 128);
	if (!unplayed || !played || !fallback || !artists) oom();
	int nu = 0, np = 0, nf = 0;
	for (int i = 0; i < pool->n; i++) {
		track_pick_t *t = &pool->v[i];
		if (t->skip_count >= 2 || t->is_recent) {
			fallback[nf++] = *t;
		} else if (t->play_count == 0) {
			unplayed[nu++] = *t;
		} else {
			played[np++] = *t;
		}
	}
	if (np > 1) {
		qsort(played, (size_t)np, sizeof(*played), cmp_date_played);
		int half = np / 2;
		if (half > 1) shuffle_picks(played, half);
		if (np - half > 1) shuffle_picks(played + half, np - half);
	}
	int out_n = 0;
	append_diversified(unplayed, nu, 2, limit, out_ids, artists, &out_n);
	append_diversified(played, np, 2, limit, out_ids, artists, &out_n);
	append_diversified(fallback, nf, 2, limit, out_ids, artists, &out_n);
	free(unplayed); free(played); free(fallback); free(artists);
	shuffle_ids(out_ids, out_n);
	return out_n;
}

static int send_store_queue(const long long *ids, int n, const char *mode,
                            const char *matched, const char *kind,
                            const char *source, const char *detail,
                            long long album_collection, int as_json) {
	long long send_ids[MAX_STORE_IDS];
	int send_n = n > MAX_STORE_IDS ? MAX_STORE_IDS : n;
	memcpy(send_ids, ids, (size_t)send_n * sizeof(long long));

	if (opt_dry_run) {
		if (as_json) {
			dbuf out = {0};
			dbuf_add(&out, "{\"dryRun\":true,\"action\":\"queueByStore\",\"matched\":");
			dbuf_add_escaped(&out, matched);
			dbuf_add(&out, ",\"kind\":");
			dbuf_add_escaped(&out, kind);
			if (source && *source) {
				dbuf_add(&out, ",\"source\":");
				dbuf_add_escaped(&out, source);
			}
			if (detail && *detail) {
				dbuf_add(&out, ",\"detail\":");
				dbuf_add_escaped(&out, detail);
			}
			dbuf_add(&out, ",\"mode\":");
			dbuf_add_escaped(&out, mode);
			dbuf_addf(&out, ",\"count\":%d,\"ids\":[", send_n);
			for (int i = 0; i < send_n; i++)
				dbuf_addf(&out, "%s\"%lld\"", i ? "," : "", send_ids[i]);
			dbuf_add(&out, "]}");
			puts(out.buf);
			free(out.buf);
		} else if (!strcmp(kind, "song")) {
			printf("dry run: %s (song)\n", matched);
		} else {
			printf("dry run: %s (%s, %d track%s%s%s)\n", matched, kind, send_n,
			       send_n == 1 ? "" : "s", source && *source ? ", " : "",
			       source && *source ? source : "");
		}
		return 0;
	}

	/* next and append must not re-queue the track already playing. */
	if (send_n > 0 && (!strcmp(mode, "next") || !strcmp(mode, "append"))) {
		long long playing = playing_store_id();
		if (playing != 0) {
			int kept = 0;
			for (int i = 0; i < send_n; i++)
				if (send_ids[i] != playing) send_ids[kept++] = send_ids[i];
			if (kept == 0) local_fail("that track is the only one and it is already playing");
			send_n = kept;
		}
	}

	char *qargs = store_args(send_ids, send_n, mode, NULL,
	                         (!strcmp(mode, "next") || !strcmp(mode, "append"))
	                             ? album_collection : 0);
	request_t req = { "queueByStore", qargs };
	char *qdata = NULL;
	int rc = exec_request(&req, as_json, &qdata);
	free(qargs);
	if (rc != 0) return rc;

	if (as_json) {
		dbuf out = {0};
		size_t len = qdata ? strlen(qdata) : 0;
		while (len > 0 && isspace((unsigned char)qdata[len - 1])) len--;
		if (len >= 2 && qdata[0] == '{' && qdata[len - 1] == '}') {
			dbuf_reserve(&out, len);
			memcpy(out.buf, qdata, len - 1);
			out.len = len - 1;
			out.buf[out.len] = '\0';
			dbuf_add(&out, len > 2 ? ",\"matched\":" : "\"matched\":");
			dbuf_add_escaped(&out, matched);
			dbuf_add(&out, ",\"kind\":");
			dbuf_add_escaped(&out, kind);
			if (source && *source) {
				dbuf_add(&out, ",\"source\":");
				dbuf_add_escaped(&out, source);
			}
			if (detail && *detail) {
				dbuf_add(&out, ",\"detail\":");
				dbuf_add_escaped(&out, detail);
			}
			dbuf_add(&out, "}");
			puts(out.buf);
			free(out.buf);
		} else {
			printf("%s\n", qdata);
		}
	} else {
		if (!strcmp(kind, "song")) {
			printf("%s (song)\n", matched);
		} else if (detail && *detail) {
			printf("%s (%s, %d track%s: %s)\n",
			       matched, kind, send_n, send_n == 1 ? "" : "s", detail);
		} else if (source && *source) {
			printf("%s (%s, %d track%s, %s)\n",
			       matched, kind, send_n, send_n == 1 ? "" : "s", source);
		} else {
			printf("%s (%s, %d track%s)\n",
			       matched, kind, send_n, send_n == 1 ? "" : "s");
		}
	}
	free(qdata);
	return 0;
}

static int run_genre_queue(sqlite3 *h, const char *query, const char *source,
                           int limit, const char *mode,
                           const genre_node_t *nodes, int n_nodes,
                           int tree_idx, int did_fetch_tree, int as_json) {
	if (limit <= 0) limit = DEFAULT_GENRE_LIMIT;
	if (limit > MAX_STORE_IDS) limit = MAX_STORE_IDS;

	recent_picks_t recent;
	recent_load(&recent);
	int excl_holiday = !is_holiday_query(query);

	long long *owned = NULL;
	int n_owned = 0;
	if (!strcmp(source, "catalog"))
		n_owned = load_owned_store_ids(h, &owned);

	track_pool_t cat_pool = {0}, lib_pool = {0};
	char cat_name[96] = "", lib_name[96] = "", detail[160] = "";
	const genre_node_t *feeds[2] = {0};
	int n_feeds = 0;

	if (strcmp(source, "library") != 0 && tree_idx >= 0 && n_nodes > 0) {
		snprintf(cat_name, sizeof cat_name, "%s", nodes[tree_idx].name);
		int max_feeds = did_fetch_tree ? 1 : 2;
		pick_rss_feeds(nodes, n_nodes, tree_idx, excl_holiday, &recent,
		               max_feeds, feeds, &n_feeds);
		for (int i = 0; i < n_feeds; i++) {
			int added = fetch_rss_genre(feeds[i]->id, excl_holiday, owned,
			                            n_owned, &recent, &cat_pool);
			if (added > 0) {
				if (detail[0]) strncat(detail, " + ", sizeof detail - strlen(detail) - 1);
				strncat(detail, feeds[i]->name, sizeof detail - strlen(detail) - 1);
			}
		}
	}
	free(owned);

	int need_lib = !strcmp(source, "library") || !strcmp(source, "mix") || cat_pool.n == 0;
	if (need_lib)
		load_library_genre_pool(h, query, &recent, &lib_pool, lib_name, sizeof lib_name);

	long long final_ids[MAX_STORE_IDS];
	int final_n = 0;
	const char *used_source = source;

	if (!strcmp(source, "library")) {
		final_n = sample_library_pool(&lib_pool, limit, final_ids);
		used_source = "library";
		detail[0] = '\0';
	} else if (!strcmp(source, "mix") && cat_pool.n > 0 && lib_pool.n > 0) {
		int target_cat = (limit * 7) / 10;
		if (target_cat < 1) target_cat = 1;
		long long cat_ids[MAX_STORE_IDS], lib_ids[MAX_STORE_IDS];
		int cn = sample_catalog_pool(&cat_pool, 1, target_cat, cat_ids);
		int target_lib = limit - cn;
		if (target_lib < 1) target_lib = 1;
		int ln = sample_library_pool(&lib_pool, target_lib, lib_ids);
		for (int i = 0; i < cn && final_n < limit; i++) final_ids[final_n++] = cat_ids[i];
		for (int i = 0; i < ln && final_n < limit; i++) {
			if (!ids_contains(final_ids, final_n, lib_ids[i]))
				final_ids[final_n++] = lib_ids[i];
		}
		if (final_n < limit && cn == target_cat) {
			/* Top up from catalog if library was smaller. */
			long long extra[MAX_STORE_IDS];
			int en = sample_catalog_pool(&cat_pool, 1, limit, extra);
			for (int i = 0; i < en && final_n < limit; i++)
				if (!ids_contains(final_ids, final_n, extra[i]))
					final_ids[final_n++] = extra[i];
		}
		shuffle_ids(final_ids, final_n);
		used_source = "mix";
		if (detail[0]) {
			char tmp[160];
			snprintf(tmp, sizeof tmp, "mix: %s", detail);
			snprintf(detail, sizeof detail, "%s", tmp);
		}
	} else if (cat_pool.n > 0) {
		final_n = sample_catalog_pool(&cat_pool, !strcmp(source, "catalog"), limit, final_ids);
		used_source = "catalog";
	} else if (lib_pool.n > 0) {
		final_n = sample_library_pool(&lib_pool, limit, final_ids);
		used_source = "library";
		detail[0] = '\0';
	}

	pool_free(&cat_pool);
	pool_free(&lib_pool);

	if (final_n == 0)
		local_fail("no playable tracks found for genre \"%s\"", query);

	const char *label = cat_name[0] ? cat_name : (lib_name[0] ? lib_name : query);
	int rc = send_store_queue(final_ids, final_n, mode, label, "genre",
	                          used_source, detail, 0, as_json);
	if (rc == 0) {
		recent_add_ids(&recent, final_ids, final_n);
		for (int i = 0; i < n_feeds; i++)
			recent_add_sub(&recent, feeds[i]->id);
		recent_save(&recent);
	}
	return rc;
}

static int store_ids_sampled(sqlite3 *h, const char *sql, sqlite3_int64 pid,
                             int shuffle, int limit, long long *ids) {
	sqlite3_stmt *st = prepare(h, sql);
	sqlite3_bind_int64(st, 1, pid);
	long long *all = NULL;
	int n = 0, cap = 0, rc;
	while ((rc = sqlite3_step(st)) == SQLITE_ROW) {
		if (sqlite3_column_type(st, 0) == SQLITE_NULL) continue;
		long long id = (long long)sqlite3_column_int64(st, 0);
		if (id <= 0) continue;
		if (n >= cap) {
			int ncap = cap ? cap * 2 : 64;
			long long *na = realloc(all, (size_t)ncap * sizeof(long long));
			if (!na) oom();
			all = na;
			cap = ncap;
		}
		all[n++] = id;
	}
	if (rc != SQLITE_DONE) {
		free(all);
		sqlite3_finalize(st);
		local_fail("library query failed: %s", sqlite3_errmsg(h));
	}
	sqlite3_finalize(st);
	if (shuffle && n > 1) shuffle_ids(all, n);
	int cap_n = limit > 0 ? limit : MAX_STORE_IDS;
	if (cap_n > MAX_STORE_IDS) cap_n = MAX_STORE_IDS;
	int keep = n > cap_n ? cap_n : n;
	if (keep > 0) memcpy(ids, all, (size_t)keep * sizeof(long long));
	free(all);
	return keep;
}

static const char *effective_genre_source(const char *explicit_source) {
	if (explicit_source && *explicit_source) return explicit_source;
	static addon_prefs_t prefs;
	read_addon_prefs(&prefs);
	return prefs.genre_source[0] ? prefs.genre_source : "catalog";
}

/* Queues a resolved subject. Library subjects read their store IDs from the
 * database (queueByID when there are none); catalogue subjects carry their IDs
 * from the resolver. The play shape has already been applied. Takes ownership
 * of h: the database is closed before the request goes out, because
 * send_store_queue reads the playing track through the same global handle. */
static int subject_queue(sqlite3 *h, subject_t *s, const char *mode, int limit,
                         int shuffle, int as_json) {
	long long ids[MAX_STORE_IDS];
	long long album_collection = 0;
	int n = 0;
	int do_shuffle = shuffle;

	if (s->catalog) {
		n = s->n_tracks;
		if (n > MAX_STORE_IDS) n = MAX_STORE_IDS;
		if (n > 0) memcpy(ids, s->tracks, sizeof(long long) * (size_t)n);
		if (s->kind == SUB_ARTIST) {
			if (do_shuffle && n > 1) shuffle_ids(ids, n);
			int cap = limit > 0 ? limit : CATALOG_ARTIST_LIMIT;
			if (cap > MAX_STORE_IDS) cap = MAX_STORE_IDS;
			if (n > cap) n = cap;
		}
		if (s->kind == SUB_ALBUM) album_collection = s->store_id;
		close_db(h);
	} else {
		const char *store_sql = s->kind == SUB_ALBUM ? SQL_STORE_ALBUM
		                      : s->kind == SUB_SONG ? SQL_STORE_SONG
		                      : s->kind == SUB_PLAYLIST ? SQL_STORE_PLAYLIST
		                      : sql_store_artist_full;
		if (s->kind == SUB_PLAYLIST || s->kind == SUB_ARTIST) {
			n = store_ids_sampled(h, store_sql, s->pid, do_shuffle, limit, ids);
		} else {
			n = store_ids(h, store_sql, s->pid, ids, s->kind == SUB_ALBUM ? "album" : "song");
		}
		/* A library album is expanded to the catalogue's full running order, so
		 * tracks that were never added to the library play too. */
		if (s->kind == SUB_ALBUM && n > 0) {
			long long full[MAX_STORE_IDS];
			int full_n = catalog_album_ids(ids[0], full, MAX_STORE_IDS, &album_collection);
			if (full_n > 0) {
				memcpy(ids, full, sizeof(long long) * (size_t)full_n);
				n = full_n;
			}
		}
		close_db(h);
	}

	const char *kind = s->kind == SUB_ARTIST ? "artist"
	                 : s->kind == SUB_ALBUM ? "album"
	                 : s->kind == SUB_SONG ? "song"
	                 : s->kind == SUB_PLAYLIST ? "playlist" : "genre";
	const char *source = s->catalog ? "catalog" : "";
	if (n > 0) {
		const char *detail = do_shuffle ? "shuffled" : "";
		if (s->catalog && do_shuffle) detail = "Apple Music, shuffled";
		return send_store_queue(ids, n, mode, s->title[0] ? s->title : "", kind, source,
		                        detail, album_collection, as_json);
	}
	if (s->catalog) local_fail("no playable tracks in \"%s\" on Apple Music", s->title);
	fprintf(stderr, "note: no stream ids for this %s, using library path\n", kind);
	char pidbuf[24];
	pid_string(s->pid, pidbuf, sizeof pidbuf);
	sbuf args = {0};
	sb_addf(&args, "{");
	if (arg_str(&args, "property", kind) != 0 ||
	    arg_str(&args, "id", pidbuf) != 0 ||
	    arg_str(&args, "mode", mode) != 0) {
		free(args.buf);
		return usage_error("argument contains control characters or is too long");
	}
	sb_addf(&args, "}");
	request_t req = { "queueByID", args.buf };
	int rc = run_request(&req, as_json);
	free(args.buf);
	return rc;
}

static genre_node_t g_genre_nodes[MAX_GENRE_NODES];

int main(int argc, char **argv) {
	g_cmd_start_s = now_seconds();
	char **av = malloc(sizeof(char *) * (size_t)(argc + 1));
	if (!av) oom();
	int as_json = 0, ac = 0;
	for (int i = 1; i < argc; i++) {
		if (!strcmp(argv[i], "--json")) as_json = 1;
		else if (!strcmp(argv[i], "--dry-run")) opt_dry_run = 1;
		else av[ac++] = argv[i];
	}
	av[ac] = NULL;
	opt_json = as_json;
	init_paths();

	if (ac == 0) { usage(); return 64; }
	if (!strcmp(av[0], "help") || !strcmp(av[0], "-h") || !strcmp(av[0], "--help")) {
		usage();
		return 0;
	}
	if (!strcmp(av[0], "raw")) return cmd_raw(ac, av, as_json);
	if (!strcmp(av[0], "state")) return cmd_state(as_json);
	if (!strcmp(av[0], "wait")) return cmd_wait(ac, av, as_json);
	if (!strcmp(av[0], "seek")) return cmd_seek(ac, av, as_json);
	if (!strcmp(av[0], "count")) return cmd_count(ac > 1 ? av[1] : "", as_json);
	if (!strcmp(av[0], "love")) return cmd_love(ac, av, as_json);
	if (!strcmp(av[0], "snapshot")) {
		if (ac != 1) return usage_error("this command takes no arguments");
		return cmd_snapshot(as_json);
	}
	if (!strcmp(av[0], "receive")) return cmd_receive(ac, av, as_json);
	if (!strcmp(av[0], "transfer")) return cmd_transfer(ac, av, as_json);
	if (!strcmp(av[0], "pull")) return cmd_pull(ac, av, as_json);
	if (!strcmp(av[0], "current") || !strcmp(av[0], "queue"))
		return cmd_current(ac, av, as_json);
	if (!strcmp(av[0], "library")) {
		if (ac != 1) return usage_error("this command takes no arguments");
		return cmd_library(as_json);
	}

	const char *a = av[0];
	request_t req = { NULL, NULL };
	char *owned_args = NULL;
	sbuf args = {0};
	sb_addf(&args, "{");

	if (!strcmp(a, "status") || !strcmp(a, "play") || !strcmp(a, "pause") ||
	    !strcmp(a, "toggle") || !strcmp(a, "next") || !strcmp(a, "prev")) {
		if (ac != 1) return usage_error("this command takes no arguments");
		req.action = a;
	} else if (!strcmp(a, "find") || !strcmp(a, "genre") || !strcmp(a, "playlist") ||
	           !strcmp(a, "album") || !strcmp(a, "artist") || !strcmp(a, "song") ||
	           !strcmp(a, "albumof")) {
		/* Words without quotes join into one query, and flags may appear
		 * before or after them. For song and albumof, words after --artist
		 * or --album are that name, up to the other one. rc flattens argv,
		 * so this is what makes "rc music album Kind of Blue" work. */
		char query[4096] = "", artist[4096] = "", album[4096] = "", want_kind[16] = "";
		int in_artist = 0, in_album = 0, do_shuffle = 0;
		int play_album = !strcmp(a, "albumof");
		int song_like = !strcmp(a, "song") || !strcmp(a, "albumof");
		long limit = 0;
		const char *explicit_source = NULL;
		char *dst = query;
		size_t cap = sizeof query;
		const char *mode = "replace";
		for (int i = 1; i < ac; i++) {
			const char *m = mode_flag(av[i]);
			if (m) { mode = m; continue; }
			if (song_like && !strcmp(av[i], "--artist")) {
				if (in_artist) return usage_error("duplicate flag");
				in_artist = 1;
				dst = artist; cap = sizeof artist;
				continue;
			}
			if (song_like && !strcmp(av[i], "--album")) {
				if (in_album) return usage_error("duplicate flag");
				in_album = 1;
				dst = album; cap = sizeof album;
				continue;
			}
			if (!strcmp(a, "find") && !strcmp(av[i], "--as")) {
				if (++i >= ac) return usage_error("--as needs artist, album, song or any");
				if (strcmp(av[i], "artist") && strcmp(av[i], "album") &&
				    strcmp(av[i], "song") && strcmp(av[i], "any"))
					return usage_error("--as must be artist, album, song or any");
				snprintf(want_kind, sizeof want_kind, "%s", av[i]);
				continue;
			}
			if ((!strcmp(a, "find") || !strcmp(a, "album") || !strcmp(a, "artist") ||
			     song_like) && !strcmp(av[i], "--play")) {
				if (++i >= ac) return usage_error("--play needs match or album");
				if (!strcmp(av[i], "match")) play_album = 0;
				else if (!strcmp(av[i], "album")) play_album = 1;
				else return usage_error("--play must be match or album");
				continue;
			}
			if ((!strcmp(a, "find") || !strcmp(a, "genre")) && !strcmp(av[i], "--source")) {
				if (++i >= ac) return usage_error("--source needs catalog, mix or library");
				if (strcmp(av[i], "catalog") && strcmp(av[i], "mix") && strcmp(av[i], "library"))
					return usage_error("--source must be catalog, mix or library");
				explicit_source = av[i];
				continue;
			}
			if ((!strcmp(a, "find") || !strcmp(a, "genre") || !strcmp(a, "playlist")) &&
			    !strcmp(av[i], "--limit")) {
				if (++i >= ac) return usage_error("--limit needs a number");
				char *end = NULL;
				limit = strtol(av[i], &end, 10);
				if (end == av[i] || *end || limit <= 0)
					return usage_error("--limit needs a positive number");
				if (limit > MAX_STORE_IDS) limit = MAX_STORE_IDS;
				continue;
			}
			if (!strcmp(a, "playlist") && !strcmp(av[i], "--shuffle")) {
				do_shuffle = 1;
				continue;
			}
			if (av[i][0] == '-' && av[i][1] == '-')
				return usage_error(song_like
				                   ? "expected --artist, --album, --play, --replace, --append or --next"
				                   : !strcmp(a, "find")
				                   ? "expected --as, --play, --source, --limit, --replace, --append or --next"
				                   : !strcmp(a, "genre")
				                   ? "expected --source, --limit, --replace, --append or --next"
				                   : !strcmp(a, "playlist")
				                   ? "expected --shuffle, --limit, --replace, --append or --next"
				                   : "expected --play, --replace, --append or --next");
			if (query_add(dst, cap, av[i]) != 0)
				return usage_error("query is too long");
		}
		if (!query[0]) return usage_error("this command needs a query");
		if (in_artist && !artist[0]) return usage_error("--artist needs a name");
		if (in_album && !album[0]) return usage_error("--album needs a name");

		/* Explicit genre command */
		if (!strcmp(a, "genre")) {
			const char *source = effective_genre_source(explicit_source);
			sqlite3 *h = open_db();
			ensure_schema(h);
			int n_nodes = 0, did_fetch = 0, tree_idx = -1, tree_score = 0;
			if (strcmp(source, "library") != 0) {
				n_nodes = genre_tree_load(g_genre_nodes, MAX_GENRE_NODES, 1, &did_fetch);
				if (n_nodes > 0)
					tree_idx = genre_tree_match(g_genre_nodes, n_nodes, query, 70, &tree_score);
			}
			int rc = run_genre_queue(h, query, source, (int)(limit > 0 ? limit : DEFAULT_GENRE_LIMIT),
			                         mode, g_genre_nodes, n_nodes, tree_idx, did_fetch, as_json);
			close_db(h);
			return rc;
		}

		/* Explicit playlist command */
		if (!strcmp(a, "playlist")) {
			sqlite3 *h = open_db();
			ensure_schema(h);
			if (!sch.container_table || !sch.container_item_table) {
				close_db(h);
				local_fail("library database has no playlist tables");
			}
			sqlite3_int64 pid = 0;
			char pl_title[256] = "";
			if (!resolve_named_try(h, "playlist", query, SQL_PLAYLISTS, SQL_ALL_PLAYLISTS,
			                       NULL, 1, 1, &pid, NULL, NULL, pl_title, sizeof pl_title)) {
				close_db(h);
				return 1;
			}
			long long ids[MAX_STORE_IDS];
			int n = store_ids_sampled(h, SQL_STORE_PLAYLIST, pid, do_shuffle, (int)limit, ids);
			close_db(h);
			if (n == 0) local_fail("no playable tracks in playlist \"%s\"", pl_title[0] ? pl_title : query);
			return send_store_queue(ids, n, mode, pl_title[0] ? pl_title : query,
			                        "playlist", do_shuffle ? "shuffled" : "", "", 0, as_json);
		}

		/* Resolve the name to a subject: the library first, Apple Music when
		 * the library has no match. --source library keeps it library-only. */
		sqlite3 *h = open_db();
		ensure_schema(h);
		int allow_catalog = !(explicit_source && !strcmp(explicit_source, "library"));
		memset(&g_subject, 0, sizeof g_subject);
		g_have_subject = 0;

		if (!strcmp(a, "find")) {
			const char *source = effective_genre_source(explicit_source);
			int want_any = !want_kind[0] || !strcmp(want_kind, "any");
			sqlite3_int64 artist_pid = 0, album_pid = 0, song_pid = 0, pl_pid = 0, lib_genre_pid = 0;
			int artist_score = 0, album_score = 0, song_score = 0, pl_score = 0, lib_genre_score = 0;
			long long artist_cnt = 0, album_cnt = 0, song_cnt = 0, pl_cnt = 0, lib_genre_cnt = 0;
			char artist_title[256] = "", album_title[256] = "", song_title[256] = "";
			char pl_title[256] = "", lib_genre_title[256] = "";

			if (want_any || !strcmp(want_kind, "artist"))
				resolve_named_try(h, "artist", query, sql_artists, sql_all_artists, SQL_TRY_ARTISTS,
				                  0, 0, &artist_pid, &artist_score, &artist_cnt, artist_title, sizeof artist_title);
			if (want_any || !strcmp(want_kind, "album"))
				resolve_named_try(h, "album", query, SQL_ALBUMS, SQL_ALL_ALBUMS, SQL_TRY_ALBUMS,
				                  0, 0, &album_pid, &album_score, &album_cnt, album_title, sizeof album_title);
			if (want_any || !strcmp(want_kind, "song"))
				resolve_song_try(h, query, NULL, NULL, 0, 0, &song_pid, &song_score, &song_cnt, song_title, sizeof song_title);
			if (want_any && sch.container_table && sch.container_item_table) {
				resolve_named_try(h, "playlist", query, SQL_PLAYLISTS, SQL_ALL_PLAYLISTS, NULL,
				                  0, 0, &pl_pid, &pl_score, &pl_cnt, pl_title, sizeof pl_title);
			}
			if (want_any && sch.genre_table) {
				resolve_named_try(h, "genre", query, SQL_GENRES, SQL_ALL_GENRES, NULL,
				                  0, 0, &lib_genre_pid, &lib_genre_score, &lib_genre_cnt, lib_genre_title, sizeof lib_genre_title);
				if (lib_genre_cnt > 0 && lib_genre_score < 100 &&
				    genre_name_score(query, lib_genre_title) == 100) {
					lib_genre_score = 100;
				}
			}

			int n_nodes = 0, did_fetch = 0, tree_idx = -1, tree_score = 0;
			if (want_any && strcmp(source, "library") != 0) {
				n_nodes = genre_tree_load(g_genre_nodes, MAX_GENRE_NODES, 1, &did_fetch);
				if (n_nodes > 0)
					tree_idx = genre_tree_match(g_genre_nodes, n_nodes, query, 85, &tree_score);
			}
			int genre_exact = want_any &&
			                  ((tree_score == 100) || (lib_genre_score == 100 && lib_genre_cnt > 0));
			int genre_best_score = tree_score;
			if (lib_genre_cnt > 0 && lib_genre_score > genre_best_score)
				genre_best_score = lib_genre_score;

			/* 1. Exact canonical genre beats substring entity hits (and incidental
			 *    single-word album/song titles sharing a genre name). */
			if (genre_exact) {
				int rc = run_genre_queue(h, query, source,
				                         (int)(limit > 0 ? limit : DEFAULT_GENRE_LIMIT),
				                         mode, g_genre_nodes, n_nodes, tree_idx, did_fetch, as_json);
				close_db(h);
				return rc;
			}

			/* 2. Best match across artist, album, song, playlist (score first, then count). */
			int best_score = 0;
			long long best_cnt = -1;
			subject_kind_t kind = SUB_ARTIST;
			sqlite3_int64 pid = 0;
			char matched_title[256] = "";
			if (artist_score > best_score || (artist_score == best_score && artist_score > 0 && artist_cnt > best_cnt)) {
				best_score = artist_score; best_cnt = artist_cnt;
				pid = artist_pid; kind = SUB_ARTIST;
				snprintf(matched_title, sizeof matched_title, "%s", artist_title);
			}
			if (album_score > best_score || (album_score == best_score && album_score > 0 && album_cnt > best_cnt)) {
				best_score = album_score; best_cnt = album_cnt;
				pid = album_pid; kind = SUB_ALBUM;
				snprintf(matched_title, sizeof matched_title, "%s", album_title);
			}
			if (pl_score > best_score || (pl_score == best_score && pl_score > 0 && pl_cnt > best_cnt)) {
				best_score = pl_score; best_cnt = pl_cnt;
				pid = pl_pid; kind = SUB_PLAYLIST;
				snprintf(matched_title, sizeof matched_title, "%s", pl_title);
			}
			if (song_score > best_score || (song_score == best_score && song_score > 0 && song_cnt > best_cnt)) {
				best_score = song_score; best_cnt = song_cnt;
				pid = song_pid; kind = SUB_SONG;
				snprintf(matched_title, sizeof matched_title, "%s", song_title);
			}

			/* 3. Strong non-exact genre beats weaker substring/fuzzy entity hits. */
			if (best_score < 100 && genre_best_score >= 85 && genre_best_score >= best_score) {
				int rc = run_genre_queue(h, query, source,
				                         (int)(limit > 0 ? limit : DEFAULT_GENRE_LIMIT),
				                         mode, g_genre_nodes, n_nodes, tree_idx, did_fetch, as_json);
				close_db(h);
				return rc;
			}

			if (best_score > 0) {
				g_subject.kind = kind;
				g_subject.pid = pid;
				snprintf(g_subject.title, sizeof g_subject.title, "%s", matched_title);
				g_have_subject = 1;
			} else if (allow_catalog &&
			           catalog_resolve(want_any ? "any" : want_kind, query, NULL, NULL, &g_subject)) {
				g_have_subject = 1;
			}

			if (!g_have_subject) {
				char hint[512] = "";
				if (want_any || !strcmp(want_kind, "artist"))
					suggest(h, SQL_TRY_ARTISTS, query, hint, sizeof hint);
				if (!hint[0] && (want_any || !strcmp(want_kind, "album")))
					suggest(h, SQL_TRY_ALBUMS, query, hint, sizeof hint);
				if (!hint[0] && (want_any || !strcmp(want_kind, "song")))
					suggest(h, sql_try_songs, query, hint, sizeof hint);
				close_db(h);
				if (want_any)
					local_fail("no artist, album, song, playlist or genre matched \"%s\"%s", query, hint);
				local_fail("no %s matched \"%s\"%s", want_kind, query, hint);
			}
		} else {
			/* album, artist, song and albumof */
			const char *want = !strcmp(a, "albumof") ? "song" : a;
			if (!strcmp(want, "album"))
				local_named(h, "album", query, SQL_ALBUMS, SQL_ALL_ALBUMS, SQL_TRY_ALBUMS, SUB_ALBUM, 1);
			else if (!strcmp(want, "artist"))
				local_named(h, "artist", query, sql_artists, sql_all_artists, SQL_TRY_ARTISTS, SUB_ARTIST, 1);
			else
				local_song(h, query, artist[0] ? artist : NULL, album[0] ? album : NULL, 1);
			if (!g_have_subject && allow_catalog &&
			    catalog_resolve(want, query, artist[0] ? artist : NULL,
			                    album[0] ? album : NULL, &g_subject))
				g_have_subject = 1;
			if (!g_have_subject) {
				char hint[512] = "", by[MAX_QUERY + 16] = "", on[MAX_QUERY + 16] = "";
				if (!strcmp(want, "artist")) suggest(h, SQL_TRY_ARTISTS, query, hint, sizeof hint);
				else if (!strcmp(want, "album")) suggest(h, SQL_TRY_ALBUMS, query, hint, sizeof hint);
				else {
					suggest(h, sql_try_songs, query, hint, sizeof hint);
					if (artist[0]) snprintf(by, sizeof by, " by \"%s\"", artist);
					if (album[0]) snprintf(on, sizeof on, " on \"%s\"", album);
				}
				close_db(h);
				local_fail("no %s matched \"%s\"%s%s%s", want, query, by, on, hint);
			}
		}

		/* --play album turns a song subject into the album it is on. */
		if (play_album && !subject_to_album(h, &g_subject, album[0] ? album : NULL)) {
			int song = g_subject.kind == SUB_SONG;
			const char *what = g_subject.kind == SUB_ARTIST ? "an artist"
			                 : g_subject.kind == SUB_PLAYLIST ? "a playlist" : "a genre";
			close_db(h);
			if (song) local_fail("no album found for \"%s\"", g_subject.title);
			local_fail("--play album needs a song or album, not %s", what);
		}
		int shuffle = !strcmp(a, "find") && g_subject.kind == SUB_ARTIST;
		return subject_queue(h, &g_subject, mode, (int)limit, shuffle, as_json);
	} else if (!strcmp(a, "search")) {
		char query[4096] = "";
		long limit = DEFAULT_LIMIT;
		for (int i = 1; i < ac; i++) {
			if (!strcmp(av[i], "--limit")) {
				if (++i >= ac) return usage_error("--limit needs a number");
				char *end = NULL;
				limit = strtol(av[i], &end, 10);
				if (end == av[i] || *end || limit <= 0)
					return usage_error("--limit needs a positive number");
				if (limit > SEARCH_MAX) limit = SEARCH_MAX;
				continue;
			}
			if (av[i][0] == '-' && av[i][1] == '-')
				return usage_error("expected --limit N");
			if (query_add(query, sizeof query, av[i]) != 0)
				return usage_error("query is too long");
		}
		if (!query[0]) return usage_error("search needs a query");
		return cmd_search(query, limit, as_json);
	} else if (!strcmp(a, "volume")) {
		if (ac != 2) return usage_error("volume needs a value between 0.0 and 1.0");
		char *end = NULL;
		double v = strtod(av[1], &end);
		if (end == av[1] || *end != '\0' || !(v >= 0.0 && v <= 1.0))
			return usage_error("volume needs a value between 0.0 and 1.0");
		req.action = "volume";
		arg_num(&args, "value", v);
	} else {
		usage();
		return 64;
	}

	sb_addf(&args, "}");
	if (!owned_args) req.args = args.buf;
	int rc = run_request(&req, as_json);
	free(owned_args);
	return rc;
}
