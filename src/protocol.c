/* protocol.c - see protocol.h and PROTOCOL.md */
#include "protocol.h"

#include <ctype.h>
#include <errno.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/types.h>

const char *proto_strerror(int code)
{
    switch (code) {
    case PROTO_OK:          return "ok";
    case PROTO_EOF:         return "connection closed";
    case PROTO_ERR_IO:      return strerror(errno);
    case PROTO_ERR_TRUNC:   return "connection closed in the middle of a message";
    case PROTO_ERR_TOOLONG: return "message too long";
    case PROTO_ERR_PARSE:   return "malformed message";
    default:                return "unknown error";
    }
}

/* =====================================================================
 * Low level socket I/O
 * ===================================================================== */

int proto_send_all(int fd, const void *buf, size_t len)
{
    const char *p = buf;

    while (len > 0) {
        /* MSG_NOSIGNAL: a closed peer gives EPIPE instead of killing us with SIGPIPE */
        ssize_t n = send(fd, p, len, MSG_NOSIGNAL);
        if (n < 0) {
            if (errno == EINTR)
                continue;               /* interrupted by a signal: just retry */
            return PROTO_ERR_IO;
        }
        p += n;                         /* send() may accept only part of the data */
        len -= (size_t)n;
    }
    return PROTO_OK;
}

int proto_recv_exact(int fd, void *buf, size_t len)
{
    char *p = buf;

    while (len > 0) {
        ssize_t n = recv(fd, p, len, 0);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            return PROTO_ERR_IO;
        }
        if (n == 0)                     /* peer closed before sending all bytes */
            return PROTO_ERR_TRUNC;
        p += n;
        len -= (size_t)n;
    }
    return PROTO_OK;
}

/* One byte per recv(): slow but trivial, and it can never read past the
 * '\n', so raw body bytes after the line stay in the socket for
 * proto_recv_exact().  Lines are short, so the cost does not matter. */
int proto_recv_line(int fd, char *buf, size_t size)
{
    size_t len = 0;

    for (;;) {
        char c;
        ssize_t n = recv(fd, &c, 1, 0);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            return PROTO_ERR_IO;
        }
        if (n == 0)
            return len == 0 ? PROTO_EOF : PROTO_ERR_TRUNC;
        if (c == '\n')
            break;
        if (c == '\0')                  /* would silently cut the string */
            return PROTO_ERR_PARSE;
        if (len + 1 >= size)            /* keep room for the final NUL */
            return PROTO_ERR_TOOLONG;
        buf[len++] = c;
    }
    if (len > 0 && buf[len - 1] == '\r')  /* be friendly to nc / telnet (CRLF) */
        len--;
    buf[len] = '\0';
    return PROTO_OK;
}

/* text is already in buf[0..n-1]; add '\n' and send it in one go */
static int send_line_buf(int fd, char *buf, size_t n)
{
    buf[n] = '\n';
    return proto_send_all(fd, buf, n + 1);
}

int proto_sendf(int fd, const char *fmt, ...)
{
    char buf[PROTO_MAX_LINE + 1];       /* +1: room for '\n' */
    va_list ap;
    int n;

    va_start(ap, fmt);
    n = vsnprintf(buf, PROTO_MAX_LINE, fmt, ap);
    va_end(ap);
    if (n < 0)
        return PROTO_ERR_PARSE;
    if (n >= PROTO_MAX_LINE)            /* vsnprintf had to cut the text */
        return PROTO_ERR_TOOLONG;
    return send_line_buf(fd, buf, (size_t)n);
}

/* =====================================================================
 * Small parsing helpers
 * ===================================================================== */

static const char *skip_spaces(const char *p)
{
    while (*p == ' ')
        p++;
    return p;
}

/* Copies the next space-separated word of *pp into tok and moves *pp behind it.
 * Returns 1 = got a word, 0 = no more words, -1 = word does not fit in tok. */
static int next_token(const char **pp, char *tok, size_t size)
{
    const char *p = skip_spaces(*pp);
    size_t n = 0;

    if (*p == '\0') {
        *pp = p;
        return 0;
    }
    while (*p != '\0' && *p != ' ') {
        if (n + 1 >= size)
            return -1;
        tok[n++] = *p++;
    }
    tok[n] = '\0';
    *pp = p;
    return 1;
}

/* Strict number: digits only (no sign, no spaces, no "12abc"), min <= value <= max. */
static int parse_uint(const char *s, unsigned long min, unsigned long max,
                      unsigned long *out)
{
    char *end;
    unsigned long v;

    if (!isdigit((unsigned char)s[0]))
        return PROTO_ERR_PARSE;
    errno = 0;
    v = strtoul(s, &end, 10);
    if (errno != 0 || *end != '\0' || v < min || v > max)
        return PROTO_ERR_PARSE;
    *out = v;
    return PROTO_OK;
}

/* next word of the line, as a number in [min, max] */
static int need_uint(const char **pp, unsigned long min, unsigned long max,
                     unsigned long *out)
{
    char tok[PROTO_MAX_ID];

    if (next_token(pp, tok, sizeof tok) != 1)
        return PROTO_ERR_PARSE;
    return parse_uint(tok, min, max, out);
}

/* nothing but spaces may follow */
static int need_end(const char *p)
{
    return *skip_spaces(p) == '\0' ? PROTO_OK : PROTO_ERR_PARSE;
}

/* id = 1..31 visible characters, no spaces */
static int valid_id(const char *s)
{
    size_t n = strlen(s);

    if (n == 0 || n >= PROTO_MAX_ID)
        return 0;
    for (; *s != '\0'; s++)
        if (!isgraph((unsigned char)*s))
            return 0;
    return 1;
}

/* command = 1..PROTO_MAX_COMMAND bytes without CR / LF (a message is one line) */
static int valid_command(const char *s)
{
    size_t n = strlen(s);

    return n > 0 && n <= PROTO_MAX_COMMAND && strpbrk(s, "\r\n") == NULL;
}

static int next_id(const char **pp, char *id)
{
    if (next_token(pp, id, PROTO_MAX_ID) != 1 || !valid_id(id))
        return PROTO_ERR_PARSE;
    return PROTO_OK;
}

static const char *const kind_names[] = { "exit", "timeout", "signal", "cancelled" };
#define KIND_COUNT ((int)(sizeof kind_names / sizeof kind_names[0]))

/* =====================================================================
 * Parsing: one function per message
 * ===================================================================== */

/* p points behind the word "submit".  Format:  "<command>" <timeout> [priority]
 * The command is everything between the FIRST quote and the LAST quote of the
 * line, so spaces and quotes inside it need no escaping. */
static int parse_submit(const char *p, message_t *m)
{
    const char *close;
    size_t len;
    unsigned long v;
    char tok[PROTO_MAX_ID];
    int t;

    p = skip_spaces(p);
    if (*p != '"')
        return PROTO_ERR_PARSE;
    close = strrchr(p, '"');
    if (close == p)                     /* only one quote in the line */
        return PROTO_ERR_PARSE;
    len = (size_t)(close - p - 1);
    if (len == 0 || len > PROTO_MAX_COMMAND)
        return PROTO_ERR_PARSE;
    memcpy(m->command, p + 1, len);
    m->command[len] = '\0';
    if (!valid_command(m->command))
        return PROTO_ERR_PARSE;

    p = close + 1;
    if (*p != ' ')                      /* "cmd"30 is not allowed */
        return PROTO_ERR_PARSE;
    if (need_uint(&p, PROTO_MIN_TIMEOUT, PROTO_MAX_TIMEOUT, &v) != PROTO_OK)
        return PROTO_ERR_PARSE;
    m->timeout = (int)v;

    t = next_token(&p, tok, sizeof tok);        /* optional priority */
    if (t < 0)
        return PROTO_ERR_PARSE;
    if (t == 1) {
        if (parse_uint(tok, 0, PROTO_MAX_PRIORITY, &v) != PROTO_OK)
            return PROTO_ERR_PARSE;
        m->priority = (int)v;
    }
    if (need_end(p) != PROTO_OK)
        return PROTO_ERR_PARSE;
    m->type = MSG_SUBMIT;
    return PROTO_OK;
}

/* status / cancel / fetch / kill: just "<verb> <id>" */
static int parse_id_only(const char *p, message_t *m, msg_type_t type)
{
    if (next_id(&p, m->id) != PROTO_OK || need_end(p) != PROTO_OK)
        return PROTO_ERR_PARSE;
    m->type = type;
    return PROTO_OK;
}

static int parse_register(const char *p, message_t *m)
{
    unsigned long v;

    if (need_uint(&p, 1, PROTO_MAX_SLOTS, &v) != PROTO_OK || need_end(p) != PROTO_OK)
        return PROTO_ERR_PARSE;
    m->slots = (int)v;
    m->type = MSG_REGISTER;
    return PROTO_OK;
}

/* run <id> <timeout> <command...>   (command = rest of the line, verbatim) */
static int parse_run(const char *p, message_t *m)
{
    unsigned long v;

    if (next_id(&p, m->id) != PROTO_OK)
        return PROTO_ERR_PARSE;
    if (need_uint(&p, PROTO_MIN_TIMEOUT, PROTO_MAX_TIMEOUT, &v) != PROTO_OK)
        return PROTO_ERR_PARSE;
    m->timeout = (int)v;
    if (*p != ' ')                      /* exactly one space, then the command */
        return PROTO_ERR_PARSE;
    p++;
    if (!valid_command(p))
        return PROTO_ERR_PARSE;
    strcpy(m->command, p);              /* safe: valid_command checked the length */
    m->type = MSG_RUN;
    return PROTO_OK;
}

/* result <id> <exit|timeout|signal|cancelled> <value> <body_len> */
static int parse_result(const char *p, message_t *m)
{
    char tok[PROTO_MAX_ID];
    unsigned long v;
    int k;

    if (next_id(&p, m->id) != PROTO_OK)
        return PROTO_ERR_PARSE;
    if (next_token(&p, tok, sizeof tok) != 1)
        return PROTO_ERR_PARSE;
    for (k = 0; k < KIND_COUNT; k++)
        if (strcmp(tok, kind_names[k]) == 0)
            break;
    if (k == KIND_COUNT)
        return PROTO_ERR_PARSE;
    m->kind = (result_kind_t)k;
    if (need_uint(&p, 0, 255, &v) != PROTO_OK)
        return PROTO_ERR_PARSE;
    m->value = (int)v;
    if (need_uint(&p, 0, PROTO_MAX_BODY, &v) != PROTO_OK)
        return PROTO_ERR_PARSE;
    m->body_len = (size_t)v;
    if (need_end(p) != PROTO_OK)
        return PROTO_ERR_PARSE;
    m->type = MSG_RESULT;
    return PROTO_OK;
}

int proto_parse_message(const char *line, message_t *m)
{
    char verb[PROTO_MAX_ID];
    const char *p = line;

    memset(m, 0, sizeof *m);
    if (next_token(&p, verb, sizeof verb) != 1)
        return PROTO_ERR_PARSE;

    if (strcmp(verb, "submit") == 0)   return parse_submit(p, m);
    if (strcmp(verb, "status") == 0)   return parse_id_only(p, m, MSG_STATUS);
    if (strcmp(verb, "cancel") == 0)   return parse_id_only(p, m, MSG_CANCEL);
    if (strcmp(verb, "fetch") == 0)    return parse_id_only(p, m, MSG_FETCH);
    if (strcmp(verb, "kill") == 0)     return parse_id_only(p, m, MSG_KILL);
    if (strcmp(verb, "register") == 0) return parse_register(p, m);
    if (strcmp(verb, "run") == 0)      return parse_run(p, m);
    if (strcmp(verb, "result") == 0)   return parse_result(p, m);
    return PROTO_ERR_PARSE;             /* unknown verb */
}

/* =====================================================================
 * Formatting
 * ===================================================================== */

static const char *id_only_verb(msg_type_t type)
{
    switch (type) {
    case MSG_STATUS: return "status";
    case MSG_CANCEL: return "cancel";
    case MSG_FETCH:  return "fetch";
    case MSG_KILL:   return "kill";
    default:         return NULL;
    }
}

static int timeout_ok(int t)
{
    return t >= PROTO_MIN_TIMEOUT && t <= PROTO_MAX_TIMEOUT;
}

int proto_format_message(const message_t *m, char *buf, size_t size)
{
    const char *verb = id_only_verb(m->type);
    int n;

    if (verb != NULL) {
        if (!valid_id(m->id))
            return PROTO_ERR_PARSE;
        n = snprintf(buf, size, "%s %s", verb, m->id);
    } else {
        switch (m->type) {
        case MSG_SUBMIT:
            if (!valid_command(m->command) || !timeout_ok(m->timeout) ||
                m->priority < 0 || m->priority > PROTO_MAX_PRIORITY)
                return PROTO_ERR_PARSE;
            n = snprintf(buf, size, "submit \"%s\" %d %d",
                         m->command, m->timeout, m->priority);
            break;
        case MSG_REGISTER:
            if (m->slots < 1 || m->slots > PROTO_MAX_SLOTS)
                return PROTO_ERR_PARSE;
            n = snprintf(buf, size, "register %d", m->slots);
            break;
        case MSG_RUN:
            if (!valid_id(m->id) || !timeout_ok(m->timeout) ||
                !valid_command(m->command))
                return PROTO_ERR_PARSE;
            n = snprintf(buf, size, "run %s %d %s", m->id, m->timeout, m->command);
            break;
        case MSG_RESULT:
            if (!valid_id(m->id) || (int)m->kind < 0 || (int)m->kind >= KIND_COUNT ||
                m->value < 0 || m->value > 255 || m->body_len > PROTO_MAX_BODY)
                return PROTO_ERR_PARSE;
            n = snprintf(buf, size, "result %s %s %d %zu",
                         m->id, kind_names[m->kind], m->value, m->body_len);
            break;
        default:
            return PROTO_ERR_PARSE;
        }
    }
    if (n < 0 || (size_t)n >= size)     /* snprintf cut the text */
        return PROTO_ERR_TOOLONG;
    return PROTO_OK;
}

int proto_send_message(int fd, const message_t *m)
{
    char line[PROTO_MAX_LINE + 1];
    int rc = proto_format_message(m, line, PROTO_MAX_LINE);

    if (rc != PROTO_OK)
        return rc;
    return send_line_buf(fd, line, strlen(line));
}

/* =====================================================================
 * Length-prefixed bodies
 * ===================================================================== */

int proto_send_ok_body(int fd, const void *data, size_t len)
{
    int rc;

    if (len > PROTO_MAX_BODY)
        return PROTO_ERR_TOOLONG;
    rc = proto_sendf(fd, "OK %zu", len);        /* header first ... */
    if (rc != PROTO_OK)
        return rc;
    return proto_send_all(fd, data, len);       /* ... then exactly len raw bytes */
}

int proto_parse_ok_len(const char *line, size_t *len)
{
    char tok[PROTO_MAX_ID];
    const char *p = line;
    unsigned long v;

    if (next_token(&p, tok, sizeof tok) != 1 || strcmp(tok, "OK") != 0)
        return PROTO_ERR_PARSE;
    if (need_uint(&p, 0, PROTO_MAX_BODY, &v) != PROTO_OK || need_end(p) != PROTO_OK)
        return PROTO_ERR_PARSE;
    *len = (size_t)v;
    return PROTO_OK;
}

int proto_recv_body(int fd, size_t len, char **out)
{
    char *buf;
    int rc;

    if (len > PROTO_MAX_BODY)                   /* never trust a length from the net */
        return PROTO_ERR_TOOLONG;
    buf = malloc(len + 1);
    if (buf == NULL) {
        errno = ENOMEM;
        return PROTO_ERR_IO;
    }
    rc = proto_recv_exact(fd, buf, len);
    if (rc != PROTO_OK) {
        free(buf);
        return rc;
    }
    buf[len] = '\0';
    *out = buf;
    return PROTO_OK;
}
