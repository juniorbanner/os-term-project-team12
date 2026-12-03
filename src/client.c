/*
 * client.c - command line client of the T12 job runner.
 *
 *   ./client <server-host> <server-port> <verb> [args...]
 *   verbs: submit "<command>" <timeout> [priority] | status <id> | cancel <id> | fetch <id>
 *
 * All network / protocol work is done by protocol.c; this file only checks
 * arguments, sends ONE request, reads ONE reply and turns it into stdout/stderr + exit code.
 */
#include "protocol.h"

#include <ctype.h>
#include <errno.h>
#include <netdb.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>

/* ---------- exit codes (change them here) ---------- */
enum {
    RC_OK         = 0,
    RC_FAIL       = 1,  /* cancel: ALREADY FINISHED, fetch: NOT FINISHED */
    RC_UNKNOWN    = 2,  /* server does not know the id */
    RC_NO_CONNECT = 3,  /* cannot connect to the server */
    RC_USAGE      = 4,  /* bad command line / bad argument (nothing was sent) */
    RC_PROTOCOL   = 5   /* connection lost, server error, unexpected reply */
};

/* =====================================================================
 * Argument checking
 * ===================================================================== */

static int usage(void)
{
    fprintf(stderr,
            "usage: client <server-host> <server-port> <verb> [args...]\n"
            "  submit \"<command>\" <timeout> [priority]\n"
            "  status <id>\n"
            "  cancel <id>\n"
            "  fetch <id>\n");
    return RC_USAGE;
}

/* digits only (no sign, no spaces, no "12abc"), min <= value <= max */
static int parse_int(const char *s, long min, long max, long *out)
{
    char *end;
    long v;

    if (!isdigit((unsigned char)s[0]))
        return -1;
    errno = 0;
    v = strtol(s, &end, 10);
    if (errno != 0 || *end != '\0' || v < min || v > max)
        return -1;
    *out = v;
    return 0;
}

static int valid_id_arg(const char *s)
{
    size_t n = strlen(s);

    if (n == 0 || n >= PROTO_MAX_ID)
        return 0;
    for (; *s != '\0'; s++)
        if (!isgraph((unsigned char)*s))
            return 0;
    return 1;
}

/* submit "<command>" <timeout> [priority]   (args = argv after the verb) */
static int build_submit(int nargs, char **args, message_t *req)
{
    const char *cmd;
    size_t len;
    long v;

    if (nargs != 2 && nargs != 3)
        return usage();
    cmd = args[0];
    len = strlen(cmd);
    if (len == 0 || len > PROTO_MAX_COMMAND) {
        fprintf(stderr, "client: command must be 1..%d bytes\n", PROTO_MAX_COMMAND);
        return RC_USAGE;
    }
    if (strpbrk(cmd, "\r\n") != NULL) {
        fprintf(stderr, "client: command must not contain a line break\n");
        return RC_USAGE;
    }
    if (parse_int(args[1], PROTO_MIN_TIMEOUT, PROTO_MAX_TIMEOUT, &v) != 0) {
        fprintf(stderr, "client: timeout must be an integer from %d to %d\n",
                PROTO_MIN_TIMEOUT, PROTO_MAX_TIMEOUT);
        return RC_USAGE;
    }
    req->timeout = (int)v;
    if (nargs == 3) {                               /* optional priority, default 0 */
        if (parse_int(args[2], 0, PROTO_MAX_PRIORITY, &v) != 0) {
            fprintf(stderr, "client: priority must be an integer from 0 to %d\n",
                    PROTO_MAX_PRIORITY);
            return RC_USAGE;
        }
        req->priority = (int)v;
    }
    memcpy(req->command, cmd, len + 1);             /* length checked above */
    req->type = MSG_SUBMIT;
    return RC_OK;
}

/* status / cancel / fetch <id> */
static int build_id_request(int nargs, char **args, msg_type_t type, message_t *req)
{
    if (nargs != 1)
        return usage();
    if (!valid_id_arg(args[0])) {
        fprintf(stderr, "client: invalid id\n");
        return RC_USAGE;
    }
    strcpy(req->id, args[0]);                       /* length checked by valid_id_arg */
    req->type = type;
    return RC_OK;
}

/* Turns argv[3...] into a message_t.  Returns RC_OK or RC_USAGE. */
static int build_request(int argc, char **argv, message_t *req)
{
    const char *verb = argv[3];
    int nargs = argc - 4;
    char **args = argv + 4;

    memset(req, 0, sizeof *req);
    if (strcmp(verb, "submit") == 0) return build_submit(nargs, args, req);
    if (strcmp(verb, "status") == 0) return build_id_request(nargs, args, MSG_STATUS, req);
    if (strcmp(verb, "cancel") == 0) return build_id_request(nargs, args, MSG_CANCEL, req);
    if (strcmp(verb, "fetch") == 0)  return build_id_request(nargs, args, MSG_FETCH, req);
    return usage();
}

/* =====================================================================
 * Networking
 * ===================================================================== */

/* Returns a connected socket or -1. */
static int connect_to(const char *host, const char *port)
{
    struct addrinfo hints, *list, *ai;
    int fd = -1;

    memset(&hints, 0, sizeof hints);
    hints.ai_family = AF_UNSPEC;            /* IPv4 or IPv6 */
    hints.ai_socktype = SOCK_STREAM;        /* TCP */
    if (getaddrinfo(host, port, &hints, &list) != 0)
        return -1;
    for (ai = list; ai != NULL; ai = ai->ai_next) {     /* try every address */
        fd = socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
        if (fd < 0)
            continue;
        if (connect(fd, ai->ai_addr, ai->ai_addrlen) == 0)
            break;
        close(fd);
        fd = -1;
    }
    freeaddrinfo(list);
    return fd;
}

/* Prints why a protocol call failed.  This is where the client reacts to a
 * dropped connection: PROTO_EOF / PROTO_ERR_TRUNC come from protocol.c. */
static int report_error(const char *what, int rc)
{
    if (rc == PROTO_EOF)
        fprintf(stderr, "client: server closed the connection (%s)\n", what);
    else if (rc == PROTO_ERR_TRUNC)
        fprintf(stderr, "client: connection lost in the middle of a message (%s)\n", what);
    else
        fprintf(stderr, "client: %s: %s\n", what, proto_strerror(rc));
    return RC_PROTOCOL;
}

static int bad_reply(const char *line)
{
    fprintf(stderr, "client: unexpected reply from server: %s\n", line);
    return RC_PROTOCOL;
}

/* Sends req, reads the one-line reply into line.  A server "ERR ..." reply is
 * turned into an error here, so the handlers below never see it. */
static int exchange(int fd, const message_t *req, char *line, size_t size)
{
    int rc = proto_send_message(fd, req);

    if (rc != PROTO_OK)
        return report_error("sending request", rc);
    rc = proto_recv_line(fd, line, size);
    if (rc != PROTO_OK)
        return report_error("reading reply", rc);
    if (strcmp(line, "ERR") == 0 || strncmp(line, "ERR ", 4) == 0) {
        fprintf(stderr, "client: server: %s\n", line);
        return RC_PROTOCOL;
    }
    return RC_OK;
}

/* =====================================================================
 * One handler per verb
 * ===================================================================== */

/* submit: the reply is just the new id; print it and nothing else */
static int handle_submit(int fd, const message_t *req)
{
    char line[PROTO_MAX_LINE];
    int rc = exchange(fd, req, line, sizeof line);

    if (rc != RC_OK)
        return rc;
    if (line[0] == '\0' || strchr(line, ' ') != NULL)   /* an id has no spaces */
        return bad_reply(line);
    printf("%s\n", line);
    return RC_OK;
}

/* status and cancel share one table-driven handler: server reply -> exit code.
 * is_prefix=1 means the reply is "<text><something>" (e.g. "DONE 0"). */
typedef struct {
    const char *text;
    int         is_prefix;
    int         exit_code;
} reply_rule_t;

static const reply_rule_t status_rules[] = {
    { "QUEUED",         0, RC_OK },
    { "RUNNING",        0, RC_OK },
    { "DONE ",          1, RC_OK },
    { "KILLED TIMEOUT", 0, RC_OK },
    { "KILLED SIGNAL ", 1, RC_OK },
    { "CANCELLED",      0, RC_OK },
    { "UNKNOWN",        0, RC_UNKNOWN }
};

static const reply_rule_t cancel_rules[] = {
    { "CANCELLED",        0, RC_OK },
    { "ALREADY FINISHED", 0, RC_FAIL },
    { "UNKNOWN",          0, RC_UNKNOWN }
};

#define COUNT(a) ((int)(sizeof (a) / sizeof (a)[0]))

static const reply_rule_t *find_rule(const reply_rule_t *rules, int n, const char *line)
{
    int i;

    for (i = 0; i < n; i++) {
        size_t len = strlen(rules[i].text);
        if (rules[i].is_prefix ? (strncmp(line, rules[i].text, len) == 0 && line[len] != '\0')
                               : strcmp(line, rules[i].text) == 0)
            return &rules[i];
    }
    return NULL;
}

/* prints "<id> <reply>" to stdout, returns the rule's exit code */
static int handle_with_rules(int fd, const message_t *req,
                             const reply_rule_t *rules, int n)
{
    char line[PROTO_MAX_LINE];
    const reply_rule_t *rule;
    int rc = exchange(fd, req, line, sizeof line);

    if (rc != RC_OK)
        return rc;
    rule = find_rule(rules, n, line);
    if (rule == NULL)
        return bad_reply(line);
    printf("%s %s\n", req->id, line);
    return rule->exit_code;
}

/* fetch: "OK <len>" + raw bytes -> stdout; NOT FINISHED / UNKNOWN -> stderr only */
static int handle_fetch(int fd, const message_t *req)
{
    char line[PROTO_MAX_LINE];
    char *body = NULL;
    size_t len;
    int rc = exchange(fd, req, line, sizeof line);

    if (rc != RC_OK)
        return rc;

    if (proto_parse_ok_len(line, &len) == PROTO_OK) {
        int prc = proto_recv_body(fd, len, &body);
        if (prc != PROTO_OK)
            return report_error("reading job output", prc);
        /* fwrite, not printf: the output may contain NUL bytes and no final '\n' */
        if ((len > 0 && fwrite(body, 1, len, stdout) != len) || fflush(stdout) != 0) {
            fprintf(stderr, "client: cannot write to stdout\n");
            rc = RC_PROTOCOL;
        } else {
            rc = RC_OK;
        }
        free(body);
        return rc;
    }
    if (strcmp(line, "NOT FINISHED") == 0) {
        fprintf(stderr, "%s NOT FINISHED\n", req->id);
        return RC_FAIL;
    }
    if (strcmp(line, "UNKNOWN") == 0) {
        fprintf(stderr, "%s UNKNOWN\n", req->id);
        return RC_UNKNOWN;
    }
    return bad_reply(line);
}

static int run_command(int fd, const message_t *req)
{
    switch (req->type) {
    case MSG_SUBMIT: return handle_submit(fd, req);
    case MSG_STATUS: return handle_with_rules(fd, req, status_rules, COUNT(status_rules));
    case MSG_CANCEL: return handle_with_rules(fd, req, cancel_rules, COUNT(cancel_rules));
    case MSG_FETCH:  return handle_fetch(fd, req);
    default:         return usage();
    }
}

/* =====================================================================
 * main: single exit path, so the socket is always closed
 * ===================================================================== */

int main(int argc, char **argv)
{
    message_t req;
    long port;
    int fd, rc;

    if (argc < 4)
        return usage();
    if (parse_int(argv[2], 1, 65535, &port) != 0) {
        fprintf(stderr, "client: invalid port\n");
        return RC_USAGE;
    }
    rc = build_request(argc, argv, &req);       /* validate BEFORE connecting */
    if (rc != RC_OK)
        return rc;

    fd = connect_to(argv[1], argv[2]);
    if (fd < 0) {
        fprintf(stderr, "client: cannot connect to %s:%s\n", argv[1], argv[2]);
        return RC_NO_CONNECT;
    }
    rc = run_command(fd, &req);
    close(fd);
    return rc;
}
