/*
 * protocol.h - wire protocol shared by client, server and worker (team T12).
 *
 * Every message is ONE text line ending in '\n'.  Only the output body of
 * "fetch" (server -> client) and "result" (worker -> server) is raw bytes,
 * and it is always announced by a length in the line before it.
 * See PROTOCOL.md for the full message table.
 */
#ifndef PROTOCOL_H
#define PROTOCOL_H

#include <stddef.h>

/* ---------- limits (change here, nowhere else) ---------- */
#define PROTO_TEAM          "T12"             /* job id = PROTO_TEAM "-" number */
#define PROTO_MAX_LINE      4096              /* line buffer size, '\n' not stored */
#define PROTO_MAX_ID        32                /* id buffer size (31 chars + NUL) */
#define PROTO_MAX_COMMAND   2048              /* longest job command in bytes */
#define PROTO_MAX_BODY      (16u * 1024u * 1024u) /* longest job output we accept */
#define PROTO_MIN_TIMEOUT   1                 /* seconds */
#define PROTO_MAX_TIMEOUT   86400             /* seconds (one day) */
#define PROTO_MAX_PRIORITY  9                 /* priority is 0..9 */
#define PROTO_MAX_SLOTS     1024              /* worker slots K */

/* ---------- return codes: 0 = success, negative = failure ---------- */
enum {
    PROTO_OK          = 0,
    PROTO_EOF         = -1, /* peer closed cleanly, nothing was read */
    PROTO_ERR_IO      = -2, /* read/send failed, errno is set (EPIPE, ECONNRESET...) */
    PROTO_ERR_TRUNC   = -3, /* peer closed in the middle of a message */
    PROTO_ERR_TOOLONG = -4, /* line or body bigger than our limits */
    PROTO_ERR_PARSE   = -5  /* text is not a valid message */
};

const char *proto_strerror(int code);

/* ---------- low level socket I/O (blocking sockets) ---------- */

/* Sends exactly len bytes (loops over partial sends, retries on EINTR).
 * Never raises SIGPIPE: a closed peer gives PROTO_ERR_IO with errno == EPIPE. */
int proto_send_all(int fd, const void *buf, size_t len);

/* Reads exactly len bytes.  EOF before len bytes -> PROTO_ERR_TRUNC. */
int proto_recv_exact(int fd, void *buf, size_t len);

/* Reads one line into buf (capacity size, includes the NUL).  '\n' and a
 * trailing '\r' are removed.  Returns PROTO_EOF if the peer closed before the
 * first byte, PROTO_ERR_TRUNC if it closed mid-line, PROTO_ERR_TOOLONG if the
 * line does not fit, PROTO_ERR_PARSE if the line contains a NUL byte.
 * After TOOLONG / PARSE the stream is out of sync: close the connection. */
int proto_recv_line(int fd, char *buf, size_t size);

/* Sends one line built with printf-style formatting; '\n' is appended.
 * The formatted text must not contain '\n'. */
int proto_sendf(int fd, const char *fmt, ...) __attribute__((format(printf, 2, 3)));

/* ---------- length-prefixed bodies ---------- */

/* Server -> client "fetch" success reply: sends "OK <len>\n" then len raw bytes. */
int proto_send_ok_body(int fd, const void *data, size_t len);

/* Parses a line "OK <len>"; PROTO_ERR_PARSE for anything else
 * (so the same call tells "OK 123" apart from "NOT FINISHED" / "UNKNOWN"). */
int proto_parse_ok_len(const char *line, size_t *len);

/* Reads len body bytes into a new malloc'ed, NUL-terminated buffer (the NUL is
 * only a convenience; the data may contain NULs, use len).  Caller free()s it.
 * len > PROTO_MAX_BODY -> PROTO_ERR_TOOLONG. */
int proto_recv_body(int fd, size_t len, char **out);

/* ---------- messages that are parsed / formatted ---------- */

typedef enum {
    MSG_SUBMIT,   /* client -> server: submit "<command>" <timeout> [priority] */
    MSG_STATUS,   /* client -> server: status <id> */
    MSG_CANCEL,   /* client -> server: cancel <id> */
    MSG_FETCH,    /* client -> server: fetch <id> */
    MSG_REGISTER, /* worker -> server: register <slots> */
    MSG_RUN,      /* server -> worker: run <id> <timeout> <command> */
    MSG_KILL,     /* server -> worker: kill <id> */
    MSG_RESULT    /* worker -> server: result <id> <kind> <value> <len> + body */
} msg_type_t;

typedef enum {
    RES_EXIT,      /* process exited, value = exit code          */
    RES_TIMEOUT,   /* worker killed it because timeout expired   */
    RES_SIGNAL,    /* process died from a signal, value = number */
    RES_CANCELLED  /* worker killed it after a "kill" message    */
} result_kind_t;

/* One struct for every message; only the fields named in the comments of
 * msg_type_t / PROTOCOL.md are meaningful for a given type. */
typedef struct {
    msg_type_t    type;
    char          id[PROTO_MAX_ID];
    char          command[PROTO_MAX_COMMAND + 1];
    int           timeout;   /* SUBMIT, RUN */
    int           priority;  /* SUBMIT (0 if omitted) */
    int           slots;     /* REGISTER */
    result_kind_t kind;      /* RESULT */
    int           value;     /* RESULT: exit code / signal number, else 0 */
    size_t        body_len;  /* RESULT: number of raw bytes that follow the line */
} message_t;

/* Parses one line (without '\n').  PROTO_OK or PROTO_ERR_PARSE.
 * It accepts requests of ALL directions; the caller checks that the
 * type is allowed on this connection. */
int proto_parse_message(const char *line, message_t *m);

/* Writes the text of m (no '\n') into buf.  PROTO_OK, PROTO_ERR_PARSE if a
 * field is invalid (bad id, command with CR/LF, number out of range) or
 * PROTO_ERR_TOOLONG if buf is too small. */
int proto_format_message(const message_t *m, char *buf, size_t size);

/* proto_format_message + '\n' + proto_send_all.  For MSG_RESULT only the line
 * is sent: the caller then sends body_len bytes with proto_send_all. */
int proto_send_message(int fd, const message_t *m);

#endif /* PROTOCOL_H */
