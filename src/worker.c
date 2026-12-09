#include <errno.h>
#include <sys/wait.h>
#include "protocol.h"
#include <netdb.h>
#include <sys/socket.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static int connect_to_server(const char *host, const char *port)
{
    struct addrinfo hints = {
        .ai_family = AF_UNSPEC,
        .ai_socktype = SOCK_STREAM
    };
    struct addrinfo *addresses;

    if (getaddrinfo(host, port, &hints, &addresses) != 0)
        return -1;

    int fd = -1;
    for (struct addrinfo *addr = addresses; addr != NULL; addr = addr->ai_next) {
        fd = socket(addr->ai_family, addr->ai_socktype, addr->ai_protocol);
        if (fd == -1)
            continue;

        if (connect(fd, addr->ai_addr, addr->ai_addrlen) == 0)
            break;

        close(fd);
        fd = -1;
    }

    freeaddrinfo(addresses);
    return fd;
}

static int run_job(int fd, const message_t *run)
{
    char *output = malloc(PROTO_MAX_BODY);
    if (output == NULL)
        return -1;

    int pipe_fd[2];
    if (pipe(pipe_fd) == -1) {
        free(output);
        return -1;
    }

    pid_t pid = fork();
    if (pid == -1) {
        close(pipe_fd[0]);
        close(pipe_fd[1]);
        free(output);
        return -1;
    }

    if (pid == 0) {
        close(pipe_fd[0]);
        close(fd);

        if (setpgid(0, 0) == -1)
            _exit(127);
        if (dup2(pipe_fd[1], STDOUT_FILENO) == -1)
            _exit(127);
        if (dup2(pipe_fd[1], STDERR_FILENO) == -1)
            _exit(127);

        close(pipe_fd[1]);
        execl("/bin/sh", "sh", "-c", run->command, (char *)NULL);
        _exit(127);
    }

    close(pipe_fd[1]);

    size_t length = 0;
    int read_failed = 0;
    char chunk[4096];

    for (;;) {
        ssize_t received = read(pipe_fd[0], chunk, sizeof chunk);
        if (received == 0)
            break;
        if (received < 0) {
            if (errno == EINTR)
                continue;
            read_failed = 1;
            break;
        }

        size_t keep = (size_t)received;
        if (keep > PROTO_MAX_BODY - length)
            keep = PROTO_MAX_BODY - length;

        memcpy(output + length, chunk, keep);
        length += keep;
    }

    close(pipe_fd[0]);

    int status;
    pid_t waited;
    do {
        waited = waitpid(pid, &status, 0);
    } while (waited == -1 && errno == EINTR);

    if (read_failed || waited == -1) {
        free(output);
        return -1;
    }

    message_t result = {
        .type = MSG_RESULT,
        .body_len = length
    };
    snprintf(result.id, sizeof result.id, "%s", run->id);

    if (WIFEXITED(status)) {
        result.kind = RES_EXIT;
        result.value = WEXITSTATUS(status);
    } else {
        result.kind = RES_SIGNAL;
        result.value = WTERMSIG(status);
    }

    int rc = proto_send_message(fd, &result);
    if (rc == PROTO_OK && length > 0)
        rc = proto_send_all(fd, output, length);

    free(output);
    return rc;
}

int main(int argc, char **argv)
{
    setvbuf(stdout, NULL, _IOLBF, 0);

    if (argc < 3 || argc > 4) {
        fprintf(stderr, "usage: %s <server-host> <server-port> [K]\n", argv[0]);
        return 1;
    }

    int slots = 1;
    if (argc == 4) {
        char *end;
        long value = strtol(argv[3], &end, 10);
        if (end == argv[3] || *end != '\0' || 
            value < 1 || value > PROTO_MAX_SLOTS) {
            fprintf(stderr, "worker: invalid K\n");
            return 1;
        }
        slots = (int)value;
    }

    int fd = connect_to_server(argv[1], argv[2]);
    if (fd == -1) {
        fprintf(stderr, "worker: cannot connect to %s:%s\n", argv[1], argv[2]);
        return 1;
    }

    printf("worker: connected to %s:%s, K=%d\n", argv[1], argv[2], slots);

    char line[PROTO_MAX_LINE + 1];
    if (proto_sendf(fd, "register %d", slots) != PROTO_OK || 
        proto_recv_line(fd, line, sizeof line) != PROTO_OK || 
        strcmp(line, "OK") != 0) {
        fprintf(stderr, "worker: registration failed\n");
        close(fd);
        return 1;
    }

    while (proto_recv_line(fd, line, sizeof line) == PROTO_OK) {
        message_t msg;
        if (proto_parse_message(line, &msg) != PROTO_OK) {
            fprintf(stderr, "worker: invalid server message\n");
            break;
        }

        if (msg.type != MSG_RUN) {
            fprintf(stderr, "worker: expected a run message\n");
            break;
        }

        if (run_job(fd, &msg) != PROTO_OK) {
            fprintf(stderr, "worker: could not run job or send result\n");
            break;
        }
    }

    close(fd);
    return 0;
}
