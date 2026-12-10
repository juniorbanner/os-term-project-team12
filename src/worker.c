#define _GNU_SOURCE
#include <fcntl.h>
#include <pthread.h>
#include <stdatomic.h>
#include <errno.h>
#include <sys/wait.h>
#include "protocol.h"
#include <netdb.h>
#include <sys/socket.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <poll.h>
#include <signal.h>
#include <stdint.h>
#include <time.h>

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

static int64_t monotonic_ms(void)
{
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    return (int64_t)now.tv_sec * 1000 + now.tv_nsec / 1000000;
}

static pthread_mutex_t result_send_lock = PTHREAD_MUTEX_INITIALIZER;

static atomic_int shutdown_requested = 0;

static void *wait_for_shutdown(void *arg)
{
    int fd = *(int *)arg;
    sigset_t signals;
    int signal_number;

    sigemptyset(&signals);
    sigaddset(&signals, SIGTERM);

    if (sigwait(&signals, &signal_number) == 0) {
        alarm(2);
        atomic_store(&shutdown_requested, 1);
        shutdown(fd, SHUT_RD);
    }

    return NULL;
}

struct job_task {
    int fd;
    message_t run;
    atomic_int cancel_requested;
    atomic_int finished;
};

static int run_job(struct job_task *task)
{
    int fd = task->fd;
    const message_t *run = &task->run;
    char *output = malloc(PROTO_MAX_BODY);
    if (output == NULL)
        return -1;

    int pipe_fd[2];
    if (pipe2(pipe_fd, O_CLOEXEC) == -1) {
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
    int timed_out = 0;
    int cancelled = 0;
    int pipe_open = 1;
    int status;
    pid_t waited = 0;
    char chunk[4096];

    int64_t deadline = monotonic_ms() + (int64_t)run->timeout * 1000;

    /* The child also calls setpgid(). Doing it here closes the startup race. */
    (void)setpgid(pid, pid);

    while (pipe_open || waited == 0) {
        if (!pipe_open || timed_out) {
            if (waited == 0) {
                waited = waitpid(pid, &status, WNOHANG);
                if (waited == -1 && errno == EINTR) {
                    waited = 0;
                    continue;
                }
                if (waited == -1)
                    break;
            }
            if (!pipe_open && waited == pid)
                break;
        }

        int64_t remaining = deadline - monotonic_ms();
        if (!timed_out && !cancelled) {
            if (atomic_load(&shutdown_requested) ||
		atomic_load(&task->cancel_requested)) {
                cancelled = 1;
                (void)kill(-pid, SIGKILL);
            } else if (remaining <= 0) {
                timed_out = 1;
                (void)kill(-pid, SIGKILL);
            }
        }

        int delay = 50;
        if (!timed_out && !cancelled && remaining < delay)
            delay = (int)remaining;

        struct pollfd input = { .fd = pipe_fd[0], .events = POLLIN };
        int ready = poll(&input, pipe_open ? 1 : 0, delay);

        if (ready == -1 && errno == EINTR)
            continue;
        if (ready < 0)
            break;
        if (ready == 0)
            continue;

        ssize_t received = read(pipe_fd[0], chunk, sizeof chunk);
        if (received < 0 && errno == EINTR)
            continue;
        if (received < 0)
            break;
        if (received == 0) {
            pipe_open = 0;
            continue;
        }

        size_t keep = (size_t)received;
        if (keep > PROTO_MAX_BODY - length)
            keep = PROTO_MAX_BODY - length;
        memcpy(output + length, chunk, keep);
        length += keep;
    }

    close(pipe_fd[0]);

    if (waited != pid) {
        (void)kill(-pid, SIGKILL);
        while (waitpid(pid, &status, 0) == -1 && errno == EINTR) {
        }
        free(output);
        return -1;
    }

    message_t result = {
        .type = MSG_RESULT,
        .body_len = length
    };
    snprintf(result.id, sizeof result.id, "%s", run->id);

    if (cancelled && atomic_load(&shutdown_requested)) {
        result.kind = RES_SIGNAL;
        result.value = SIGKILL;
    } else if (cancelled) {
        result.kind = RES_CANCELLED;
        result.value = 0;
    } else if (timed_out) {
	result.kind = RES_TIMEOUT;
	result.value = 0;
    } else if (WIFEXITED(status)) {
        result.kind = RES_EXIT;
        result.value = WEXITSTATUS(status);
    } else {
        result.kind = RES_SIGNAL;
        result.value = WTERMSIG(status);
    }

    pthread_mutex_lock(&result_send_lock);
    atomic_store(&task->finished, 1);
    int rc = proto_send_message(fd, &result);
    if (rc == PROTO_OK && length > 0)
        rc = proto_send_all(fd, output, length);
    pthread_mutex_unlock(&result_send_lock);

    free(output);
    return rc;
}

static void *job_thread(void *arg)
{
    struct job_task *task = arg;

    if (run_job(task) != PROTO_OK) {
        fprintf(stderr, "worker: could not run job or send result\n");
        shutdown(task->fd, SHUT_RDWR);
    }
   return NULL;
}

int main(int argc, char **argv)
{
    setvbuf(stdout, NULL, _IOLBF, 0);

    sigset_t signals;
    sigemptyset(&signals);
    sigaddset(&signals, SIGTERM);

    if (pthread_sigmask(SIG_BLOCK, &signals, NULL) != 0) {
        fprintf(stderr, "worker: could not block SIGTERM\n");
        return 1;
    }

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

    struct worker_slot {
        struct job_task task;
        pthread_t thread;
        int started;
    };

    struct worker_slot *jobs = calloc((size_t)slots, sizeof *jobs);
    if (jobs == NULL) {
        perror("worker: calloc");
        close(fd);
        return 1;
    }

    for (int i = 0; i < slots; i++) {
        jobs[i].task.fd = fd;
        atomic_init(&jobs[i].task.cancel_requested, 0);
        atomic_init(&jobs[i].task.finished, 0);
    }

    pthread_t shutdown_thread;
    if (pthread_create(&shutdown_thread, NULL, wait_for_shutdown, &fd) != 0) {
        fprintf(stderr, "worker: could not start shutdown thread\n");
        free(jobs);
        close(fd);
        return 1;
    }

    while (proto_recv_line(fd, line, sizeof line) == PROTO_OK) {
	if (atomic_load(&shutdown_requested))
	    break;
        message_t msg;
        if (proto_parse_message(line, &msg) != PROTO_OK) {
            fprintf(stderr, "worker: invalid server message\n");
            break;
        }

        if (msg.type == MSG_KILL) {
            for (int i = 0; i < slots; i++) {
                if (jobs[i].started &&
                    !atomic_load(&jobs[i].task.finished) &&
                    strcmp(msg.id, jobs[i].task.run.id) == 0) {
                    atomic_store(&jobs[i].task.cancel_requested, 1);
                    break;
                }
            }
            continue;
        }

        if (msg.type != MSG_RUN) {
            fprintf(stderr, "worker: expected run or kill\n");
            break;
        }

        struct worker_slot *slot = NULL;
        for (int i = 0; i < slots; i++) {
            if (!jobs[i].started || atomic_load(&jobs[i].task.finished)) {
                slot = &jobs[i];
                break;
            }
        }

        if (slot == NULL) {
            fprintf(stderr, "worker: server sent more than K jobs\n");
            break;
        }

        if (slot->started) {
            pthread_join(slot->thread, NULL);
            slot->started = 0;
        }

        slot->task.run = msg;
        atomic_store(&slot->task.cancel_requested, 0);
        atomic_store(&slot->task.finished, 0);

        if (pthread_create(&slot->thread, NULL, job_thread, &slot->task) != 0) {
            fprintf(stderr, "worker: could not start job thread\n");
            break;
        }
        slot->started = 1;
    }

    for (int i = 0; i < slots; i++) {
        if (jobs[i].started)
            atomic_store(&jobs[i].task.cancel_requested, 1);
    }

    if (!atomic_load(&shutdown_requested))
	shutdown(fd, SHUT_RDWR);

    for (int i = 0; i < slots; i++) {
        if (jobs[i].started)
            pthread_join(jobs[i].thread, NULL);
    }

    if (!atomic_load(&shutdown_requested))
        pthread_kill(shutdown_thread, SIGTERM);
    pthread_join(shutdown_thread, NULL);

    alarm(0);
    free(jobs);
    close(fd);
    return 0;
}
