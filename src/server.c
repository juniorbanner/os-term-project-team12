#include <signal.h>
#include <sys/stat.h>
#include <errno.h>
#include <netinet/in.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/socket.h>
#include <unistd.h>
#include <pthread.h>

#include "jobs.h"
#include "scheduler.h"
#include "protocol.h"

static int handle_worker_result(int fd, const message_t *msg)
{
    char *body = NULL;
    if (proto_recv_body(fd, msg->body_len, &body) != PROTO_OK)
        return -1;

    enum state final_state;
    switch (msg->kind) {
    case RES_EXIT:
        final_state = DONE;
        break;
    case RES_TIMEOUT:
        final_state = KILLED_TIMEOUT;
        break;
    case RES_SIGNAL:
        final_state = KILLED_SIGNAL;
        break;
    case RES_CANCELLED:
        final_state = CANCELLED;
        break;
    default:
        free(body);
        return -1;
    }

    int rc = 0;
    pthread_mutex_lock(&table_lock);

    struct job *job = job_find(msg->id);
    if (job != NULL && job->worker_fd == fd &&
	(job->state == RUNNING || job->state == CANCELLED)) {
        char path[64];
        snprintf(path, sizeof path, "out/%s", job->id);

        FILE *output = fopen(path, "wb");
        if (output == NULL) {
            perror(path);
            rc = -1;
        } else {
            size_t written = fwrite(body, 1, msg->body_len, output);
            int close_result = fclose(output);

            if (written != msg->body_len || close_result != 0) {
                fprintf(stderr, "server: could not save output to %s\n", path);
                unlink(path);
                rc = -1;
            } else {
                if (job->state != CANCELLED)
                    set_state(job, final_state, msg->value);

                job->worker_fd = -1;
                sched_slot_freed(fd);
            }
        }
    }

    pthread_mutex_unlock(&table_lock);
    free(body);
    return rc;
}

static void send_saved_output(int fd, const char *id)
{
    char path[64];
    snprintf(path, sizeof path, "out/%s", id);

    FILE *output = fopen(path, "rb");
    if (output == NULL) {
        proto_sendf(fd, "ERR could not open job output");
        return;
    }

    char *body = malloc(PROTO_MAX_BODY + 1u);
    if (body == NULL) {
        fclose(output);
        proto_sendf(fd, "ERR could not allocate output buffer");
        return;
    }

    size_t len = fread(body, 1, PROTO_MAX_BODY + 1u, output);
    int read_failed = ferror(output);
    fclose(output);

    if (read_failed || len > PROTO_MAX_BODY)
        proto_sendf(fd, "ERR could not read job output");
    else
        proto_send_ok_body(fd, body, len);

    free(body);
}

static void *handle_connection(void *arg)
{
    int fd = *(int *)arg;
    free(arg);

    char line[PROTO_MAX_LINE + 1];
    message_t msg;
    int rc = proto_recv_line(fd, line, sizeof line);

    if (rc == PROTO_ERR_TOOLONG || rc == PROTO_ERR_PARSE) {
        proto_sendf(fd, "ERR %s", proto_strerror(rc));
    } else if (rc == PROTO_OK) {
        rc = proto_parse_message(line, &msg);

        if (rc != PROTO_OK) {
            proto_sendf(fd, "ERR %s", proto_strerror(rc));
        } else if (msg.type == MSG_REGISTER) {
            if (proto_sendf(fd, "OK") == PROTO_OK) {
                printf("server: worker registered, K=%d\n", msg.slots);

		pthread_mutex_lock(&table_lock);
		sched_worker_joined(fd, msg.slots);
		pthread_mutex_unlock(&table_lock);
		sched_dispatch();

                while (proto_recv_line(fd, line, sizeof line) == PROTO_OK) {
                    message_t result;
                    if (proto_parse_message(line, &result) != PROTO_OK ||
                        result.type != MSG_RESULT) {
                        proto_sendf(fd, "ERR expected worker result");
                        break;
                    }

                    if (handle_worker_result(fd, &result) != 0)
			break;
		    sched_dispatch();
                }
		pthread_mutex_lock(&table_lock);
                sched_worker_left(fd);

                for (size_t i = 0; i < job_count(); i++) {
                    struct job *job = job_at(i);
                    if (job->worker_fd != fd)
                        continue;

                    if (job->state == RUNNING)
                        set_state(job, KILLED_SIGNAL, 9);

                    job->worker_fd = -1;
                }

                pthread_mutex_unlock(&table_lock);
                sched_dispatch();
                printf("server: worker disconnected\n");
            }
        } else if (msg.type == MSG_SUBMIT) {
            char id[PROTO_MAX_ID];

            pthread_mutex_lock(&table_lock);
            struct job *job = job_add(msg.command, msg.timeout, msg.priority);
            if (job != NULL)
                snprintf(id, sizeof id, "%s", job->id);
            pthread_mutex_unlock(&table_lock);

            if (job == NULL)
                proto_sendf(fd, "ERR could not add job");
            else {
                proto_sendf(fd, "%s", id);
		sched_dispatch();
	    }
        } else if (msg.type == MSG_STATUS) {
            char reply[64] = "UNKNOWN";

            pthread_mutex_lock(&table_lock);
            struct job *job = job_find(msg.id);
            if (job != NULL) {
                switch (job->state) {
                case QUEUED:
                    snprintf(reply, sizeof reply, "QUEUED");
                    break;
                case RUNNING:
                    snprintf(reply, sizeof reply, "RUNNING");
                    break;
                case DONE:
                    snprintf(reply, sizeof reply, "DONE %d", job->result);
                    break;
                case KILLED_TIMEOUT:
                    snprintf(reply, sizeof reply, "KILLED TIMEOUT");
                    break;
                case KILLED_SIGNAL:
                    snprintf(reply, sizeof reply, "KILLED SIGNAL %d", job->result);
                    break;
                case CANCELLED:
                    snprintf(reply, sizeof reply, "CANCELLED");
                    break;
                }
            }
            pthread_mutex_unlock(&table_lock);

            proto_sendf(fd, "%s", reply);
	} else if (msg.type == MSG_CANCEL) {
            proto_sendf(fd, "%s", sched_cancel_job(msg.id));
        } else if (msg.type == MSG_FETCH) {
            const char *reply = "UNKNOWN";
            char id[PROTO_MAX_ID];

            pthread_mutex_lock(&table_lock);
            struct job *job = job_find(msg.id);
            if (job != NULL) {
                if (job->state == QUEUED || job->state == RUNNING) {
                    reply = "NOT FINISHED";
                } else {
                    snprintf(id, sizeof id, "%s", job->id);
                    reply = NULL;
                }
            }
            pthread_mutex_unlock(&table_lock);

            if (reply != NULL)
                proto_sendf(fd, "%s", reply);
            else
                send_saved_output(fd, id);
	} else {
		proto_sendf(fd, "ERR request not implemented yet");
	}
    }

    close(fd);
    return NULL;
}

static void handle_sigterm(int signal_number)
{
    (void)signal_number;

    static const char message[] = "server: shutting down\n";
    (void)write(STDOUT_FILENO, message, sizeof message - 1);
    _exit(0);
}

int main(int argc, char **argv)
{
    setvbuf(stdout, NULL, _IOLBF, 0);

    if (argc != 2) {
        fprintf(stderr, "usage: %s <port>\n", argv[0]);
        return 1;
    }

    char *end;
    long port = strtol(argv[1], &end, 10);
    if (end == argv[1] || *end != '\0' || port < 1 || port > 65535) {
        fprintf(stderr, "server: invalid port\n");
        return 1;
    }

    if (mkdir("out", 0755) == -1 && errno != EEXIST) {
	perror("server: mkdir out");
	return 1;
    }

    int listener = socket(AF_INET, SOCK_STREAM, 0);
    if (listener == -1) {
        perror("socket");
        return 1;
    }

    int reuse = 1;
    if (setsockopt(listener, SOL_SOCKET, SO_REUSEADDR,
                   &reuse, sizeof reuse) == -1) {
        perror("setsockopt");
        close(listener);
        return 1;
    }

    struct sockaddr_in address = {
        .sin_family = AF_INET,
        .sin_port = htons((unsigned short)port),
        .sin_addr.s_addr = htonl(INADDR_ANY)
    };

    if (bind(listener, (struct sockaddr *)&address, sizeof address) == -1) {
        perror("bind");
        close(listener);
        return 1;
    }

    if (listen(listener, SOMAXCONN) == -1) {
        perror("listen");
        close(listener);
        return 1;
    }

    struct sigaction action = {0};
    action.sa_handler = handle_sigterm;
    sigemptyset(&action.sa_mask);

    if (sigaction(SIGTERM, &action, NULL) == -1) {
        perror("sigaction");
        close(listener);
        return 1;
    }
    if (jobs_open_journal() == -1) {
        perror("server: open jobs.log");
        close(listener);
        return 1;
    }
    printf("server: listening on port %ld\n", port);

    for (;;) {
        int fd = accept(listener, NULL, NULL);
        if (fd == -1) {
            if (errno == EINTR)
                continue;
            perror("accept");
            close(listener);
            return 1;
        }

        printf("server: connection accepted\n");

	int *connection = malloc(sizeof *connection);
	if (connection == NULL) {
		close(fd);
		continue;
	}
	*connection = fd;

	pthread_t thread;
	if (pthread_create(&thread, NULL, handle_connection, connection) !=0) {
		fprintf(stderr, "server: could not start connection thread\n");
		free(connection);
		close(fd);
		continue;
	}
	pthread_detach(thread);
    }
}
