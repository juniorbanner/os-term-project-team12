#include <errno.h>
#include <netinet/in.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/socket.h>
#include <unistd.h>
#include <pthread.h>

#include "jobs.h"
#include "protocol.h"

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
        } else if (msg.type == MSG_SUBMIT) {
            char id[PROTO_MAX_ID];

            pthread_mutex_lock(&table_lock);
            struct job *job = job_add(msg.command, msg.timeout, msg.priority);
            if (job != NULL)
                snprintf(id, sizeof id, "%s", job->id);
            pthread_mutex_unlock(&table_lock);

            if (job == NULL)
                proto_sendf(fd, "ERR could not add job");
            else
                proto_sendf(fd, "%s", id);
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
        } else {
            proto_sendf(fd, "ERR request not implemented yet");
        }
    }

    close(fd);
    return NULL;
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
