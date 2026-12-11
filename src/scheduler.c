#include "scheduler.h"
#include "jobs.h"
#include "protocol.h"

#include <sys/socket.h>
#include <unistd.h>

#include <time.h>
#include <stdio.h>
#include <stdlib.h>

struct worker {
    int fd;
    int capacity;
    int free_slots;
    struct worker *next;
};

static struct worker *workers;
static pthread_mutex_t dispatch_lock = PTHREAD_MUTEX_INITIALIZER;

void sched_worker_joined(int worker_fd, int k)
{
    struct worker *worker = malloc(sizeof *worker);
    if (worker == NULL) {
        fprintf(stderr, "scheduler: could not track worker %d\n", worker_fd);
        return;
    }

    worker->fd = worker_fd;
    worker->capacity = k;
    worker->free_slots = k;
    worker->next = workers;
    workers = worker;
}

void sched_worker_left(int worker_fd)
{
    struct worker **entry = &workers;

    while (*entry != NULL) {
        if ((*entry)->fd == worker_fd) {
            struct worker *worker = *entry;
            *entry = worker->next;
            free(worker);
            return;
        }
        entry = &(*entry)->next;
    }
}

void sched_slot_freed(int worker_fd)
{
    for (struct worker *worker = workers; worker != NULL; worker = worker->next) {
        if (worker->fd == worker_fd) {
            if (worker->free_slots < worker->capacity)
                worker->free_slots++;
            return;
        }
    }
}

/* Caller must hold table_lock. */
static struct job *pick_next_job(void)
{
    struct job *best = NULL;
    int best_priority = -1;
    unsigned long best_number = 0;
    time_t now = time(NULL);

    for (size_t i = 0; i < job_count(); i++) {
        struct job *job = job_at(i);
        if (job->state != QUEUED)
            continue;

        double waited = difftime(now, job->queued_at);
        int effective = job->priority;

        if (waited >= 5.0 * (9 - effective))
            effective = 9;
        else if (waited > 0)
            effective += (int)(waited / 5.0);

        unsigned long number = strtoul(job->id + 4, NULL, 10);
        if (best == NULL || effective > best_priority ||
            (effective == best_priority && number < best_number)) {
            best = job;
            best_priority = effective;
            best_number = number;
        }
    }

    return best;
}

void sched_dispatch(void)
{
    pthread_mutex_lock(&dispatch_lock);

    for (;;) {
        pthread_mutex_lock(&table_lock);

        struct worker *worker = workers;
        while (worker != NULL && worker->free_slots == 0)
            worker = worker->next;

        struct job *job = pick_next_job();

        if (worker == NULL || job == NULL) {
            pthread_mutex_unlock(&table_lock);
            break;
        }

        int worker_fd = worker->fd;
        int send_fd = dup(worker_fd);
        if (send_fd == -1) {
            pthread_mutex_unlock(&table_lock);
            perror("scheduler: dup");
            break;
        }

        message_t run = {
            .type = MSG_RUN,
            .timeout = job->timeout
        };
        snprintf(run.id, sizeof run.id, "%s", job->id);
        snprintf(run.command, sizeof run.command, "%s", job->command);

        worker->free_slots--;
        job->worker_fd = worker_fd;
        set_state(job, RUNNING, 0);

        pthread_mutex_unlock(&table_lock);

        int rc = proto_send_message(send_fd, &run);
        if (rc != PROTO_OK)
            shutdown(send_fd, SHUT_RDWR);
        close(send_fd);

        if (rc != PROTO_OK) {
            fprintf(stderr, "scheduler: dispatch failed for %s\n", run.id);
            break;
        }

        printf("dispatch: %s -> worker %d\n", run.id, worker_fd);
    }

    pthread_mutex_unlock(&dispatch_lock);
}

const char *sched_cancel_job(const char *id)
{
    const char *reply = "UNKNOWN";
    int send_fd = -1;

    pthread_mutex_lock(&dispatch_lock);
    pthread_mutex_lock(&table_lock);

    struct job *job = job_find(id);
    if (job != NULL) {
        if (job->state == QUEUED) {
            set_state(job, CANCELLED, 0);
            reply = "CANCELLED";
        } else if (job->state == RUNNING) {
            send_fd = dup(job->worker_fd);
            if (send_fd == -1) {
                reply = "ERR could not contact worker";
            } else {
                set_state(job, CANCELLED, 0);
                reply = "CANCELLED";
            }
        } else {
            reply = "ALREADY FINISHED";
        }
    }

    pthread_mutex_unlock(&table_lock);

    if (send_fd != -1) {
        if (proto_sendf(send_fd, "kill %s", id) != PROTO_OK) {
            fprintf(stderr, "scheduler: could not send kill for %s\n", id);
            shutdown(send_fd, SHUT_RDWR);
        }
        close(send_fd);
    }

    pthread_mutex_unlock(&dispatch_lock);
    return reply;
}
