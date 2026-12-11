#include "jobs.h"
#include "journal.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define MAX_JOBS 10000

pthread_mutex_t table_lock = PTHREAD_MUTEX_INITIALIZER;

static struct job jobs[MAX_JOBS];
static size_t used_jobs;
static unsigned next_job_id = 1;
static int replay_journal(void);
static int journal_fd = -1;

int jobs_open_journal(void)
{
    journal_fd = journal_open("jobs.log");
    if (journal_fd == -1)
	return -1;

    return replay_journal();
}

static void apply_state(struct job *j, enum state s, int result)
{
static const char *const names[] = {
[QUEUED] = "QUEUED",
[RUNNING] = "RUNNING",
[DONE] = "DONE",
[KILLED_TIMEOUT] = "KILLED TIMEOUT",
[KILLED_SIGNAL] = "KILLED SIGNAL",
[CANCELLED] = "CANCELLED"
};

j->state = s;
j->result = result;

if (s == QUEUED) {
j->queued_at = time(NULL);
j->worker_fd = -1;
}

printf("job %s %s\n", j->id, names[s]);
}

void set_state(struct job *j, enum state s, int result)
{
    char record[JOURNAL_LINE];
    int len = snprintf(record, sizeof record, "STATE %s %d %d",
                       j->id, (int)s, result);

    if (len < 0 || (size_t)len >= sizeof record ||
        journal_append(journal_fd, record) == -1) {
        fprintf(stderr, "server: could not journal state for %s\n", j->id);
        _Exit(EXIT_FAILURE);
    }

    apply_state(j, s, result);
}

struct job *job_add(const char *command, int timeout, int priority)
{
if (used_jobs == MAX_JOBS)
return NULL;

char *copy = strdup(command);
if (copy == NULL)
return NULL;

struct job *j = &jobs[used_jobs];
snprintf(j->id, sizeof j->id, "T12-%u", next_job_id);
char record[JOURNAL_LINE];
    int len = snprintf(record, sizeof record, "SUBMIT %s %d %d %s",
                       j->id, timeout, priority, copy);

    if (len < 0 || (size_t)len >= sizeof record || 
        journal_append(journal_fd, record) == -1) {
        fprintf(stderr, "server: could not journal submission %s\n", j->id);
        free(copy);
        return NULL;
    }
j->command = copy;
j->timeout = timeout;
j->priority = priority;
apply_state(j, QUEUED, 0);
used_jobs++;
next_job_id++;

return j;
}

struct job *job_find(const char *id)
{
for (size_t i = 0; i < used_jobs; i++) {
if (strcmp(jobs[i].id, id) == 0)
return &jobs[i];
}

return NULL;
}
size_t job_count(void)
{
	return used_jobs;
}

struct job *job_at(size_t index)
{
	if (index >= used_jobs)
		return NULL;

	return &jobs[index];
}

static int replay_journal(void)
{
    int reader = journal_read_open("jobs.log");
    if (reader == -1)
        return -1;

    char line[JOURNAL_LINE];

    while (journal_next(reader, line, sizeof line) == 1) {
        char id[16];
        int timeout, priority, offset = 0;

        if (sscanf(line, "SUBMIT %15s %6d %1d%n",
                   id, &timeout, &priority, &offset) == 3 &&
            line[offset] == ' ' && line[offset + 1] != '\0') {
            unsigned number;
            char extra;

            if (sscanf(id, "T12-%9u%c", &number, &extra) != 1 ||
                number == 0 || job_find(id) != NULL)
                continue;

            if (used_jobs == MAX_JOBS) {
                fprintf(stderr, "server: job table full during replay\n");
                journal_read_close(reader);
                return -1;
            }

            char *command = strdup(line + offset + 1);
            if (command == NULL) {
                journal_read_close(reader);
                return -1;
            }

            struct job *job = &jobs[used_jobs++];
            snprintf(job->id, sizeof job->id, "%s", id);
            job->command = command;
            job->timeout = timeout;
            job->priority = priority;
            apply_state(job, QUEUED, 0);

            if (number >= next_job_id)
                next_job_id = number + 1;

            continue;
        }

        int state, result;
        char extra;
        if (sscanf(line, "STATE %15s %2d %6d %c",
                   id, &state, &result, &extra) == 3 &&
            state >= QUEUED && state <= CANCELLED) {
            struct job *job = job_find(id);
            if (job != NULL)
                apply_state(job, (enum state)state, result);
        }
    }

    journal_read_close(reader);

    for (size_t i = 0; i < used_jobs; i++) {
        if (jobs[i].state == RUNNING)
            apply_state(&jobs[i], QUEUED, 0);
    }

    return 0;
}
