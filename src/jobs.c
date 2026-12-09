#include "jobs.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define MAX_JOBS 10000

pthread_mutex_t table_lock = PTHREAD_MUTEX_INITIALIZER;

static struct job jobs[MAX_JOBS];
static size_t used_jobs;

void set_state(struct job *j, enum state s, int result)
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

struct job *job_add(const char *command, int timeout, int priority)
{
if (used_jobs == MAX_JOBS)
return NULL;

char *copy = strdup(command);
if (copy == NULL)
return NULL;

struct job *j = &jobs[used_jobs];
snprintf(j->id, sizeof j->id, "T12-%u", (unsigned)(used_jobs + 1));
j->command = copy;
j->timeout = timeout;
j->priority = priority;
set_state(j, QUEUED, 0);
used_jobs++;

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
