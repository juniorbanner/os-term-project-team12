#ifndef JOBS_H
#define JOBS_H

#include <pthread.h>
#include <time.h>

enum state {
	QUEUED,
	RUNNING,
	DONE,
	KILLED_TIMEOUT,
	KILLED_SIGNAL,
	CANCELLED
};

struct job {
	char id[16];
	char *command;
	int timeout;
	int priority;
	time_t queued_at;
	enum state state;
	int result;
	int worker_fd;
};

extern pthread_mutex_t table_lock;

/*Caller must hold table_lock when using these functions. */
struct job *job_add(const char *command, int timeout, int priority);
struct job *job_find(const char *id);
void set_state(struct job *j, enum state, int result);

#endif
