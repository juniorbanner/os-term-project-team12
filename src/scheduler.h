#ifndef SCHEDULER_H
#define SCHEDULER_H

/* The caller must hold table_lock for these three functions. */
void sched_worker_joined(int worker_fd, int k);
void sched_worker_left(int worker_fd);
void sched_slot_freed(int worker_fd);

/* Call after releasing table_lock. */
void sched_dispatch(void);
const char *sched_cancel_job(const char *id);
#endif
