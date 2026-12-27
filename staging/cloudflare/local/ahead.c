// Sets the clock of one process, and of those it starts, AHEAD_SECS seconds ahead, to see on
// workerd what a library does when its time is up, without waiting days:
//
//   cc -shared -fPIC -o ahead.so local/ahead.c
//   LD_PRELOAD=$PWD/ahead.so AHEAD_SECS=691200 npx wrangler dev ...
//
// It works on glibc. The clocks that count from the start of the computer are left alone.

#define _GNU_SOURCE
#include <stdlib.h>
#include <sys/syscall.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

static time_t ahead(void) {
  const char *secs = getenv("AHEAD_SECS");
  return secs ? atol(secs) : 0;
}

int clock_gettime(clockid_t clock, struct timespec *now) {
  int failed = syscall(SYS_clock_gettime, clock, now);
  if (!failed && (clock == CLOCK_REALTIME || clock == CLOCK_REALTIME_COARSE)) now->tv_sec += ahead();
  return failed;
}

int gettimeofday(struct timeval *restrict now, void *restrict zone) {
  (void)zone;
  struct timespec exact;
  if (clock_gettime(CLOCK_REALTIME, &exact)) return -1;
  now->tv_sec = exact.tv_sec;
  now->tv_usec = exact.tv_nsec / 1000;
  return 0;
}

time_t time(time_t *now) {
  struct timespec exact;
  clock_gettime(CLOCK_REALTIME, &exact);
  if (now) *now = exact.tv_sec;
  return exact.tv_sec;
}
