#include <dirent.h>
#include <pthread.h>
#include <semaphore.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/stat.h>
#include <sys/time.h>

#define MAX_PATH 1024

// -------- Task Structure --------
typedef struct Task {
  char path[MAX_PATH];
  struct Task *next;
} Task;

// -------- Queue --------
Task *front = NULL;
Task *rear = NULL;

// -------- Synchronization --------
pthread_mutex_t queue_mutex;
sem_t task_sem;

// -------- Global --------
char search_pattern[256];
int active_workers = 0;
int done = 0;
int num_threads_global = 4;

// -------- Queue Operations --------
void enqueue(char *path) {
  Task *newTask = (Task *)malloc(sizeof(Task));
  strcpy(newTask->path, path);
  newTask->next = NULL;

  if (rear == NULL) {
    front = rear = newTask;
  } else {
    rear->next = newTask;
    rear = newTask;
  }
}

char *dequeue() {
  if (front == NULL)
    return NULL;

  Task *temp = front;
  front = front->next;
  if (front == NULL)
    rear = NULL;

  char *path = strdup(temp->path);
  free(temp);
  return path;
}

// -------- Worker Thread --------
void *worker(void *arg) {
  while (1) {
    sem_wait(&task_sem);

    pthread_mutex_lock(&queue_mutex);

    // termination condition
    if (front == NULL && done) {
      pthread_mutex_unlock(&queue_mutex);
      break;
    }

    char *path = dequeue();
    if (path != NULL)
      active_workers++;

    pthread_mutex_unlock(&queue_mutex);

    if (path == NULL)
      continue;

    DIR *dir = opendir(path);
    if (dir == NULL) {
      free(path);

      pthread_mutex_lock(&queue_mutex);
      active_workers--;
      pthread_mutex_unlock(&queue_mutex);

      continue;
    }

    struct dirent *entry;
    while ((entry = readdir(dir)) != NULL) {

      if (strcmp(entry->d_name, ".") == 0 || strcmp(entry->d_name, "..") == 0)
        continue;

      char full_path[MAX_PATH];
      snprintf(full_path, sizeof(full_path), "%s/%s", path, entry->d_name);

      struct stat st;
      if (stat(full_path, &st) == -1)
        continue;

      if (S_ISDIR(st.st_mode)) {
        pthread_mutex_lock(&queue_mutex);
        enqueue(full_path);
        pthread_mutex_unlock(&queue_mutex);
        sem_post(&task_sem);
      } else {
        if (strcasestr(entry->d_name, search_pattern) != NULL) {
          printf("%s\n", full_path);
        }
      }
    }

    closedir(dir);
    free(path);

    pthread_mutex_lock(&queue_mutex);
    active_workers--;

    // if no work left anywhere → signal termination
    if (front == NULL && active_workers == 0) {
      done = 1;
      // wake up all threads so they can exit
      for (int i = 0; i < num_threads_global; i++)
        sem_post(&task_sem);
    }

    pthread_mutex_unlock(&queue_mutex);
  }

  return NULL;
}

// -------- Main --------
int main(int argc, char *argv[]) {

  if (argc < 3) {
    printf("Usage: %s <pattern> <directory> [-t threads]\n", argv[0]);
    return 1;
  }

  strcpy(search_pattern, argv[1]);
  char *start_dir = argv[2];

  num_threads_global = 4; // default

  // parse optional -t
  if (argc >= 4 && strcmp(argv[3], "-t") == 0) {
    if (argc < 5) {
      printf("Error: -t requires a number of threads\n");
      return 1;
    }
    num_threads_global = atoi(argv[4]);
    if (num_threads_global <= 0)
      num_threads_global = 4;
  } else if (argc > 3) {
    printf("Usage: %s <pattern> <directory> [-t threads]\n", argv[0]);
    return 1;
  }

  struct timeval start, end;
  gettimeofday(&start, NULL);

  // init
  pthread_mutex_init(&queue_mutex, NULL);
  sem_init(&task_sem, 0, 0);

  // initial task
  pthread_mutex_lock(&queue_mutex);
  enqueue(start_dir);
  pthread_mutex_unlock(&queue_mutex);
  sem_post(&task_sem);

  pthread_t threads[num_threads_global];

  for (int i = 0; i < num_threads_global; i++) {
    pthread_create(&threads[i], NULL, worker, NULL);
  }

  for (int i = 0; i < num_threads_global; i++) {
    pthread_join(threads[i], NULL);
  }

  pthread_mutex_destroy(&queue_mutex);
  sem_destroy(&task_sem);

  gettimeofday(&end, NULL);
  double time_taken =
      (end.tv_sec - start.tv_sec) + (end.tv_usec - start.tv_usec) / 1000000.0;
  printf("Time taken: %.2f seconds\n", time_taken);

  return 0;
}