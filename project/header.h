/*************************************/
/*Ana Patricia Gonçalves,2002009904  */
/*Ana Rita Ferreira Alfaro,2013150362*/
/*************************************/

#ifndef HEADER_H
#define HEADER_H


#include <string.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <time.h>

#include <sys/ipc.h>
#include <sys/shm.h>
#include <sys/fcntl.h>
#include <semaphore.h>
#include <sys/wait.h>
#include <stdbool.h>
#include <stddef.h>
#include <sys/types.h>
#include <sys/select.h>
#include <sys/stat.h>
#include <sys/msg.h>
#include <errno.h>


#define MAX 4096
#define NUM_MAX_KEYS 10
#define NUM_MAX_ALERTS 3
#define NUM_MAX_WORKERS 10
#define PIPE_CONSOLE "Console_PIPE"
#define PIPE_SENSOR "Sensor_PIPE"

/***variaveis globais***/


int num_max_alerts;
int num_max_sensors;
int tam_max_queue;
int num_max_workers;
int num_max_keys;
char info [256];
sem_t *mutex_c;
int numElements = 0;
key_t mqkey;
int msqid;
int fd_sensor, fd_user;
//pid_t* workers_pid;

/***Estruturas***/
typedef struct{
	long mtype;
	char mensagem [MAX];
	int contador;
	
}msgqueue;

typedef struct{
	char a_id[MAX];
	char a_key[MAX];
	int a_min;
	int a_max;
}Alert;

typedef struct{
char id[MAX];
char key[MAX];//se for user = "USER"
int valor; //valor gerado pelo sensor ou comando
Alert alerta;
pid_t proc;
} Proc_struct;

typedef struct{
 char alert_ID [MAX];
 pid_t pid_alert;
 
}Alert_struct;

typedef struct{
 
 bool estado;//estado livre ou ocupado
}Worker_struct;



typedef struct {
  char key[MAX];
  char id[MAX];
  int max;
  int min;
  int ultimo;
  int n;//numero de vezes que a chave foi actualizada
}sharedData;

typedef struct  {
  sem_t sem_worker;
  pthread_mutex_t mutex_d;
  pthread_cond_t full;
  long num_keys,num_alerts;
  sharedData key_values[NUM_MAX_KEYS];
  Alert alert_values[NUM_MAX_ALERTS];
  Worker_struct worker_values[NUM_MAX_WORKERS];
}sharedMem;

sharedMem *shm;


/***Funções***/

void read_file();
void write_logfile(char *string);
void *despatcher();
void *console_reader(void* id);
void *sensor_reader(void* id);
int menu();
void getText(char *variable, int size);
int rightlength(char *string);
void terminate_m();
void terminate();
void insert(Proc_struct newProc);
void insertAtFirstIndex(Proc_struct newProc);
Proc_struct removeFirstElement();
void worker();
void alerta();

#endif
//Funções auxiliares
	
   
	//ler do ficheiro config
void read_file() {
    FILE *fp;
    fp = fopen("config.txt", "r");
    char line [256] = "";
    int lines;
    if (fp == NULL) {
        printf("Erro\n.");
        exit(1);
    } else {
        while (fgets(line, sizeof(line), fp)){
        	lines ++;
        	if (lines == 1){
        		tam_max_queue = atoi(line);
        	}
        	else if (lines == 2){
        		num_max_workers = atoi(line);
        	}
        	else if (lines == 3){
        		num_max_keys = atoi(line);
        	}
        	else if (lines == 4){
        		num_max_sensors = atoi(line);
        		
        	}
        	else if (lines == 5){
        		num_max_alerts = atoi(line);
        		
        	}
        	else {
        		printf("Erro\n");
        		}
        
        }
        
        printf("queue size %d\n", tam_max_queue);
        printf("workers %d\n", num_max_workers);
        printf("max keys %d\n", num_max_keys);
        printf("sensores %d\n", num_max_sensors);
        printf("alerts %d\n", num_max_alerts);
              
    }
    fclose(fp);
}
	
   int rightlength(char *string){
  		size_t i =  strlen(string);
  		if ((i < 3) || (i > MAX)){
  			return 1;
  		}
  		else
  			return 0;		
   }




