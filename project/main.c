#include "header.h"





int buf [100];
Proc_struct queue[10];
pthread_mutex_t mutex = PTHREAD_MUTEX_INITIALIZER;
sem_t *m_mutex;
sem_t *log_mutex;

int shmid;
int var = 0;
int **pipefd;



   void write_logfile(char *string){
	FILE *fp;
	time_t t = time(NULL);
	struct tm tm = *localtime(&t);
	
	sem_wait(log_mutex);
	
	fp = fopen("output.log", "a+");
	if(fp== NULL)
	{
		fprintf(fp, "Erro\n");
		exit(-1);
	}
	else
	{
		fprintf(fp, "%d:%d:%d %s\n", tm.tm_hour, tm.tm_min, tm.tm_sec, string);
	}
	fclose(fp);
	sem_post(log_mutex);
}





void terminate_m(int signum){
	int i;
	
	kill(0,SIGTERM);
	if (pipefd != NULL){
		for( i=0;i<num_max_workers;i++){
			close(pipefd[i][0]);
			close(pipefd[i][1]);
		}
	}
	
	shmctl(shmid,IPC_RMID,0);
	while(wait(NULL)!=-1);
	msgctl(msqid,IPC_RMID,0);
	sem_unlink("M_MUTEX");
	sem_close(m_mutex);
	sem_unlink("LOG_MUTEX");
	sem_close(log_mutex);
	
	
	sem_destroy(&shm->sem_worker);
	
	pthread_mutex_destroy(&shm->mutex_d);
	pthread_mutex_destroy(&mutex);
	pthread_cond_destroy(&shm->full);
	
	//remove the named pipes
	unlink(PIPE_CONSOLE);
	unlink(PIPE_SENSOR);
	
	
	printf("closing program...\n");
	exit(0);
	
} 
int main () {
	
	mqkey = 1234;
	pthread_t my_thread[3];
	int id_thread[3];
	signal(SIGINT,terminate_m);
	read_file();
	
	
	//cria message queue
	if((msqid = msgget(mqkey,IPC_CREAT | 0700)) < 0){
		fprintf(stderr,"msgget error: %s\n",strerror(errno));
		exit(1);
	}else{
		printf("msgget succeeded: msqid = %d\n",msqid);
	}
	
	//cria semaforo
	sem_unlink("M_MUTEX");
	m_mutex=sem_open("M_MUTEX",O_CREAT|O_EXCL,0700,1);
	sem_unlink("LOG_MUTEX");
	log_mutex=sem_open("LOG_MUTEX",O_CREAT|O_EXCL,0700,1);
	#ifdef DEBUG
		printf("shared memory starts...\n");
	#endif
	
	
	
	//cria memoria partilhada
	shmid = shmget(IPC_PRIVATE,(num_max_alerts + num_max_keys)*sizeof(sharedMem),IPC_CREAT | 0777);
	if(shmid == -1){
		printf("shmget error\n");
		exit(1);
	}
	shm = (sharedMem *) shmat(shmid,NULL,0);
	if(shm == NULL){
		printf("shmat error\n");
		exit(1);
	}
	
	sem_init(&shm->sem_worker, 0 ,5);
	
	
	pthread_mutexattr_t mutex_attr;
    pthread_mutexattr_init(&mutex_attr);
    pthread_mutexattr_setpshared(&mutex_attr, PTHREAD_PROCESS_SHARED);
    pthread_mutex_init(&shm->mutex_d, &mutex_attr);
	
	pthread_condattr_t cond_attr;
    pthread_condattr_init(&cond_attr);
    pthread_condattr_setpshared(&cond_attr, PTHREAD_PROCESS_SHARED);
    pthread_cond_init(&shm->full, &cond_attr);
	//shm -> num_alerts = (long) (((Alert*)shm->alert_values) + (num_max_alerts));
	shm -> num_alerts = 0;
	shm -> num_keys = 0;
	#if DEBUG
		printf("Shared Memory created and maped\n");
	#endif
	
	sprintf(info,"home_iot starting\n");
	write_logfile(info);
	printf("Shared Memory created, with the identifier %d\n", shmid);
	unlink(PIPE_SENSOR);
	//creates the named pipe Sensor_pipe
	if((mkfifo(PIPE_SENSOR,O_CREAT|O_EXCL|0600 ) < 0) && (errno != EEXIST)){
		perror("Cannot create Sensor_pipe!\n");
		exit(0);
	}
	unlink(PIPE_CONSOLE);
	//creates the named pipe Console_pipe
	if((mkfifo(PIPE_CONSOLE,O_CREAT|O_EXCL|0600 ) < 0) && (errno != EEXIST)){
		perror("Cannot create Console_pipe!\n");
		exit(0);
	}
	
	pipefd = calloc (num_max_workers,sizeof(int *));
	
	//cria a thread sensor reader
	pthread_create(&my_thread[0],NULL,sensor_reader,&id_thread[0]);
	//cria a thread console reader
	pthread_create(&my_thread[1],NULL,console_reader,&id_thread[1]);
	//cria a thread despatcher
	pthread_create(&my_thread[2],NULL,despatcher, NULL);
	
	
	
	
	//cria processo worker
	int i;
	for(i = 0;i < num_max_workers;i++){
	
		pipefd[i] = calloc(2, sizeof(int));
		pipe(pipefd[i]);
		if(fork()==0){	
			//signal(SIGINT,SIG_IGN);
			sprintf(info,"Process [WORKER] created");
			printf("[WORKER] nº %d with pid [%d] created\n",i,getpid());
			write_logfile(info);
			sem_wait(m_mutex);
			shm -> worker_values[i].estado = true;
			
			sem_post(m_mutex);
			worker(i);
			exit(0);
		}
	}
	
	//cria processo Alert Watcher
	if (fork() == 0){
		signal(SIGINT,SIG_IGN);
		sprintf(info,"PROCESS [ALERT WATCHER] created\n");
		write_logfile(info);
		printf("[ALERT WATCHER] with pid [%d] created\n",getpid());
		alerta();
		exit(0);
		
	}
	
	
	
	
	for(i = 0;i<3;i++){
		pthread_join(my_thread[i],NULL);
	}
	
	while(wait(NULL) != -1);
	
	return 0;

}
//funcao thread sensor reader
void *sensor_reader(void* id){

	Proc_struct sensor;
	
	
	fd_set read_set;
	
	printf("[SENSOR READER] thread created\n ");
	
	
	//opening sensor pipe for reading
	if((fd_sensor = open(PIPE_SENSOR, O_RDWR)) < 0){
		perror("cannot open sensor_pipe fo reading!\n");
		exit(0);
	}
	printf("Sensor pipe is open!\n");
	
	while(1){
		
		
		FD_ZERO(&read_set);
		FD_SET(fd_sensor,&read_set);
		if(select(fd_sensor+1,&read_set,NULL,NULL,NULL)>0){
			if(FD_ISSET(fd_sensor,&read_set)){
				read(fd_sensor,&sensor,sizeof(Proc_struct));
				printf("[SENSOR READER] Receiving  :ID: %s|Key %s| Valor generated: %d\n", sensor.id,sensor.key,sensor.valor);
				
				pthread_mutex_lock(&mutex);
				insert(sensor);
				var++;
				pthread_mutex_unlock(&mutex);
				pthread_mutex_lock(&shm->mutex_d);
				pthread_cond_signal(&shm->full);
				pthread_mutex_unlock(&shm->mutex_d);
			}
			
		
		}
		
			
	}
	close(fd_sensor);
	pthread_exit(NULL);
}


//funcao thread console reader
void *console_reader(void* id){

	Proc_struct user;
	
	
	printf("[CONSOLE READER] thread created\n");
	
	
	fd_set read_set;
	
	//opening console_pipe for reading 
	if((fd_user = open(PIPE_CONSOLE, O_RDWR)) < 0){
		perror("cannot open console_pipe for reading\n");
		exit(0);
	}
	printf("Console_pipe is open!\n");
	
	while(1){
		
		
		FD_ZERO(&read_set);
		FD_SET(fd_user,&read_set);
		
		if(select(fd_user+1,&read_set,NULL,NULL,NULL)>0){
			if(FD_ISSET(fd_user,&read_set)){

				read(fd_user,&user,sizeof(Proc_struct));
				
				pthread_mutex_lock(&mutex);
				insert(user);
				var++;
				pthread_mutex_unlock(&mutex);
				pthread_mutex_lock(&shm->mutex_d);
				pthread_cond_signal(&shm->full);
				pthread_mutex_unlock(&shm->mutex_d);
				
			}
		}
		
			
	}
	close(fd_user);
	pthread_exit(NULL);
}

//funcao thread despatcher
void *despatcher(){
	
	Proc_struct proc;
	int i;
	printf("[DESPATCHER] thread  created\n");
	
		
	
	while(1){
		
		pthread_mutex_lock(&shm->mutex_d);
		
		while(var == 0){
			printf("!!!!Nao tem nada na internal queue!!!!\n");
			pthread_cond_wait(&shm->full,&shm->mutex_d);
		}
		
		
		
			for(i = 0;i<num_max_workers;i++){
				if(shm->worker_values[i].estado == true){
					
					sem_wait(m_mutex);
					shm->worker_values[i].estado = false;
					sem_post(m_mutex);
					
					pthread_mutex_lock(&mutex);
			
					proc = removeFirstElement();
								
					pthread_mutex_unlock(&mutex);
					
					printf("[DESPATCHER]Sending to Worker...\n");
					close(pipefd[i][0]);//close read end of pipe	
					write(pipefd[i][1],&proc,sizeof(Proc_struct));
					break;
				}
				
				
				while(shm->worker_values[i].estado != true){
					sprintf(info,"Worker is busy\n");
					write_logfile(info);
					printf("worker busy\n");
					pthread_cond_wait(&shm->full,&shm->mutex_d);
					sprintf(info,"Worker is busy\n");
					write_logfile(info);
				
				}
				
			}
			
		
			
		
		pthread_mutex_unlock(&shm->mutex_d);
	}

	pthread_exit(NULL);
	
}

//Funcao do processo worker!
void worker(int id){
	msgqueue msg;
	msg.mtype = 1;
	int num;
	int size = 0;
	Proc_struct proc;
	
	int i,found;
	int pid = getpid();
	
	
	while(1){
		
		sprintf(info, "worker with id %d goes to work",id);
		write_logfile(info);
		sem_wait(&shm->sem_worker);
		
			int bytes = read(pipefd[id][0],&proc,sizeof(Proc_struct));
			if(bytes == 0){
				break;
			}
			else if(bytes == -1){
				perror("Nao tem bytes\n");
				exit(1);
			}
			
			printf("[WORKER]|pid:%d| RECEIVED KEY: %s, valor: %d\n",pid, proc.key,proc.valor);
			
			if (strcmp("USER",proc.key)==0){//vai ser um user!!
				switch(proc.valor){
					case 1: {//stats
						sem_wait(m_mutex);
						num = shm->num_keys;
						sprintf(msg.mensagem,"Key | Ultimo | Min | Max | Contador\n");
						msgsnd(msqid,&msg,sizeof(msg)-sizeof(long),0);
						for (i = 0;i<num;i++){
							
							sprintf(msg.mensagem,"%s | %d | %d | %d | %d\n",shm->key_values[i].key,shm->key_values[i].ultimo,shm->key_values[i].min,shm->key_values[i].max,shm->key_values[i].n);
							if(msgsnd(msqid,&msg,sizeof(msg)-sizeof(long),0)<0){
								fprintf(stderr,"msgsnd error: %s\n",strerror(errno));
								exit(1);
							}else{
								printf("!Sending stats..!\n");
							}
						}
						sem_post(m_mutex);
						break;
						}
					case 2: {//reset
						sem_wait(m_mutex);
						num = shm->num_keys;
						if(num == 0){
							printf("!!!ERROR!!!\n");
						}else{
							for(i = 0;i<num;i++){
								shm->key_values[i].ultimo = 0;
								shm->key_values[i].min = 0;
								shm->key_values[i].max = 0;
								shm->key_values[i].n = 0;
							}
							printf("!!!OK!!!\n");
							sprintf(msg.mensagem,"!!!OK!!!\n");
							msgsnd(msqid,&msg,sizeof(msg)-sizeof(long),0);
						}
						sem_post(m_mutex);
						break;									
					}
					case 3: {//list sensors
						sem_wait(m_mutex);
						num = shm->num_keys;
						for(i = 0;i < num; i++){
							printf("!!id do sensor: !%s! with key: !%s! !!\n",shm->key_values[i].id,shm->key_values[i].key);
							
							sprintf(msg.mensagem,"id: | %s |    key | %s |\n",shm->key_values[i].id,shm->key_values[i].key);
							msgsnd(msqid,&msg, sizeof(msg)-sizeof(long),0);
						}
							
						sem_post(m_mutex);				
						break;
					}
					case 4: {//criar um alerta
						
						found = 1;
						
						if (size < num_max_alerts){	
							sem_wait(m_mutex);
							for(i=0;i<shm->num_keys;i++){//key tem que existir na shm
								if(strcmp(shm->key_values[i].key,proc.alerta.a_key)==0){
									printf("Key exists\n");
									shm->alert_values[size] = proc.alerta;
									size++;
									printf("!!Alert added!!!\n");
									sprintf(msg.mensagem,"Alert added\n");
									msgsnd(msqid,&msg,sizeof(msg)-sizeof(long),0);
									shm->num_alerts++;
									found = 0;
								}else{
									printf("!!Alert was not created!!\n");
								}
							}
							
							sem_post(m_mutex);	
							
							
						}else{
							printf("No more space for alerts!\n");
						}	
						
					
					break;
					}
					case 5: {//eliminar alertas
						if (size == 0){
							printf("!!!Empty alerts!!!\n");
						}else{
							sem_wait(m_mutex);
							for(i=0;i<size;i++){
								if(strcmp(shm->alert_values[i].a_id,proc.alerta.a_id)==0){
									for(int j = i;j<size;j++){
										shm->alert_values[j] = shm->alert_values[j + 1];
									}
									size--;
									shm->num_alerts--;
									sprintf(msg.mensagem,"Alert deleted\n");
									msgsnd(msqid,&msg,sizeof(msg)-sizeof(long),0);
									printf("Alert deleted\n");	
																			
								}
							}
							sem_post(m_mutex);					
						}
					
					break;
					}
					case 6: {
						if (size == 0){
							printf("!!!Empty alerts!!!\n");
							sprintf(msg.mensagem,"Empty alerts!\n");
							msgsnd(msqid,&msg,sizeof(msg)-sizeof(long),0);
						}else{
							sem_wait(m_mutex);
							
							for(i=0;i<size;i++){
								printf("!!Alert id: %s--Alert key: %s--Alert min: %d--Alert max: %d!!!\n",shm->alert_values[i].a_id,shm->alert_values[i].a_key,shm->alert_values[i].a_min,shm->alert_values[i].a_max);
								
								sprintf(msg.mensagem,"%s | %s | %d | %d\n",shm->alert_values[i].a_id,shm->alert_values[i].a_key,shm->alert_values[i].a_min,shm->alert_values[i].a_max);
								msgsnd(msqid,&msg,sizeof(msg)-sizeof(long),0);
							}
							sem_post(m_mutex);
						}
						
					break;
					}
				}
				
			}
			else{//vai ser um sensor!!
				//if there is space
				if(shm->num_keys <= num_max_keys){
					sem_wait(m_mutex);
					//finds key in shared memory
					int find_key = -1;
					for(i = 0;i < shm->num_keys; i++){
						if(strcmp(shm->key_values[i].key,proc.key)==0){
							find_key = i;
							break;
						}
					}
					if(find_key == -1){
						//key was not found, add to shared memory
						strcpy(shm->key_values[shm->num_keys].key,proc.key);
						strcpy(shm->key_values[shm->num_keys].id,proc.id);
						shm->key_values[shm->num_keys].min = proc.valor;
						shm->key_values[shm->num_keys].max = proc.valor;
						shm->key_values[shm->num_keys].ultimo = proc.valor;
						shm->key_values[shm->num_keys].n++;
						shm->num_keys++;
						printf("**key !%s! added to shm**\n",proc.key);
					}else{
						//key already existes, updates values
						int v =proc.valor;
						shm->key_values[find_key].ultimo = proc.valor;
						shm->key_values[find_key].n = shm->key_values[find_key].n + 1;
						
						if(v>shm->key_values[find_key].max){
							shm->key_values[find_key].max = v;
						}
						if(v<shm->key_values[find_key].min) {
							shm->key_values[find_key].min = v;
						}else if(shm->key_values[find_key].min == 0){
							shm->key_values[find_key].min = v;
						}
						
						
						printf("**key !%s! updated in shm**\n",proc.key);
						
					}
					sem_post(m_mutex);
				}else{
					printf("!!!No more room for keys..!!!\n");
					
					sprintf(info,"[WORKER] No more room for keys..");		
					write_logfile(info);
					
				}
				
				
				
		
		}
	
	sem_wait(m_mutex);		
	shm->worker_values[id].estado = true;
	sem_post(m_mutex);
	pthread_mutex_lock(&shm->mutex_d);
	pthread_cond_signal(&shm->full);
	pthread_mutex_unlock(&shm->mutex_d);	
	sem_post(&shm->sem_worker);
	}	
	
}

void alerta(){
	//int i,j;
	
	sprintf(info,"Alert Watcher running\n");
	write_logfile(info);
	/*while(1){
		sleep(50);
		bool find_key = false;
		
		if(shm->num_alerts > 0 ){
			sem_wait(m_mutex);
			for(i=0;i<shm->num_alerts;i++){
				for(j=0;j<shm->num_keys;j++){
					if(strcmp(shm->alert_values[i].a_key,shm->key_values[j].key)==0){
						
						if(shm->key_values[j].ultimo > shm->alert_values[i].a_max && shm->key_values[j].ultimo < shm->alert_values[i].a_min){
							printf("Alert!\n");
							sprintf(info,"Alert!\n");
							write_logfile(info);
							find_key = true;
							break;
						
						}
						if(shm->key_values[j].ultimo > shm->alert_values[i].a_max){
							printf("[ALERT WATCHER] !Alert! ID[%s] Maximum value reached %d > %d!\n",shm->alert_values[i].a_id,shm->key_values[j].ultimo,shm->alert_values[i].a_max);
							sprintf(info,"Alert maximum value reached\n");
							write_logfile(info);
							find_key = true;
							break;
						}
						else if(shm->key_values[j].ultimo < shm->alert_values[i].a_min){
							printf("[ALERT WATCHER] !Alert! ID:[%s] Minimun value reached %d < %d!\n",shm->alert_values[i].a_id,shm->key_values[j].ultimo,shm->alert_values[i].a_min);
							sprintf(info,"Alert minimum value reached\n");
							write_logfile(info);
							find_key = true;
							break;
							
						}
						
					}
				}
				if(find_key == true) break;
			}
			sem_post(m_mutex);
		}
		
	
	
	
	}*/
	
	exit(0);
}


   //funcao INTERNAL QUEUE
   

void insert(Proc_struct newProc){
    int i;
    
    if(var < tam_max_queue){
    	for (i = var - 1; i >= var; i--){       
        	queue[i] = queue[i - 1];           
    	}
    	
     	queue[var]=newProc; 
     	
     	
    }else{
    	printf("Internal queue full!\n");
    }
	
	
}

Proc_struct removeFirstElement() {
    int i;
    // shift elements to the left
    Proc_struct first = queue[0];
    for (i = 0; i < tam_max_queue - 1; i++) {
        queue[i] = queue[i+1];
    }
	var --;
    
    return first;
}
     


