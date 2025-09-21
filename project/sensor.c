/*************************************/
/*Ana Patricia Gonçalves,2002009904  */
/*Ana Rita Ferreira Alfaro,2013150362*/
/*************************************/

#include "header.h"


Proc_struct sensor;
int num_msg=0;

#define DEBUG
#ifdef DEBUG
void terminate_s(){

	while(wait(NULL)!=-1);
	close(fd_sensor);
	unlink(PIPE_SENSOR);
	
	printf("Sensor closing program...\n");
	exit(1);
	
}
void sigint_s(int signum){
	if(signum == SIGINT){
		printf("Ctrl-C signal received\n");
		terminate_s();
		exit(0);
	}
	if(signum == SIGTSTP){
		printf("Ctrl-Z signal received\n");
		printf("This process wrote in the named pipe %d times\n",num_msg);
	}
}
void sensor_P(int min,int max,int br){
	
	int num;
	
	while(1){
		srand(time(NULL));
		num = min+ rand() % (max-min);
		sensor.valor = num;
		
		write(fd_sensor,&sensor,sizeof(Proc_struct));
		printf("[SENSOR] %s sending data through PIPE_SENSOR: %d\n",sensor.id,sensor.valor);
		num_msg++;
		sleep(br);
	}
	
	
	exit(0);
}
#endif



int main(int argc,char *argv[]){

	signal(SIGINT,sigint_s);
	signal(SIGTSTP,sigint_s);
	read_file();
	
	if (argc != 6){
		printf("Error\n");
		exit(0);
	}
	
	strcpy(sensor.id,argv[1]);
	if (rightlength(sensor.id) == 0){
     	printf("Sensor id %s\n", sensor.id);
     }
     else{ 
     	printf("Wrong size\n");
     	exit(1);
	}
	
	int min,max,intervalo;
	
	intervalo =atoi(argv[2]);
	strcpy(sensor.key,argv[3]);
	min = atoi(argv[4]);
	max = atoi(argv[5]);
	
	printf("intervalo %d\n", intervalo);
	printf("key %s\n", sensor.key);
	printf("min %d\n", min);
	printf("max %d\n", max);

	int i;
	
	if ((fd_sensor = open(PIPE_SENSOR, O_WRONLY)) < 0){
		perror("Cannot open Sensor_pipe for writing\n");
		exit(0);
	}
	printf("Sensor pipe is open for writing!\n");
	
	
	if(fork()==0){
			
		printf("[Sensor] with pid [%d] created\n",getpid());
		
		sensor_P(min,max,intervalo);
		close(fd_sensor);
		exit (0);
	}
	
	for (i = 0;i < num_max_sensors; i++){
		wait(NULL);
	}
	terminate_s();
	return 0;
	
}
