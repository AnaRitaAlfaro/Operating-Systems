/*************************************/
/*Ana Patricia Gonçalves,2002009904  */
/*Ana Rita Ferreira Alfaro,2013150362*/
/*************************************/

#include "header.h"
#define MAX_USER 1

msgqueue msg;
int menu();
Proc_struct user;

void terminate(){
	
	while(wait(NULL)!=-1);
	//remove the named pipes
	unlink(PIPE_CONSOLE);
	
	
	printf("Console closing program... \n");
	exit(0);
	
} 
void sigint_c(int signum){
	
	printf("\nCtrl-C signal recieved\n");
	terminate();
	exit(0);
}

void *ler_msg (void* arg){

	while(1){
		
		
		if(msgrcv(msqid,&msg,sizeof(msg)-sizeof(long),1,0)== -1){
        	perror("Message queue!\n");
        	
    	}
    	printf("%s",msg.mensagem);
    
	}
	pthread_exit(NULL);
}

void user_console(int id){
	
	
	int opc;
	
	
	user.proc = getpid();
	strcpy(user.key,"USER");
	printf("opening pipe console pipe\n");
	//open the pipe for writing 
	if ((fd_user = open(PIPE_CONSOLE, O_WRONLY)) < 0){
		perror("Cannot open Console_pipe for writing\n");
		exit(0);
	}
	
	while(1){
		printf("\n1 - Stats; 2 - Reset; 3 - Sensores; 4 - Criar Alertas; 5 - Apagar Alertas; 6 - Listar Alertas\n");
		scanf("%d",&opc);
		while (opc >7 || opc <1){
        	printf("Wrong choice\n");
        	printf("Please choose again: ");
        	scanf("%d", &opc);
       
    	}
		
		switch(opc){
			case 1: {//stats
				user.valor = opc;
            	write(fd_user,&user,sizeof(Proc_struct));
            	
			break;
			}
			case 2: {//reset
				user.valor = opc;
            	write(fd_user,&user,sizeof(Proc_struct));
            	
				break;
			}
			case 3: {//sensores
				user.valor = opc;
            	write(fd_user,&user,sizeof(Proc_struct));
            	
            
			break;
			}
     		case 4: {//cria alertas
     		
				user.valor = opc;
				printf("id: ");
            	scanf("%s",user.alerta.a_id);
            	if (rightlength(user.alerta.a_id) == 0){
     				printf("Correct size\n");
     				}else{
     					while(rightlength(user.alerta.a_id) != 0){
     						printf("Wrong size\n");
     						printf("id: ");
            				scanf("%s",user.alerta.a_id);
     					}		
				}
     				
            	printf("\nkey: ");
            	scanf("%s",user.alerta.a_key);
            	printf("\nmin: ");           
            	while(scanf("%d",&user.alerta.a_min)!=1){
            		printf("Must be a number:\n");
            		while(getchar()!= '\n'){
            			printf("Min: \n");
            		}
            	}         	
            	printf("\nmax: ");
            	while(scanf("%d",&user.alerta.a_max)!=1){
            		printf("Must be a number:\n");
            		while(getchar()!= '\n'){
            			printf("Max: \n");
            		}
            	}
            	           	
            	write(fd_user,&user,sizeof(Proc_struct));
            	
            	
            	break;
         	}
            case 5:{//apagar alertas
           		user.valor = opc;
           		
            	printf("Delete alert insert id: ");
            	scanf("%s",user.alerta.a_id);
            	
            	write(fd_user,&user,sizeof(Proc_struct));
            	
            	
           		break;
            }
            case 6:{//listar alertas
            	user.valor = opc;
            	write(fd_user,&user,sizeof(Proc_struct));
            	
            	break;
            }
            case 7:{
            	terminate();
            
            break;
            }
            default:{
        
            	perror("Error\n");
           
            break;
    		} 
		}
		
		sleep(1);
		
		
	}
	
		
	
	exit(0);
}




int main(int argc,char *argv[]){

	signal(SIGINT,sigint_c);
	pthread_t thread[1];
	
	pthread_create(&thread[0],NULL,ler_msg,NULL);
	
	read_file();
	
	if (argc != 2){
		perror("Error\n");
		exit(0);
	}
	
	strcpy(user.id,argv[1]);
	if (rightlength(user.id) == 0){
     	printf("User id %s\n", user.id);
     }
     else{
     	printf("Wrong size\n");
     	exit(0);
	}
	
	
	int i;
	for(i = 0;i < MAX_USER; i++){
		if(fork()==0){
			
			
			printf("[User] nº %d with pid [%d] created\n",i,getpid());
			int id = atoi (user.id);
			user_console(id);
			
			exit (0);
		}
	}
	
	
	
	
	for (i = 0;i < MAX_USER; i++){
		wait(NULL);
	}
	
	pthread_join(thread[0],NULL);
	return 0;
	
}
