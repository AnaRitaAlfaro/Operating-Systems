CC=gcc
OBJS=home.o user.o sensor.o
FLAGS=-pthread -lrt -D_REENTRANT -Wall 
PROG=prog

all:	${PROG}

clean:
			rm ${OBJS} *~ ${PROG}

${PROG}:	${OBJS}
					${CC} ${FLAGS} ${OBJS} -o $@

.c.o:
			${CC} ${FLAGS} $< -c -o $@

###########################


home.o:	main.c header.h 
user.o: console.c header.h 
sensor.o: header.h sensor.c
