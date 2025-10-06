#include <arpa/inet.h> // inet_addr()
#include <netdb.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h> // bzero()
#include <sys/socket.h>
#include <unistd.h> // read(), write(), close()
#include <string.h>
#include <stdlib.h>
#include <stdio.h>
#include <dirent.h>
#include <pthread.h>
#include <errno.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <fcntl.h>
#include <sys/time.h>
#include <time.h>
#include <stdbool.h>
#include <unistd.h>
#include <signal.h>
#include <limits.h>
#include <stdint.h>

// Subject descriptors
#define NONE 0
#define WEATHER 1
#define NEWS 2


pthread_t thread_id = 0;

//Global variable to hold the file descriptor for the server socket
int master_fd;

//Gloabl socket address struct to hold the address of the server
struct sockaddr master_addr;

// Keeps track of socket number used
int sock = -1;


/**********************************************
 * int_to_ten_len_char
   - translates an integer to a string of length 10, with space chars before the integer
     to ensure the string is 10 chars long and returns this string
   - used when messages are sent to clients and exactly 10 bytes are required (sends message len)
************************************************/
char* int_to_ten_len_char(int val){
	
	// Allocate memory
	char* arr = calloc(11, sizeof(char));
	
	// Translate integer values to chars and add to string
	while(val){
		char c[1] = {(val % 10)+48};
		strcat(arr, c);
		val /= 10;
	}
	
	// Place numbers at the end of the string
	char t = arr[0]; arr[0] = arr[9]; arr[9] = t;
		 t = arr[1]; arr[1] = arr[8]; arr[8] = t;
		 t = arr[2]; arr[2] = arr[7]; arr[7] = t;
		 t = arr[3]; arr[3] = arr[6]; arr[6] = t;
		 t = arr[4]; arr[4] = arr[5]; arr[5] = t;
	
	// Replace '\0' chars with space chars
    for (int i = 0; i < 10; i++) {
		if (arr[i] == '\0') arr[i] = ' ';
	}
		
	return arr;
}


/**********************************************
 * rcv_msg_from_server
   - waits to receive a message of arbitrary length from the server on the socket spcified
     and return the message.
   - ... RECEIVING PROTOCOL
     1. Receive a 10 byte message which specifies length of message
     2. Receive the message
     3. Send "MSG_ACK" to server
************************************************/
char* rcv_msg_from_server(int sock) {
	
	// Read msg length from server
	char len_str[10] = {0, 0, 0, 0, 0, 0, 0, 0, 0, 0};
	read(sock, len_str, 10);
	
	// Read message
	char* msg = calloc(atoi(len_str)+1, sizeof(char));
	read(sock, msg, atoi(len_str));
	
	write(sock, "MSG_ACK", 7);
	
	return msg;
	
}


/**********************************************
 * send_msg_to_server
   - sends a message of arbitrary length to the server on the socket specified
   - returns 0 if no errors and 1 otherwise
   - ...SENDING PROTOCOL...
     1. Message length is converted to string and sent to server
     2. The message is then sent to server
     3. Server receives the message "MSG_ACK" from the server
************************************************/
int send_msg_to_server(int sock, char* message){
	
	// Get length of message and put in string
	char* len_str = int_to_ten_len_char(strlen(message));
	char ack_msg[7];
	
	write(sock, len_str, 10);				// Transmit length
	write(sock, message, atoi(len_str));	// Transmit message
	read(sock, ack_msg, 7);					// Read ACK
	
	if (strcmp(ack_msg, "MSG_ACK")) return 1;
	
	free(len_str);
	return 0;
	
}


/**********************************************
 * exit_process
   - handler when client is given ^C or sigint 
   - exits process and sends disconnect message
************************************************/
void exit_process (int signo) {
	
	printf("\nExiting Process\n");
	
	if (sock != -1) send_msg_to_server(sock, "DISC");
	
	exit(0);
	
}


/**********************************************
 * setup_connection
   - port is the number of the port you want the client to connect to
   - initializes the connection to the server
   - if setup_connection encounters any errors, it will call exit().
************************************************/
int setup_connection(int port) {
    // Create a sockaddr_in struct to hold the address of the server
    struct sockaddr_in server_addr;  
    
    // Integer for socket ID
    int sockfd;
    

    // Create a socket and save the file descriptor to sockfd
    if((sockfd = socket(PF_INET, SOCK_STREAM, 0)) == -1) {
       perror("Socket Returned Error. Exiting Process\n");
       exit(1);
    }
   
    // Assign IP, PORT to the sockaddr_in struct
    server_addr.sin_family = PF_INET;
    server_addr.sin_addr.s_addr = htonl(INADDR_ANY);
    server_addr.sin_port = htons(port);

    // Connect to the server
    if (connect(sockfd, (struct sockaddr *)&server_addr, sizeof(server_addr)) == -1){
      perror("Failed to connect.\n");
      return -1;
    }
   
    // Return the file descriptor for the socket
    return sockfd;
}


/**********************************************
 * main
   - sets up TCP connection and goes through init process.
   - Allows users to send messages on one valid subject.
   - Waits for disconnect
   - ...SETUP PROTOCOL...
      1. The client name and CONN ("NAME,CONN") is sent to the server.
      2. The server responds with "CONN_ACK"
      3. The client sends "PUB" to inform server it is a publisher
      4. The server responds with "PUB_ACK"
      5. The user is prompted to enter a subject to publish for. These
         requests are sent to the server and once a valid subject is
         selected the server will response with "SUB_ACK"
      6. The user is now prompted to type messages. Once entered, they
         are formatted to the form "NAME,PUB,SUBJECT,msg" and sent.
		 (Also polls for DISC).
************************************************/
int main() {
	
	char* garb = calloc(1, sizeof(char)); // Only for string formatting
	
	// Setup ^C handler
	signal(SIGINT, exit_process);
	
	// conn_msg is going to be "NAME,CONN"
	char* conn_msg = calloc(100, sizeof(char));
	
	// Prompt user to enter client name. This is then appended to conn_msg.
	printf("Enter Client Name: ");
	scanf("%[^\n]s", conn_msg);
	scanf("%c", &garb[0]);
	strcat(conn_msg, ",CONN");
	sock = setup_connection(8000);
	
	// Send CON message with client name, first send length of message
	send_msg_to_server(sock, conn_msg);
	
	// Copy conn message to a string called client_name
	char* client_name = calloc(100, sizeof(char));
	strcpy(client_name, conn_msg);
	client_name[strlen(client_name)-5] = '\0'; // ",CONN" is not part of client name
	free(conn_msg);
	
	// Check if conn_ack is received.
	char* con_ack = rcv_msg_from_server(sock);
	if (strcmp(con_ack, "CONN_ACK")) printf("CONN_ACK not recived\n");
	free(con_ack);

	// Send "SUB" to tell server this client is a subscriber
	send_msg_to_server(sock, "PUB"); // Tell the server which kind of message this is.
	char* res = rcv_msg_from_server(sock);
	if (strcmp(res, "PUB_ACK")) {
		printf("PUB_ACK not recived\n"); 
		printf("%s\n", res);
	}
	free(res);
	
	
	printf("\nEnter the subject for which you would like to send messages.\n");
	printf("Enter DISC to disconnect from the server\n");
	
	// This will save the subject the publisher has subscribed (is sending messages) to.
	char* subscription_type = calloc(100, sizeof(char));

	// Continue to poll the user until the server acks it received a valid subject.
	while (1) {
		
		// Get string for subscription type
		scanf("%[^\n]s", subscription_type);
		scanf("%c", &garb[0]);
		
		// Convert string to uppercase
		for (int i = 0; i < strlen(subscription_type); i++) {
			if (subscription_type[i] >= 'a' && subscription_type[i] <= 'z') subscription_type[i] -= 32;
		}
		
		// If DISC is entered, then start disconnect process which will end the process.
		if (!strcmp(subscription_type, "DISC")) {
			send_msg_to_server(sock, subscription_type);
			char* disc_msg = rcv_msg_from_server(sock);
			if (strcmp(disc_msg, "DISC_ACK")) {
				printf("Disconnect ACK message not recivied. Try Again\n");
				free(disc_msg);
				continue;
			}
			return 0;
		}
		
		// Create message in the form of "NAME,SUB,subject"
		char* send_msg = calloc(200, sizeof(char));
		strcpy(send_msg, client_name);
		strcat(send_msg, ",SUB,");
		strcat(send_msg, subscription_type); 
		
		// Send message to server
		send_msg_to_server(sock, send_msg);
		char* rcv_msg = rcv_msg_from_server(sock);
		
		// If "SUB_ACK" is recived, then exit the while loop and move to message mode.
		// Otherwise, the error is printed and the user is polled for another subject.
		if (!strcmp(rcv_msg, "SUB_ACK")) {printf("Subscribe Succussful\n"); free(rcv_msg); free(send_msg); break;}
		else printf("%s\n", rcv_msg);
		free(send_msg);
		free(rcv_msg);
	}

	printf("\nEnter the message(s) you want to send.\n");
	printf("Enter DISC to disconnect from the server\n");
	
	
	// When the user types a message, prepend to correct format and send
	// to the server. Then wait for another message.
	while(1) {
		
		// Poll user for message
		char* msg = calloc(1000, sizeof(char));
		scanf("%[^\n]s", msg);
		scanf("%c", &garb[0]);

		// If the message is "DISC", then disconnect with server. Process also ends.
		if (strlen(msg) == 4) {
			char* disc_check = calloc(4, sizeof(char));
			strcpy(disc_check, msg);
			// Convert string to uppercase
			for (int i = 0; i < strlen(disc_check); i++) {
				if (disc_check[i] >= 'a' && disc_check[i] <= 'z') disc_check[i] -= 32;
			}
			if (!strcmp(disc_check, "DISC")) {
			send_msg_to_server(sock, "DISC");
			char* disc_msg = rcv_msg_from_server(sock);
			
			// If "DISC_ACK" is not received, assume disconnect did not work and don't exit process
			if (strcmp(disc_msg, "DISC_ACK")) {
				printf("Disconnect ACK message not recivied. Try Again\n");
				free(disc_msg); free(msg);
				continue;
			}
			
			free(disc_msg); free(msg); free(disc_check);
			close(sock);
			printf("Disconnected From Server, ending process.\n");
			return 0;
			
			}
		
		}
		
		
		// Prepend message to "NAME,PUB,subject,msg"
		char* send_msg = calloc(1000, sizeof(char));
		strcpy(send_msg, client_name);
		strcat(send_msg, ",PUB,");
		strcat(send_msg, subscription_type);
		strcat(send_msg, ",");
		strcat(send_msg, msg);
		send_msg_to_server(sock, send_msg);
		
		
		// Receive message. If this is "MSG_ACK", then the server received the message
		// and saved it to be published. Otherwise an error is printed and message not
		// received correctly by server.
		char* rcv_msg = rcv_msg_from_server(sock);
		if (!strcmp(rcv_msg, "MSG_ACK")) printf("Message Send Succussful\n\n");
		else printf("%s\n", rcv_msg);
		
		free(rcv_msg);
		free(send_msg);
		free(msg);
		
		printf("\n");
	}
	
	return 0;
}









