#include <arpa/inet.h>
#include <netdb.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/socket.h>
#include <unistd.h>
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


/*
  MessageList
   - Linked list structure to save messages sent by publishers
   - subject : will either be WEATHER or NEWS
   - id      : a unique identifier used by subscribers to find messages
   - message : message text
   - next    : a pointer to the next element (or NULL if the last element)
*/
typedef struct MessageLinkedList {
	int* subject;
	int* id;
	char* message;
	struct MessageLinkedList* next;
} MessageList;


/*
  IntList
   - Doubly Linked List which stores message IDs for subscriber clients
   - val     : a message identifier
   - next    : a pointer to the next element (or NULL if the last element)
   - prev	 : a pointer to the previous element (or NULL if the first element)
*/
typedef struct IntLinkedList {
	int* val;
	struct IntLinkedList* next;
	struct IntLinkedList* prev;
} IntList;


/*
  List
   - Linked list structure which saves information about current and disconnected clients including name,
     subscription, and list of message IDs.
   - client_name : a string which identifies a perticular client
   - subscriber  : will either be NEWS, WEATHER, NONE, or both (NEWS|WEATHER) for which subject(s) client
				   is subscribed.
   - next        : a pointer to the next element (or NULL if the last element)
   - front       : a pointer to the first element of a IntList of client IDs (or NULL if list empty)
   - back		 : a pointer to the last element of a IntList of client IDs (or NULL if list empty)
*/
typedef struct DataLinkedList {
	char* client_name;
	int* subscribed;
	struct DataLinkedList* next;
	IntList* front;  // stores refrence to list of messages which need to be sent
	IntList* back;   // stores back of this list
} List;



/*
	Lock that ensures that socket number is returned to the appropriate thread.
	When a connection is received, the lock is aquired to prevent another client
	connecting at the same time and overriding the volatile socket ID variable. 
*/
pthread_mutex_t server_socket_access 	=  PTHREAD_MUTEX_INITIALIZER;

/*
	Lock that ensures that only one thread at a time is accessing linked lists.
*/
pthread_mutex_t linked_list_access		=  PTHREAD_MUTEX_INITIALIZER;

/*
	Stores the message ID of the next message which is to be sent. This ensures
	each new message will have a new, unique ID.
*/
int id_counter = 1;

int master_fd;						// Holds the socket fd
struct sockaddr master_addr;		// Socket address struct

pthread_t thread_id = 0;			// Thread ID container


/* 
	List which stores information about every client, which messages must be sent,
	and subscriptions.
*/ 
List *clientIDs;

/*
	List which stores all messages which have been published.
*/
MessageList *messages;





/**********************************************
 * exit_process
   - handler when server is given ^C or sigint
   - frees memory from all linked lists 
   - exits process
************************************************/
void exit_process (int signo) {
	
	pthread_mutex_lock(&linked_list_access);
	printf("\nExiting Process\n");
	
	// Free Allocated Memory in linked list
	List* c = clientIDs;
	while (c != NULL) {
		List* n = c->next;
		IntList* l = c->front;
		while (l != NULL) {
			IntList* m = l->next;
			free(l->val);
			free(l);
			l = m;
		}
		free(c->client_name); free(c->subscribed);
		free(c);
		c = n;
	}
	exit(0);
}

/**********************************************
 * getLast_IntList
   - returns the integer value at the end of an IntList, and removes that element from the list
   - used to get the message ID for message which needs to be retrived 
   - if the list is empty, 0 is returned
************************************************/
int getLast_IntList(List* list) {
	
	// Empty list case
	if (list->back == NULL) return 0;	
		
	// Get last element and place value in integer
	IntList* ref = list->back;
	int returnVal = *ref->val;
	
	// Remove the last element from the list
	if (list->back == list->front) {
		
		list->back = NULL;
		list->front = NULL;
		
	} else {
		
		list->back = list->back->prev;
		if (list->back != NULL) list->back->next = NULL;
	}
	
	// Free memory and return last value
	free(ref->val);
	free(ref);
	return returnVal;

}


/**********************************************
 * appendNew_IntList
   - adds a new integer to the front of an IntList, which informs a subscriber of a message 
     that needs to be sent.
   - Newer message IDs are stored at the front of the list, older messages at the back
************************************************/
void appendNew_IntList(List* list, int val) {
	int* v = calloc(1, sizeof(int)); *v = val;
	IntList* add = calloc(1, sizeof(IntList));
	
	// Empty list case
	if (list->front == NULL) {
		add->prev = NULL;
		add->next = NULL;
		add->val = v;
		list->front = add;
		list->back = add;
		
	} 
	
	// Not empty list case
	else {
		add->prev = NULL;
		add->val = v;
		add->next = list->front;
		list->front = add;
		list->front->next->prev = list->front;
		
	}
}

/**********************************************
 * prependNew_IntList
   - adds a new integer to the back of an IntList, which informs a subscriber of a message 
     that needs to be sent.
   - Newer message IDs are stored at the front of the list, older messages at the back
************************************************/
void prependNew_IntList(List* list, int val) {
	
	// Allocate memory and declare
	int* v = calloc(1, sizeof(int)); *v = val;
	IntList* add = calloc(1, sizeof(IntList));
	
	// Empty list case
	if (list->back == NULL) {
		add->prev = NULL;
		add->next = NULL;
		add->val = v;
		list->front = add;
		list->back = add;
	} 
	
	// Not empty list case
	else {
		add->next = NULL;
		add->prev = list->back;
		add->val = v;
		list->back = add;
		list->back->prev->next = list->back;
	}
	
}



/**********************************************
 * search_messages
   - searches through MessageList given an id value and returns the message string
     which corresponds to that id.
   - Subscribers will use this fuction to get a message when they have messages which need
     to be revived.
************************************************/
char* search_messages(MessageList* list, int id_val) {
	
	if (list == NULL) return NULL;		// Empty list chance
	
	// Search through the list until the message with id_val is found
	MessageList* curr_node = list;		
	while (*curr_node->id != id_val) {
		if (curr_node->next == NULL) return NULL;
		curr_node = curr_node->next;
	}
	
	// Allocate memory for string and return string.
	char* msg = calloc(1+strlen(curr_node->message), sizeof(char));
	strcpy(msg, curr_node->message);
	return msg;
	
}


/**********************************************
 * retrive_message_ids
   - searches through messages and appends their message IDs to the client list if
     their subject matches the subject subscribed.
   - Used when a subscriber subscribes to a new subject, and needs to retrive the backlog of messages.
************************************************/
void retrive_message_ids(MessageList* messages, List* client, int subject) {
	
	// Empty list case
	if (messages == NULL) return;
	
	// Search through the entire list and append messages with matching subjects.
	while (messages != NULL) {
		if (*messages->subject == subject) prependNew_IntList(client, *messages->id);
		messages = messages->next;
	}

}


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
 * send_msg_to_client
   - sends a message of arbitrary length to a client on the socket specified
   - returns 0 if no errors and 1 otherwise
   - ...SENDING PROTOCOL...
     1. Message length is converted to string and sent to client
     2. The message is then sent to client
     3. Server receives the message "MSG_ACK" from the client
************************************************/
int send_msg_to_client(int sock, char* message){
	
	// Get 10 char string with length to send
	char* len_str = int_to_ten_len_char(strlen(message));
	char ack_msg[7];
	
	write(sock, len_str, 10);				// 1. Send length
	write(sock, message, atoi(len_str));	// 2. Send message
	read(sock, ack_msg, 7);					// 3. Wait for "MSG_ACK"
	free(len_str);
	
	// Wait for acknowledgement
	if (strcmp(ack_msg, "MSG_ACK")) return 1;
	
	return 0;
	
}



/**********************************************
 * rcv_msg_from_client
   - waits to receive a message of arbitrary length from a client on the socket spcified
     and return the message.
   - ... RECEIVING PROTOCOL
     1. Receive a 10 byte message which specifies length of message
     2. Receive the message
     3. Send "MSG_ACK" to client
************************************************/
char* rcv_msg_from_client(int sock) {
	
	// Get length from client
	char len_str[10];
	read(sock, len_str, 10);
	
	// Receive message from client
	char* msg = calloc(atoi(len_str)+1, sizeof(char));
	read(sock, msg, atoi(len_str));
	
	write(sock, "MSG_ACK", 7);
	
	return msg;
	
}



/**********************************************
 * search_ll
   - Seaches clients list for a givin client name. If found, that node is returned.
     If not, the NULL is sent.
   - When clients connect, their name is checked to see if that client has already connected.
************************************************/
List* search_ll(List* clients, char* clinet_name){
	
	// Empty clients list case
	if (clients == NULL) return NULL;
	
	// Search through list until match is found and return the node 
	List* curr_node = clients;
	while (strcmp(curr_node->client_name, clinet_name)) {
		curr_node = curr_node->next;
		if (curr_node == NULL) break;
	}
	
	return curr_node;
}



/**********************************************
 * init
   - Setup a connection on a given port
************************************************/
void init(int port) {
	
	int fd;
	struct sockaddr_in server_addr;		// Holds the address of the server
	
	// Creates a socket and saves the fd
	fd = socket(PF_INET, SOCK_STREAM, 0);

	
	int enable = 1;
	setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, (char*)&enable, sizeof(int));
	
	// Bind the socket to the provided port.
	server_addr.sin_family = PF_INET;
	server_addr.sin_addr.s_addr = htonl(INADDR_ANY);
	server_addr.sin_port = htons(port);
	bind(fd, (struct sockaddr*) &server_addr, sizeof(server_addr));
	
	//  Set socket to listen for connections
	listen(fd, 20);
	
	master_fd = fd;
	
	printf("Server started on Port %d\n", port);
	
}



/**********************************************
 * accept_connection
   - accepts a connection and return the new fd for the client connection
************************************************/
int accept_connection() {
	
	struct sockaddr_in server_addr;
	socklen_t addr_len = sizeof(server_addr);
	int newsock = accept(master_fd, (struct sockaddr*) &server_addr, &addr_len);
	
	return newsock;
}



/**********************************************
 * connection
   - Responsible for both subscriber and publisher communication. When a client connects, thread is created and this 
     function is run, which will remain running until the client disconnects
   - Threads will first go through an initation sequence and then enter a mode where they wait to receive messages
     in either subscriber mode or publisher mode.
   - Responsable for error checking messages from clients
   - ...INITATION SEQUENCE...
      1. Server waits to receive client message, which includes client name ("NAME,CONN")
      2. Server sends client "CONN_ACK" is correct message received. Otherwise connection is closed
      3. Server waits for either the message "SUB", or "PUB" to specify if publisher or subscriber. Other messages
         will be discarded and the server will continue to wait.
      4. If "SUB", "SUB_ACK" is sent and if "PUB", "PUB_ACK" is sent to client. This is the end of the init sequence
   - SUBSCRIBER:
      1. Subscribers connect and their name is compared to all previous client names. If this client is reconnecting,
         then missed messages are transmitted and subscription status maintained. If this client is new, a new node
         is created in clients list to account for this.
      2. The thread will wait for various types of messages from the client
            a. NAME,SUB,SUBJECT : If the subject is valid and the client is not already subscribed, the subscription
               status will be updated and all messages with that subject will be transmitted. If invalid subject, an
               error is sent to the client
            b. _MESSAGE? : The thread will check the clients IntList to see if there is a message ID which is queued,
               if so the back element of IntList is retrived and the proper message is transmitted. If the list is
               empty, the message "NO" is sent. The clients will send the "_MESSAGE?" message frequently.
            c. DISC : The connection is closed and the thread ended
   - PUBLISHER:
      1. Publishers connect and their name is saved but not compared like subscriber names. Publihsers will subscribe
         to only one subject for which it will publish messages.
      2. The publishers will then be able to send messages which are saved on the server and sent to proper clients.
      3. The thread will wait for various types of messages from the client
            a. NAME,SUB,SUBJECT : If the subject is valid and not already subscribed to a subject, the publisher will
               be set up to send messages for that subject (and can't change unless the process is rerun)
            b. NAME,PUB,SUBJECT,MSG : If the subject is valid, the publisher's message will be saved and then the server
               will send messages to subscriber clients.
            c. DISC : The connection is closed and the thread ended
       
************************************************/
void * connection(void *arg){
	
	// Get socket number and release lock
	int sock = *(int*) arg;
	pthread_mutex_unlock(&server_socket_access);
	
	// Read the CONN message from the client
	char* conn_name = rcv_msg_from_client(sock); 
	
	// See if message is valid by checking last five bytes are ",CONN"
	// If invalid, the socket is closed and the thread is ended
	if (strcmp(&conn_name[strlen(conn_name)-5],",CONN")) {send_msg_to_client(sock, "CON MSG ERROR\n"); close(sock); return NULL;}
	else send_msg_to_client(sock, "CONN_ACK");
	conn_name[strlen(conn_name)-5] = '\0'; // get rid of the ",CONN" in client name string
	
	// This should be either PUB or SUB to indicate type of client
	char* type = rcv_msg_from_client(sock);

	// If not PUB or SUB, continue to receive until "SUB" or "PUB" is received.
	while (strcmp(type, "SUB")&&strcmp(type,"PUB")) {
		send_msg_to_client(sock, "Error: Must indicate 'PUB' or 'SUB'");
		free(type);
		char* type = rcv_msg_from_client(sock);
	}
	
	// This is for SUBSCRIBERS. Will stay in this code block until disconnected.
	if (!strcmp(type, "SUB")) {
	    
	    // Send client ack
	    send_msg_to_client(sock, "SUB_ACK");
	
		// Search for if client is already in client list (has been connected in the past),
		// if so use that node. If not create a new client in the list. This node is used
		// as refrence for the rest of this thread.
		pthread_mutex_lock(&linked_list_access);
		List *client = search_ll(clientIDs, conn_name);
		if (client == NULL) {
			client = calloc(1, sizeof(List));
			client->subscribed = calloc(1, sizeof(int));
			client->client_name = conn_name;
			*client->subscribed = NONE;
			client->next = clientIDs;
			clientIDs = client;
			client->back = NULL;
			client->front = NULL;
		}
		pthread_mutex_unlock(&linked_list_access);	

		
		// This section is the recive messages portion of subscribers. Will stay in this loop until disconnected.
		while (1) {
			
			// Wait to receive a message
			char* msg = rcv_msg_from_client(sock);
			
			
			// Cleint is subscribing to WEATHER
			
			// weather string is "NAME,SUB,WEATHER". This is used to check weather client is attemptin to subscribe to weather
			char* weather = calloc(strlen(conn_name)+13,sizeof(char)); strcpy(weather,conn_name); strcat(weather, ",SUB,WEATHER"); 
			if (!strcmp(msg,weather)){
				
				// If already subscribed, then nothing is done
				if (*client->subscribed & WEATHER) send_msg_to_client(sock, "Already Subscribed");
				
				// If not subscribed, get all messages in server with subject and place in queue
				else { 
					*client->subscribed |= WEATHER;					// Append sub status in clients list
					send_msg_to_client(sock, "SUB_ACK");			// Send ACK
					pthread_mutex_lock(&linked_list_access);
					retrive_message_ids(messages, client, WEATHER);	// Add the message IDs of messages to queue for sending
					pthread_mutex_unlock(&linked_list_access);
				}
				free(msg); free(weather);
				continue;
			}
			free(weather);
				
			// Client is subscribing to NEWS
			
			// news string is "NAME,SUB,NEWS". This is used to check weather client is attemptin to subscribe to news
			char* news = calloc(strlen(conn_name)+10,sizeof(char)); strcpy(news,conn_name); strcat(news, ",SUB,NEWS"); 
			if (!strcmp(msg,news)){

				// If already subscribed, then nothing is done
				if (*client->subscribed & NEWS) send_msg_to_client(sock, "Already Subscribed");
				
				// If not subscribed, get all messages in server with subject and place in queue
				else { 
					*client->subscribed |= NEWS;					// Append sub status in clients list
					send_msg_to_client(sock, "SUB_ACK");			// Send ACK
					pthread_mutex_lock(&linked_list_access);
					retrive_message_ids(messages, client, NEWS);	// Add the message IDs of messages to queue for sending
					pthread_mutex_unlock(&linked_list_access);
				}
				free(msg); free(news);
				continue;
			}
			
			
			// Client is Disconnecting, send DISC message
			if (!strcmp(msg, "DISC")) {
				send_msg_to_client(sock, "DISC_ACK");
				free(msg);
				break;
			}
			
			
			// When "_MESSAGE?" is sent, the IntList (queue) is checked to see if any messages need to be sent.
			// If yes, then the oldest message is sent. If no, then "NO" is sent.
			if (!strcmp(msg, "_MESSAGE?")) {
				
				pthread_mutex_lock(&linked_list_access);
				
				// Get the message ID from the list. (returns 0 if empty)
				int msgId = getLast_IntList(client); // also removes last element
				
				// If no messages need to be sent, then send "NO"
				if (!msgId) {send_msg_to_client(sock, "NO");}
				
				// If there is a message, then find the message in messages list and send it.
				else {

					char* s_msg = search_messages(messages, msgId); 	// Find message
					send_msg_to_client(sock, s_msg);					// Send message
					char* rcv_msg = rcv_msg_from_client(sock);			// Receive "MSG_ACK" form client
					free(rcv_msg); free(s_msg);
				}

				free(msg);
				pthread_mutex_unlock(&linked_list_access);
				continue;
			}
			
			// If a message gets to here, there was an error. Potential errors will be checked
			// ERROR cases are below, 
			// 1. Message must be longer than client name
			if (strlen(msg) < strlen(conn_name)) {
				send_msg_to_client(sock, "Error 1: Invalid Client Name Provided");
				free(msg);
				continue;
			}
			
			// 2. Message cannot be the same length as client name. Either name is worng or there is no message.
			if (strlen(msg) == strlen(conn_name)) {
				
				if (strcmp(msg, conn_name)) {
					send_msg_to_client(sock, "Error 2a: Invalid Client Name Provided");
					
				} else {
					send_msg_to_client(sock, "Error 2b: Invalid Message - Only Client Name Provided");
				}
				free(msg);
				continue;
			}
			
			// 3. Client names must match
			int i = 0;
			for (;i < strlen(conn_name); i++) {
				if (conn_name[i] != msg[i]) break;}
			if (i < strlen(conn_name)) {
				send_msg_to_client(sock, "Error 3: Invalid Client Name Provided");
				free(msg);
				continue;
			} 
			
			// 4. Client name provided is too long
			if (msg[strlen(conn_name)] != ',') {
				send_msg_to_client(sock, "Error 4: Invalid Client Name Provided");
				free(msg);
				continue;
			}
			
			// 5. If there is name + ',' and nothing else, then there is an Error
			if (strlen(msg) == 1 + strlen(conn_name)) {
				send_msg_to_client(sock, "Error 5: Invalid Command Sent - Command was empty");
				free(msg);
				continue;					
			}
			
			// Create new cmd string to evaluate the command's validity
			char* cmd = calloc(1+strlen(&msg[strlen(conn_name)+1]),sizeof(char));
			strcpy(cmd, &msg[strlen(conn_name)+1]);
			
			// 6. If cmd is fewer than 3 chars long, then there is an error
			if (strlen(cmd) < 4) {
				send_msg_to_client(sock, "Error 6: Invalid Command");
				free(msg); free(cmd);
				continue;
			}
			
			
			// 7. DISC command should have no extra argments
			if (strlen(cmd) == 5) {
				
				if (!strcmp(cmd, "DISC,")) {
					send_msg_to_client(sock, "Error 7: DISC command should only be 'DISC' with no comma");
				}
				
			}
			
			// 8. If cmdlen == 4 and the string is not "SUB,", then it is an invalid command
			if (strlen(cmd) == 4 && strcmp(cmd, "SUB,")) {
				send_msg_to_client(sock, "Error 8: Invalid Command - Only SUB and DISC are valid commands");
				free(msg); free(cmd);
				continue;
			}
			
			// 9. If cmdlen > 4, then it is an invalid command
			if (strlen(cmd) > 4 && (cmd[0]!='S'||cmd[1]!='U'||cmd[2]!='B'||cmd[3]!=',')){
				send_msg_to_client(sock, "Error 9: Invalid Command");
				free(msg); free(cmd);
				continue;
			}
			
			// 10. Subscribed topic cannot be empty
			if (strlen(cmd) == 4) {
				send_msg_to_client(sock, "ERROR 10: Subscription Failed - Empty Subject");
				free(msg); free(cmd);
				continue;				
			}
			
			// String which contains the subject
			char* subject_str = calloc(strlen(&cmd[4])+1, sizeof(char));
			strcpy(subject_str, &cmd[4]);
			
			// 11. If subject is not WEATHER or NEWS, then there is an error
			if (strcmp(subject_str, "WEATHER") && strcmp(subject_str, "NEWS")) {
				send_msg_to_client(sock, "ERROR 11: Subscription Failed - Subject Not Found");
				free(msg); free(cmd); free(subject_str);
				continue;	
			}
			
			// 12. Should not reach here
			send_msg_to_client(sock, "ERROR 12: Unknown Error");
			free(msg); free(cmd); free(subject_str);

	}
	
	// This is for PUBLISHERS. Will stay in this code block until disconnected.
	} else if (!strcmp(type, "PUB")) {
		
		send_msg_to_client(sock, "PUB_ACK");	// Send PUB_ACK to client
		int subscribed = NONE;					// Keeps track of which subject messages are published on
		
		// This section is the recive messages portion of subscribers. Will stay in this loop until disconnected.
		while(1) {
			
			// Wait until a message is received from the client
			char* msg = rcv_msg_from_client(sock);
			
			// Cleint is subscribing to WEATHER
			char* weather = calloc(strlen(conn_name)+13,sizeof(char)); strcpy(weather,conn_name); strcat(weather, ",SUB,WEATHER"); 
			if (!strcmp(msg,weather)){
				
				// Publishers can only send messages to one subject, so check NEWS is not subscribed to
				if (subscribed == NEWS) send_msg_to_client(sock, "Publisher Already Subscribed to NEWS. Publisher cannot scubscribe to both WEATHER and NEWS");
				else if (subscribed == WEATHER) send_msg_to_client(sock, "Already Subscribed");
				else {
					subscribed = WEATHER;				 	// Update status
					send_msg_to_client(sock, "SUB_ACK");
					
				}
				free(msg); free(weather);
				continue;
			}
				
			// Client is subscribing to NEWS
			char* news = calloc(strlen(conn_name)+10,sizeof(char)); strcpy(news,conn_name); strcat(news, ",SUB,NEWS"); 
			if (!strcmp(msg,news)){
				
				// Publishers can only send messages to one subject, so check WEATHER is not subscribed to
				if (subscribed == WEATHER) send_msg_to_client(sock, "Publisher Already Subscribed to WEATHER. Publisher cannot scubscribe to both WEATHER and NEWS");
				else if (subscribed == NEWS) send_msg_to_client(sock, "Already Subscribed");
				else {
					subscribed = NEWS;						// Update status
					send_msg_to_client(sock, "SUB_ACK");
				}
				free(msg); free(news);
				continue;
			}

			
			// Client is Disconnecting
			if (!strcmp(msg, "DISC")) {
				send_msg_to_client(sock, "DISC_ACK");
				free(msg);
				break;
			}
			
			// Client is Publishing a message. Check to see message recived was of correct format. This will ensure
			// that the client name is correct and the subject matches the one that the publisher subcribed to.
			int cmp_var = 1;													// will be 0 if the message is valid
			if (subscribed == NEWS) {
				char* cmp_msg = calloc(strlen(conn_name)+12, sizeof(char));
				strcpy(cmp_msg, conn_name);
				strcat(cmp_msg, ",PUB,NEWS,");
				if (strlen(msg) < strlen(conn_name) + 11) cmp_var = 1;
				else {
					char t = msg[strlen(conn_name) + 10]; msg[strlen(conn_name) + 10] = '\0';
					cmp_var = strcmp(msg, cmp_msg);
					msg[strlen(conn_name) + 10] = t;
				}
				
				free(cmp_msg);
			}
			else if (subscribed == WEATHER) {
				char* cmp_msg = calloc(strlen(conn_name)+15, sizeof(char));
				strcpy(cmp_msg, conn_name);
				strcat(cmp_msg, ",PUB,WEATHER,");
				if (strlen(msg) < strlen(conn_name) + 14) cmp_var = 1;
				else {
					char t = msg[strlen(conn_name) + 13]; msg[strlen(conn_name) + 13] = '\0';
					cmp_var = strcmp(msg, cmp_msg);
					msg[strlen(conn_name) + 13] = t;
				}
				free(cmp_msg);
			}
			
			// If it is a valid message, then,
			// 1. Place in messages list
			// 2. Interate through clients and place in their queues
			if (!cmp_var) {
			
				// Add the message ID to each applicable client
				pthread_mutex_lock(&linked_list_access);
				List* curr_node = clientIDs;
				while (curr_node != NULL) {
					if (*curr_node->subscribed & subscribed) {
					
						appendNew_IntList(curr_node, id_counter);
					}
					curr_node = curr_node->next;
				}
			
				// Add the new message and message ID to the messages list
				MessageList* new_node = calloc(1, sizeof(MessageList));
				int* i = calloc(1, sizeof(int)); *i = id_counter;
				int* sub = calloc(1, sizeof(int)); *sub = subscribed;
				new_node->id = i;
				new_node->message = msg;
				new_node->next = messages;
				new_node->subject = sub;
				messages = new_node;
				
			
				id_counter++;
				pthread_mutex_unlock(&linked_list_access);

				send_msg_to_client(sock, "MSG_ACK");
				continue;
			}
			
			// If a message gets to here, there was an error. Potential errors will be checked
			// ERROR cases are below, 
			// 1. Message must be longer than client name
			if (strlen(msg) < strlen(conn_name)) {
				send_msg_to_client(sock, "Error 1: Invalid Client Name Provided");
				free(msg);
				continue;
			}
			
			
			// 2. Message cannot be the same length as client name. Either name is worng or there is no message.
			if (strlen(msg) == strlen(conn_name)) {
				
				if (strcmp(msg, conn_name)) {
					send_msg_to_client(sock, "Error 2a: Invalid Client Name Provided");
					
				} else {
					send_msg_to_client(sock, "Error 2b: Invalid Message - Only Client Name Provided");
				}
				free(msg);
				continue;
			}
			
			// 3. Client names must match
			int i = 0;
			for (;i < strlen(conn_name); i++) {
				if (conn_name[i] != msg[i]) break;}
			if (i < strlen(conn_name)) {
				send_msg_to_client(sock, "Error 3: Invalid Client Name Provided");
				free(msg);
				continue;
			} 
			
			// 4. Client name provided is too long
			if (msg[strlen(conn_name)] != ',') {
				send_msg_to_client(sock, "Error 4: Invalid Client Name Provided");
				free(msg);
				continue;
			}
			
			
			// 5. If there is name + ',' and nothing else, then there is an Error
			if (strlen(msg) == 1 + strlen(conn_name)) {
				send_msg_to_client(sock, "Error 5: Invalid Command Sent - Command was empty");
				free(msg);
				continue;					
			}
			
			// Create new cmd string to evaluate the command's validity
			char* cmd = calloc(1+strlen(&msg[strlen(conn_name)+1]),sizeof(char));
			strcpy(cmd, &msg[strlen(conn_name)+1]);
			
						
			// 6. If cmd is fewer than 3 chars long, then there is an error
			if (strlen(cmd) < 4) {
				send_msg_to_client(sock, "Error 6: Invalid Command");
				free(msg); free(cmd);
				continue;
			}
			
			
			// 7. DISC command should have no extra argments
			if (strlen(cmd) == 5) {
				
				if (!strcmp(cmd, "DISC,")) {
					send_msg_to_client(sock, "Error 7: DISC command should only be 'DISC' with no comma");
				}
				
			}
			
			// 8. If cmdlen == 4 and the string is not "SUB," or "PUB,", then it is an invalid command
			if (strlen(cmd) == 4 && (strcmp(cmd, "SUB,") || strcmp(cmd, "PUB,"))) {
				send_msg_to_client(sock, "Error 8: Invalid Command - Only SUB, PUB, and DISC are valid commands");
				free(msg); free(cmd);
				continue;
			}
			
			// 9. If cmdlen > 4, then it is an invalid command
			if (strlen(cmd) > 4 && ((cmd[0]!='S'&&cmd[0]!='P')||cmd[1]!='U'||cmd[2]!='B'||cmd[3]!=',')){
				send_msg_to_client(sock, "Error 9: Invalid Command");
				free(msg); free(cmd);
				continue;
			}
			
			if (cmd[0] == 'S') {
			
				// 10. Subscribed topic cannot be empty
				if (strlen(cmd) == 4) {
					send_msg_to_client(sock, "ERROR 10: Subscription Failed - Empty Subject");
					free(msg); free(cmd);
					continue;				
				}
			
				char* subject_str = calloc(strlen(&cmd[4])+1, sizeof(char));
				strcpy(subject_str, &cmd[4]);
				// 11. If subject is not WEATHER or NEWS, then there is an error
				if (strcmp(subject_str, "WEATHER") && strcmp(subject_str, "NEWS")) {
					send_msg_to_client(sock, "ERROR 11: Subscription Failed - Subject Not Found");
					free(msg); free(cmd); free(subject_str);
					continue;	
				}
				
				free(subject_str);
			} else if (subscribed == WEATHER){
				
				// 12. Publishing to an empty subject
				if (strlen(cmd) == 4) {
					send_msg_to_client(sock, "ERROR 12: Publish Failed - Empty Subject");
					free(msg); free(cmd);
					continue;				
				}
				
				// 13. Publishing to incorrect subject
				if (strlen(cmd) < 13) {
					send_msg_to_client(sock, "ERROR 13: This Publisher Can Only Publish Messages to subject WEATHER");
					free(msg); free(cmd);
					continue;
				}  
				
				cmd[12] = '\0';
				
				if (strcmp(&cmd[4], "WEATHER,")) {
					send_msg_to_client(sock, "ERROR 13: This Publisher Can Only Publish Messages to subject WEATHER");
					free(msg); free(cmd);
					continue;
				}
					
			} else if (subscribed == NEWS){
				
				// 12. Publishing to an empty subject
				if (strlen(cmd) == 4) {
					send_msg_to_client(sock, "ERROR 12: Publish Failed - Empty Subject");
					free(msg); free(cmd);
					continue;				
				}
				
				// 13. Publishing to incorrect subject
				if (strlen(cmd) < 10) {
					send_msg_to_client(sock, "ERROR 13: This Publisher Can Only Publish Messages to subject NEWS");
					free(msg); free(cmd);
					continue;
				}  
				
				cmd[9] = '\0';
				
				if (strcmp(&cmd[4], "NEWS,")) {
					send_msg_to_client(sock, "ERROR 13: This Publisher Can Only Publish Messages to subject NEWS");
					free(msg); free(cmd);
					continue;
				}
					
			} else if (subscribed == NONE) {
					
				// 14. Cannot publish without being subscribed yet.
				send_msg_to_client(sock, "ERROR 14: Cannot Publish Before Telling Server A Subject to Subscribe To");
				free(msg); free(cmd);
				continue;
			}
				
			// 15. Should not reach here
			send_msg_to_client(sock, "ERROR 15: Unknown Error");
			free(msg); free(cmd);

		}
	}
	
	close(sock);
	
}


/**********************************************
 * main
   - Setup a connection on a given port and setup SIGINT handler
   - Contineously wait for new connections and create a new thread whenever
     a connection is established.
************************************************/
int main () {
	
	clientIDs = NULL;
	signal(SIGINT, exit_process);
	
	// Init a connection on port 8000
	init(8000);
	
	
	while (1) {
		
		pthread_mutex_lock(&server_socket_access);
		int sock = accept_connection();
		pthread_create(&thread_id, NULL, connection, (void*) &sock);	// Runs the connection function
		
	}

	return 0;	
}
