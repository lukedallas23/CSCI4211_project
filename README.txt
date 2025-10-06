CSCI 4211 Project
11/11/2024
Final Submission
By: Luke Johnson


Included: server.c, subscriber.c, and publisher.c as well as compiled executables for each.
Designed on the Keller Hall lab machines.

Publisher Process: Publishers will connect to the server and publish messages which will be delivered to subscribers.
Publishers will first connect to the client and then the user will specify the name of the publisher. Afterwards, the
user will specify the subject which the publisher is for (Weather or News) for the duration of the process. Then the
user may send messages which will be delivered to all subscribers and the message will be stored on the server for
future or disconnected subscribers. The connection process is outlined below. 

NOTE: The user of the publisher program does not need to use the commands outlined in the project description, the program automatically
formats input into the proper messages to be sent.

A more in depth process of how publishers work is below...
1. After the user types in a name for the publisher (NAME), the client attempts to connect to the server on port 8000.
2. The publisher sends "NAME,CONN" and waits for the server to send "CONN_ACK"
3. The publisher then sends "PUB" to server to tell it that this client that it's a publisher. The server responds with "PUB_ACK"
4. The user enters the subject which is sent to the server as "NAME,SUB,SUBJECT". If the subject is valid, the
    server responds with "SUB_ACK", otherwise an ERROR is sent back. Until the server acknowledges a valid subject,
    the user will continue to be prompted to enter a subject.
5. Communication is now set up. When the user wants to send a message, they type it and the message is sent to the
    server in the form "NAME,PUB,SUBJECT,msg" where msg is the message which was entered. The client will respond with "MSG_ACK"
    when successfully sent.
6. The server will forward messages to the appropriate subscribers as soon as possible.



Subscriber Process: Subscribers receive messages from publishers. A subscriber will first enter it's name and then connect
to the server. Then the user will subscribe to Weather, News, or both. When a process subscribes to a subject, it will
immediately receive messages already sent with that subject and will receive additional messages when they are published.
When disconnecting, information is saved; when running this process again with the same name, messages published
when disconnected will be delivered to the subscribers.

NOTE: The user of the subscriber program does not need to use the commands outlined in the project description, the program automatically
formats input into the proper messages to be sent.

A more in depth process of how subscribers work is below...
1. After the user types in a name for the subscriber (NAME), the client attempts to connect to the server on port 8000.
2. The subscriber sends "NAME,CONN" and waits for the server to send "CONN_ACK"
3. The subscriber then sends "SUB" to the server to tell it that this client that it's a subscriber. The server responds with "SUB_ACK"
4. The user is now prompted to enter a subject (or subjects) which it would like to subscribe to. When the user enters a subject that is
   valid, the server remembers the subscription and sends the subscriber all messages it has received previously. The subscriber will
   also then receive live messages for that subject.
5. After STEP 3, a thread is created which will poll for new messages. It will send a special request "_MESSAGE?" every second to the server which
   will send back a message which has not been sent to the subscriber (or "NO" if there is no message).
6. If a subscriber disconnects at any time and reconnects at any time using the same name used before, any messages published while the
   subscriber was disconnected will be sent.
   
   
   
Server Process: The server will continuously accept connections from clients and handle requests from clients. Requests include connecting
to the server, subscribing to weather or news, publishing messages, requesting messages and disconnect requests. When incorrect messages
are sent, the server process will return one of many different error response messages. The specific process is not described here as the
server responses are referenced in the Subscriber and Publisher sections above.

a. Whenever the server accepts a connection, a new thread is created, running the connection function. The process continuously accepts new connections.  
b. Client information is saved in a linked list called clientIDs. 
	i. This list contains the clients name and subscription status, as well a list of messages which still must be sent to the subscriber. This 
	message list will update when a new message is published, weather or
   	not the subscriber is actively connected.
   	ii. When a subscriber connects, the clientIDs list is searched to see if the client has already been connected, otherwise a new node will be
   	created in the linked-list to indicate the client.
	iii. When a subscriber client sends the message "_MESSAGE?", the server will see if there is a message in that clients message list and will
   	retrieve one or send "NO" if there is no message. 
   	iv. A mutex lock is used to prevent two threads from interacting with linked-lists at the same time
c. Messages are saved in a linked list called messages
        i. The list contains all messages which have been sent by publishers, including the subjects the messages are.
        ii. Each messages has a unique ID assigned, which is used in the clientIDs node to identify messages.
        iii. A mutex lock is used to prevent two threads from interacting with linked-lists at the same time.
d. If a subscriber attempts to subscribe to a nonexistent subject, the server sends an error message indicating this has occurred.
e. Publishers will send their subject first, which sends an error if the subject is invalid. The publisher process will prevent
   publishing messages on a different subject, so this error check is not necessary (it is built into server.c , but the publisher process should
   prevent that error from ever occurring)
f. There are a total of 12 error cases for subscribers and 15 for publishers, which will all send a number and string back to their respective clients

   
