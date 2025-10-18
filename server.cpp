#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <netinet/tcp.h>
#include <unistd.h>
#include <errno.h>
#include <string.h>
#include <math.h>
#include <iostream>
#include <string>
#include <vector>
#include <unordered_map>
#include <queue>
#include "helpers.h"

using namespace std;
using Topic = string;

struct SubscriberInfo {
    string id;
    bool SF;
};

enum Status {OFFLINE = 1, ONLINE};

class Server {
    // server data
    int server_port;
    unordered_map<Topic, vector<SubscriberInfo>> topics_info;
    unordered_map<string, int> clients_sockets;
    unordered_map<string, Status> clients_status;
    unordered_map<string, queue<topic_message>> clients_queues;

    // sockets
    int udp_socket, tcp_socket;
    sockaddr_in socket_addr;

    // fd set
    fd_set read_fds;
    int max_fd;

    // misc
    char buffer[BUFLEN];
    int stat;

public:
    Server(int port) : server_port(port) { }

    void run() {
        initialize();
        message_loop();
    }

    void initialize() {
        // socket_addr
        socket_addr.sin_family = AF_INET;
        socket_addr.sin_port = htons(server_port);
        socket_addr.sin_addr.s_addr = INADDR_ANY;
 
        // UDP
        udp_socket = socket(AF_INET, SOCK_DGRAM, 0);
        DIE(udp_socket < 0, "Failed to open UDP socket.");
        stat = bind(udp_socket, (sockaddr*) &socket_addr, sizeof(socket_addr));
        DIE(stat < 0, "Failed to bind UDP socket.");

        // TCP
        tcp_socket = socket(AF_INET, SOCK_STREAM, 0);
        DIE(tcp_socket < 0, "Failed to open TCP socket.");
        stat = bind(tcp_socket, (sockaddr*) &socket_addr, sizeof(socket_addr));
        DIE(stat < 0, "Failed to bind TCP socket.");
        stat = listen(tcp_socket, MAX_CLIENTS);
        DIE(stat < 0, "Failed to listen on TCP socket.");

        // fd sets
        FD_ZERO(&read_fds);

        FD_SET(udp_socket, &read_fds);
        FD_SET(tcp_socket, &read_fds);
        FD_SET(fileno(stdin), &read_fds);

        tcp_socket > udp_socket ? max_fd = tcp_socket : max_fd = udp_socket;
    }

    void message_loop() {
        while(true) {
            fd_set temp_fds = read_fds;

            // filter to fds with new data
            stat = select(max_fd + 1, &temp_fds, NULL, NULL, NULL);
            DIE(stat < 0, "Select failed.");

            // check stdin
            if(FD_ISSET(fileno(stdin), &temp_fds)) {
                string info;
                cin >> info;
                if(info == "exit") {
                    disconnect_all_clients_and_close_sockets();
                    return;
                }
            }

            // check all other fds
            for(int i = 1; i < max_fd + 1; ++i) {
                // skip if not in set
                if(!FD_ISSET(i, &temp_fds)) {
                    continue;
                }

                // check message socket and handle accordingly
                if(i == tcp_socket) {
                    add_tcp_client();
                } else  if(i == udp_socket) {
                    handle_udp_message();
                } else {
                    handle_tcp_message(i);
                }

            }
        }
    }

    void add_tcp_client() {
        // get new socket
        sockaddr_in tcp_client_addr;
        socklen_t size = sizeof(tcp_client_addr);
        int new_tcp_socket = accept(tcp_socket, (sockaddr*) &tcp_client_addr, &size);

        // deactivate Neagle
        int flag = 1;
        stat = setsockopt(new_tcp_socket, IPPROTO_TCP, TCP_NODELAY, (char*) &flag, sizeof(int));
        DIE(stat < 0, "Failed to deactivate Neagle.");

        // get id 
        memset(buffer, 0, BUFLEN);
        stat = recv(new_tcp_socket, buffer, BUFLEN, 0);
        DIE(stat < 0, "Failed to receive message from new client."); 

        // check if id is already online
        string id(buffer);
        bool first_time = true;
        if(clients_status[id] == ONLINE) {
            // send response
            char info[] = INVALID_ID_MESSAGE;
            stat = send(new_tcp_socket, info, sizeof(info), 0);
            DIE(stat < 0, "Failed to send wrong id message to client.");

            // close new socket
            close(new_tcp_socket);
            return;
        } else {
            // check if first time on server
            if (clients_status[id] == OFFLINE) {
                first_time = false;
                
                // send stored messages
                while(!clients_queues[id].empty()) {
                    topic_message message = clients_queues[id].front();
                    stat = send(new_tcp_socket, &message, sizeof(message), 0);
                    DIE(stat < 0, "Failed to send queued message.");
                    clients_queues[id].pop();
                }
            }
            clients_sockets[id] = new_tcp_socket;
            clients_status[id] = ONLINE;
        }

        // add new socket to fd set and update max_fd
        FD_SET(new_tcp_socket, &read_fds);
        if(new_tcp_socket > max_fd) {
            max_fd = new_tcp_socket;
        }
        
        // log to server
        first_time ? cout << "New client " : cout << "Client ";
        cout << id << " connected from " << inet_ntoa(tcp_client_addr.sin_addr) << ":" << ntohs(tcp_client_addr.sin_port) << endl;
    }

    void handle_udp_message() {
        topic_message new_message;
        memset(&new_message, 0, sizeof(new_message));

        // get message
        socklen_t size = sizeof(sockaddr_in);
        stat = recvfrom(udp_socket, (char*)&new_message + sizeof(sockaddr_in), UDP_PACKAGE_SIZE, 0, (sockaddr*) &new_message, &size);
		DIE(stat < 0, "Failed to receive message from udp client.");

        for(SubscriberInfo sub : topics_info[new_message.topic]) {
            // send or SF if option activated
            if(clients_status[sub.id] == ONLINE) {
                int client_socket = clients_sockets[sub.id];
                stat = send(client_socket, &new_message, sizeof(new_message), 0);
                DIE(stat < 0, "Failed to forward message to tcp client.");
            } else if(clients_status[sub.id] == OFFLINE && sub.SF == true) {
                clients_queues[sub.id].push(new_message);
            } 
        }
    }

    void handle_tcp_message(int client_socket) {
        // get message
        memset(buffer, 0, BUFLEN);
        stat = recv(client_socket, buffer, BUFLEN, 0);
        DIE(stat < 0, "Failed to receive message from client.");

        // check if client disconnected
        if(stat == 0) {
            disconnect_client(client_socket);
            return;
        }

        // split command and check subscribe and unsubscribe
        string command(buffer);
        vector<string> words;
        split_by_space(command, words);

        if(subscribe_match(words)) {
            Topic topic = words[1];

            // construct sub info
            string id = get_client_id(client_socket);
            SubscriberInfo sub_info;
            sub_info.id = id;
            sub_info.SF = stoi(words[2]);

            // add to topic if not already subscribed
            bool already_subscribed = false;
            for(SubscriberInfo info : topics_info[topic]) {
                if(info.id == id) {
                    already_subscribed = true;
                    break;
                }
            }
            if(!already_subscribed) {
                topics_info[topic].push_back(sub_info);
            }
            
        } else if(unsubscribe_match(words)) {
            Topic topic = words[1];

            // delete from topic subscriptions
            string id = get_client_id(client_socket);
            for(int i = 0; i < topics_info[topic].size(); ++i) {
                if(topics_info[topic][i].id == id) {
                    topics_info[topic].erase(topics_info[topic].begin() + i);
                    break;
                }
            }

        } else {
            DIE(true, "Invalid message reached tcp message end.");
        }
    }

    void disconnect_client(int client_socket) {
        // get client id
        string id = get_client_id(client_socket);

        // update status
        clients_status[id] = OFFLINE;
        clients_sockets[id] = -1;

        // close sock and remove from fd_set
        close(client_socket);
        FD_CLR(client_socket, &read_fds);

        // log to server
        cout << "Client " << id << " disconnected.\n";
    }

    void disconnect_all_clients_and_close_sockets() {
        for(pair<string, int> c : clients_sockets) {
            close(c.second);
            if(clients_status[c.first] == ONLINE) {
                clients_status[c.first] == OFFLINE;
                cout << "Client " << c.first << " disconnected.\n";
            }   
        }
        close(tcp_socket);
        close(udp_socket);
    }

    string get_client_id(int socket) {
        for(pair<string, int> c : clients_sockets) {
            if(c.second == socket) {
                return c.first;
            }
        }
        DIE(true, "Socket not attached to any client.");
    }
};

int main(int argc, char **argv)
{
    if(argc != 2) {
        cout << "Incorrect number of arguments. Pattern: ./server <port>\n";
        exit(-1);
    } 
    Server sv(atoi(argv[1]));
    sv.run();
}