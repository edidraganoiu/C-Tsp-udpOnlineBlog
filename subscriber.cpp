#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <string.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <netdb.h>
#include <iostream>
#include <string>
#include <unordered_map>
#include "helpers.h"

using namespace std;
using Topic = string;

class Client {
    // network data
    int sockfd;
    sockaddr_in server_addr;

    // fd set
    fd_set read_fds;
    int max_fd;

    // client data
    string id;

    // misc
    char buffer[BUFLEN];
    int stat;

public:
    Client(char* id, char* in_addr, int port) {
        string temp(id);
        this->id = temp;

        server_addr.sin_family = AF_INET;
        server_addr.sin_port = htons(port);
        stat = inet_aton(in_addr, &server_addr.sin_addr);
        DIE(stat < 0, "Error parsing server address.");
    }

    void run() {
        initialize();
        message_loop();
    }

    void initialize() {
        // open socket
        sockfd = socket(AF_INET, SOCK_STREAM, 0);
        DIE(sockfd < 0, "Failed to open socket.");

        // connect to server
        stat = connect(sockfd, (sockaddr*) &server_addr, sizeof(server_addr));
        DIE(stat < 0, "Failed to connect to server.");

        // deactivate Neagle
        int flag = 1;
        stat = setsockopt(sockfd, IPPROTO_TCP, TCP_NODELAY, (char*) &flag, sizeof(int));
        DIE(stat < 0, "Failed to deactivate Neagle.");

        // send id
        memset(&buffer, 0, BUFLEN);
        int i;
        for(i = 0; i < id.length(); ++i) {
            buffer[i] = id[i];
        }
        buffer[i] = '\0';
        stat = send(sockfd, buffer, id.length() + 1, 0);
        DIE(stat < 0, "Failed to send ID to server.");

        // fd set
        FD_ZERO(&read_fds);
        FD_SET(sockfd, &read_fds);
        FD_SET(fileno(stdin), &read_fds);
        max_fd = sockfd;
    }

    void message_loop() {
        while(true) {
            fd_set temp_fds = read_fds;

            // filter to fds with new data
            stat = select(max_fd + 1, &temp_fds, NULL, NULL, NULL);
            DIE(stat < 0, "Select failed.");

            // check stdin
            if(FD_ISSET(fileno(stdin), &temp_fds)) {
                stat = manage_stdin();
                // exit was entered from stdin
                if(stat) {
                    return;
                }
            }

            // continue if no message received from server
            if(!FD_ISSET(sockfd, &temp_fds)) {
                continue;
            }

            // get message
            topic_message new_message;
            memset(&new_message, 0, sizeof(new_message));
            stat = recv(sockfd, &new_message, sizeof(new_message), 0);
            DIE(stat < 0, "Failed to receive message from server.");

            // check if lost connection or invalid id
            if(stat == 0) {
                close(sockfd);
                cout << "Server closed. Stopping client.\n";
                return;
            }
            string message(buffer);
            string invalid_message = INVALID_ID_MESSAGE;
            if(message == invalid_message) {
                cout << message << endl;
                return;
            }

            // print message
            string format = type_format(new_message.data_type);
            cout << inet_ntoa(new_message.udp_client_addr.sin_addr) << ":" << new_message.udp_client_addr.sin_port << " - ";
            cout << new_message.topic << " - " << format << " - ";
            print_payload(new_message.payload, format);
            cout << endl;
        }
    }

    bool manage_stdin() {
        memset(buffer, 0, BUFLEN);
        fgets(buffer, BUFLEN, stdin);
        string command(buffer);

        // split command and check subscribe and unsubscribe
        vector<string> words;
        split_by_space(command, words);

        // check exit
        if(words.size() == 1 && words[0] == "exit") {
            close(sockfd);
            return true;
        }

        // check subscribe and unsubscribe commands
        if(subscribe_match(words)) {
            Topic topic = words[1];

            // send command to server
            stat = send(sockfd, buffer, BUFLEN, 0);
            DIE(stat < 0, "Failed to send message to server.");

            // log and update data
            cout << "subscribed " << topic << endl;
        } else if(unsubscribe_match(words)) {
            Topic topic = words[1];

            // send command to server
            stat = send(sockfd, buffer, BUFLEN, 0);
             DIE(stat < 0, "Failed to send message to server.");

            // log and update data
            cout << "unsubscribed " << topic << endl;
        } else {
            cout << "Invalid command. Try again.\n";
        }
        return false;
    }
};

int main(int argc, char **argv)
{
    if(argc != 4) {
        cout << "Incorrect number of arguments. Pattern: ./subscriber id server_address server_port\n";
        exit(-1);
    }
    Client cl(argv[1], argv[2], atoi(argv[3]));
    cl.run();
}