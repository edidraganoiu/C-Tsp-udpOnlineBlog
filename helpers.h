#ifndef _HELPERS_H
#define _HELPERS_H 1

#include <stdio.h>
#include <stdlib.h>
#include <math.h>
#include <iostream>
#include <string>
#include <vector>

using namespace std;

#define DIE(assertion, call_description)				\
	do {								\
		if (assertion) {					\
			fprintf(stderr, "(%s, %d): ",			\
					__FILE__, __LINE__);		\
			perror(call_description);			\
			exit(EXIT_FAILURE);				\
		}							\
	} while(0)

#define BUFLEN 2048
#define MAX_CLIENTS	16
#define UDP_PACKAGE_SIZE 1551
#define TOPIC_SIZE 50
#define MESSAGE_SIZE 1500
#define INVALID_ID_MESSAGE "A client with this ID is already online. Use another one."

// packet sent to tcp client
struct topic_message {
	sockaddr_in udp_client_addr;
	char topic[TOPIC_SIZE];
	u_int8_t data_type;
	char payload[MESSAGE_SIZE];
};

// split command into words
void split_by_space(string command, vector<string>& res) {
	string word = "";
	for(int i = 0; i < command.length(); ++i) {
		if(command[i] == ' ' || i == command.length() - 1) {
			res.push_back(word);
			word = "";
			continue;
		}
		word += command[i];
	}
}

// check if command matches subscribe command
bool subscribe_match(vector<string> words) {
    if(words.size() != 3 || words[0] != "subscribe" || words[2].size() != 1) {
        return false;
    }
    int SF = stoi(words[2]);
    if(SF == 1 || SF == 0) {
        return true;
    }
    return false;
}

// check if command matches unsubscribe command
bool unsubscribe_match(vector<string> words) {
    if(words.size() != 2 || words[0] != "unsubscribe") {
        return false;
    }
    return true;
}

// parse type to string
string type_format(u_int8_t type) {
	switch (type) {
        case 0:
            return "INT";
        case 1:
            return "SHORT_REAL";
        case 2:
            return "FLOAT";
        case 3:
            return "STRING";
        default:
            return "ERROR";
    }
}

// print payload based on type format
void print_payload(char* payload, string format) {
	if(format == "STRING") {
		cout << payload;
		return;
	}

	if(format == "INT") {
		u_int8_t sign;
		u_int32_t num;
		memcpy(&sign, payload, sizeof(u_int8_t));
		memcpy(&num, payload + sizeof(u_int8_t), sizeof(u_int32_t));

		if(sign == 1) {
			cout << "-";
		}
		cout << htonl(num);
		return;
	}

	if(format == "SHORT_REAL") {
		u_int16_t num;
		memcpy(&num, payload, sizeof(u_int32_t));

		// non decimal
		cout << htons(num) / 100 << "." ;

		// decimal
		if(htons(num) % 100 < 10) {
			cout << "0";
		}
		cout << htons(num) % 100;
		return;
	}

	if(format == "FLOAT") {
		u_int8_t sign;
		u_int32_t num;
		u_int8_t power;
		memcpy(&sign, payload, sizeof(u_int8_t));
		memcpy(&num, payload + sizeof(u_int8_t), sizeof(u_int32_t));
		memcpy(&power, payload + sizeof(u_int8_t) + sizeof(u_int32_t), sizeof(u_int8_t));

		// sign print
		if(sign == 1) {
			cout << "-";
		}

		if(!power) {
			cout << htonl(num);
			return;
		}

		// non decimal print
		u_int32_t power_num = pow(10, power);
		cout << htonl(num) / power_num << ".";
		
		// decimal print
		u_int32_t decimal = htonl(num) % power_num;
		while(decimal < power_num / 10) {
			cout << "0";
			decimal *= 10;
		}
		cout << htonl(num) % power_num;
		return;
	}
}

#endif
