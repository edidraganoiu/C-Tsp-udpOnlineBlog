
build: server.cpp subscriber.cpp helpers.h
	g++ -std=c++11 server.cpp -o server
	g++ -std=c++11 subscriber.cpp -o subscriber

clean:
	rm server subscriber