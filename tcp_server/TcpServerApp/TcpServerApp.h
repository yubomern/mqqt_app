// TcpServerApp.h : fichier Include pour les fichiers Include système standard,
// ou les fichiers Include spécifiques aux projets.

#pragma once

#include <iostream>
#include <string>
#include <thread>
#include <vector>
#include <mutex>
#include<algorithm>
#include <fcntl.h>
// TODO: Référencez ici les en-têtes supplémentaires nécessaires à votre programme.




#ifdef _WIN32 
#define _WIN32_WINNT 0x0601 
#include <Windows.h>
#include <WinSock2.h>
#include <WS2tcpip.h>
#else  
//linux import 
#include <sys/socket.h>
#include<sys/types.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#define INVALID_SOCKET -1 
#define SOCKET_ERROR -1 
#endif // _WIN32 

#define CLIENT_ID 0xff12 
#define MESSAGE "eqmx_sender"

std::vector<SOCKET> clients;
std::mutex clients_mtx;
constexpr  int BUFFERSIZE = 1024; 

class TcpApp {

private  :
	TcpApp() = default; 
public  :
	static TcpApp &instance() {
		static TcpApp tcp; 
		return  tcp;
	}

	TcpApp(const TcpApp& tcpapp) = delete;
	TcpApp& operator = (const TcpApp& tcpapp) = delete;

	static void close_socket(SOCKET &s)
	{
#ifdef _WIN32
		closesocket(s);
#else 
		close(s);
#endif // _WIN32

	}
	static   void broadcast(const std::string& msg, SOCKET except)
	{
		std::lock_guard <std::mutex> lock(clients_mtx); 
		for (SOCKET c : clients) {
			if (c == except) continue;
			send(c,msg.c_str() , (int) msg.size() , 0 ); 
		}
    }
	static void  client_thread(SOCKET clientSocket)
	{
		char  buffer[BUFFERSIZE];
		while (true)
		{
			int n = recv(clientSocket, buffer, BUFFERSIZE - 1, 0); 
			if (n <= 0) break; 
			buffer[n] = '\0';
			std::string msg = std::string(buffer, n);
			TcpApp::broadcast(msg, clientSocket);

		}
		{
			std::lock_guard<std::mutex> lock(clients_mtx);
			clients.erase(std::remove(clients.begin(), clients.end(), clientSocket), clients.end());
		}
		close_socket(clientSocket); 
		std::cout << "close  socket" << std::endl; 


	}

	
};
typedef struct {

	std::string username; 
	std::string password;
}STR;









