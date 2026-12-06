// The same SDK-free fixture links independently to OpenSSL and Android BoringSSL.
#include <arpa/inet.h>
#include <openssl/ssl.h>
#include <stdlib.h>
#include <unistd.h>
#include <stdio.h>
int main(int argc,char **argv){
 if(argc!=3)return 1;
 SSL_library_init();
 SSL_CTX *ctx=SSL_CTX_new(TLS_client_method());
 if(!ctx||!SSL_CTX_load_verify_locations(ctx,argv[2],NULL))return 2;
 SSL_CTX_set_verify(ctx,SSL_VERIFY_PEER,NULL);
 SSL *session=SSL_new(ctx);
 int fd=socket(AF_INET,SOCK_STREAM,0);
 struct sockaddr_in addr={.sin_family=AF_INET,.sin_port=htons(atoi(argv[1])),.sin_addr.s_addr=htonl(INADDR_LOOPBACK)};
 if(connect(fd,(struct sockaddr*)&addr,sizeof addr)!=0 || !SSL_set_fd(session,fd) || SSL_connect(session)!=1)return 3;
 const char query[]="GET / HTTP/1.0\r\n\r\n";if(SSL_write(session,query,sizeof query-1)<=0)return 4;
 char buf[512];int n;while((n=SSL_read(session,buf,sizeof buf))>0){if(fwrite(buf,1,n,stdout)!=(size_t)n)return 5;fflush(stdout);}
 SSL_free(session);SSL_CTX_free(ctx);close(fd);return 0;
}
