#include "contiki.h"
#include "net/routing/routing.h"
#include "net/netstack.h"
#include "net/ipv6/simple-udp.h"

#include "sys/log.h"
#define LOG_MODULE "Server"
#define LOG_LEVEL LOG_LEVEL_INFO

#define UDP_CLIENT_PORT 8765
#define UDP_SERVER_PORT 5678

#define PUSH 0
#define PULL 1

#define SUSPENDED 0
#define COMPLETED 1

typedef struct {
  uint8_t op;
  int value;
} message_t;

static struct simple_udp_connection udp_connection;

static bool buffer_full;
static int buffer_value;

static bool push_pending;
static int pending_push_value;
static uip_ipaddr_t pending_push_client;

static bool pull_pending;
static uip_ipaddr_t pending_pull_client;

/*---------------------------------------------------------------------------*/
static void
send_reply(const uip_ipaddr_t *client,
           uint8_t status,
           int value)
{
  message_t reply;

  reply.op = status;
  reply.value = value;
  simple_udp_sendto(&udp_connection, &reply, sizeof(reply), client);
}

static void
udp_rx_callback(struct simple_udp_connection *c,
                const uip_ipaddr_t *sender_addr,
                uint16_t sender_port,
                const uip_ipaddr_t *receiver_addr,
                uint16_t receiver_port,
                const uint8_t *data,
                uint16_t datalen)
{
  message_t request;

  if(datalen != sizeof(request)) {
    return;
  }

  memcpy(&request, data, sizeof(request));

  if(request.op == PUSH) {
    LOG_INFO("Push value %d\n", request.value);

    if(buffer_full) {
      if(!push_pending) {
        push_pending = true;
        pending_push_value = request.value;
        uip_ipaddr_copy(&pending_push_client, sender_addr);
        send_reply(sender_addr, SUSPENDED, 0);
        LOG_INFO("Push suspended\n");
      }
    } else {
      buffer_full = true;
      buffer_value = request.value;
      send_reply(sender_addr, COMPLETED, 0);

      if(pull_pending) {
        pull_pending = false;
        send_reply(&pending_pull_client, COMPLETED, buffer_value);
        buffer_full = false;
        buffer_value = 0;
        LOG_INFO("Suspended pull completed\n");
      }
    }
  } else if(request.op == PULL) {
    LOG_INFO("Pull request\n");

    if(!buffer_full) {
      if(!pull_pending) {
        pull_pending = true;
        uip_ipaddr_copy(&pending_pull_client, sender_addr);
        send_reply(sender_addr, SUSPENDED, 0);
        LOG_INFO("Pull suspended\n");
      }
    } else {
      send_reply(sender_addr, COMPLETED, buffer_value);
      buffer_full = false;
      buffer_value = 0;

      if(push_pending) {
        push_pending = false;
        buffer_full = true;
        buffer_value = pending_push_value;
        send_reply(&pending_push_client, COMPLETED, 0);
        LOG_INFO("Suspended push completed\n");
      }
    }
  }
}

PROCESS(udp_server_process, "UDP server");
AUTOSTART_PROCESSES(&udp_server_process);

PROCESS_THREAD(udp_server_process, ev, data)
{
  PROCESS_BEGIN();

  NETSTACK_ROUTING.root_start();
  simple_udp_register(&udp_connection, UDP_SERVER_PORT, NULL,
                      UDP_CLIENT_PORT, udp_rx_callback);

  PROCESS_END();
}
