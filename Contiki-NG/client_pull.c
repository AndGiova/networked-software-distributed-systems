#include "contiki.h"
#include "net/routing/routing.h"
#include "net/netstack.h"
#include "net/ipv6/simple-udp.h"
#include "random.h"

#include "sys/log.h"
#define LOG_MODULE "PullClient"
#define LOG_LEVEL LOG_LEVEL_INFO

#define UDP_CLIENT_PORT 8765
#define UDP_SERVER_PORT 5678
#define PULL 1
#define SUSPENDED 0
#define COMPLETED 1

#define SEND_INTERVAL (60 * CLOCK_SECOND)

typedef struct {
  uint8_t op;
  int value;
} message_t;

static struct simple_udp_connection udp_connection;
static struct etimer operation_timer;
static bool operation_outstanding;

PROCESS(pull_client_fixed_process, "Pull client");
AUTOSTART_PROCESSES(&pull_client_fixed_process);

static void
schedule_operation(void)
{
  clock_time_t delay =
      SEND_INTERVAL - CLOCK_SECOND +
      (random_rand() % (2 * CLOCK_SECOND));
  operation_outstanding = false;
  etimer_set(&operation_timer, delay);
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
  message_t reply;

  if(datalen != sizeof(reply)) {
    return;
  }

  memcpy(&reply, data, sizeof(reply));

  if(reply.op == SUSPENDED) {
    operation_outstanding = true;
    etimer_stop(&operation_timer);
    LOG_INFO("Pull suspended; waiting for server\n");
  } else if(reply.op == COMPLETED) {
    LOG_INFO("Pull completed: %d\n", reply.value);
    schedule_operation();
  }
}

PROCESS_THREAD(pull_client_fixed_process, ev, data)
{
  uip_ipaddr_t server_address;

  PROCESS_BEGIN();

  simple_udp_register(&udp_connection, UDP_CLIENT_PORT, NULL,
                      UDP_SERVER_PORT, udp_rx_callback);

  schedule_operation();

  while(1) {
    PROCESS_WAIT_EVENT();

    if(ev == PROCESS_EVENT_TIMER &&
       data == &operation_timer &&
       !operation_outstanding) {
      if(NETSTACK_ROUTING.node_is_reachable() &&
         NETSTACK_ROUTING.get_root_ipaddr(&server_address)) {
        message_t request;

        request.op = PULL;
        request.value = 0;
        operation_outstanding = true;

        LOG_INFO("Sending pull\n");
        simple_udp_sendto(&udp_connection, &request, sizeof(request),
                          &server_address);
      } else {
        schedule_operation();
      }
    }
  }

  PROCESS_END();
}
