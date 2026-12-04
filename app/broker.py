import pika

EXCHANGE_NAME = "o2c.events"
DLX_NAME = "o2c.dlx"
DLQ_NAME = "q.o2c.dlq"

WMS_ORDERS_QUEUE = "q.wms.orders"
CARRIER_SHIPMENTS_QUEUE = "q.carrier.shipments"
RECONCILIATION_QUEUE = "q.reconciliation.events"


def get_rabbitmq_connection(rabbitmq_url: str) -> pika.BlockingConnection:
    params = pika.URLParameters(rabbitmq_url)
    params.heartbeat = 30
    params.blocked_connection_timeout = 30
    return pika.BlockingConnection(params)


def declare_topology(channel: pika.adapters.blocking_connection.BlockingChannel) -> None:
    # Dead-Letter Exchange & Queue
    channel.exchange_declare(exchange=DLX_NAME, exchange_type="topic", durable=True)
    channel.queue_declare(queue=DLQ_NAME, durable=True)
    channel.queue_bind(queue=DLQ_NAME, exchange=DLX_NAME, routing_key="#")

    # Main Domain Topic Exchange
    channel.exchange_declare(exchange=EXCHANGE_NAME, exchange_type="topic", durable=True)

    queue_args = {"x-dead-letter-exchange": DLX_NAME}

    # 1. WMS consumes OrderReceived
    channel.queue_declare(queue=WMS_ORDERS_QUEUE, durable=True, arguments=queue_args)
    channel.queue_bind(
        queue=WMS_ORDERS_QUEUE,
        exchange=EXCHANGE_NAME,
        routing_key="o2c.order.received",
    )

    # 2. 3PL Carrier consumes WmsOrderShipped
    channel.queue_declare(
        queue=CARRIER_SHIPMENTS_QUEUE, durable=True, arguments=queue_args
    )
    channel.queue_bind(
        queue=CARRIER_SHIPMENTS_QUEUE,
        exchange=EXCHANGE_NAME,
        routing_key="o2c.wms.shipped",
    )

    # 3. Reconciliation Engine consumes CarrierOrderDelivered (wired for Milestone 5)
    channel.queue_declare(queue=RECONCILIATION_QUEUE, durable=True, arguments=queue_args)
    channel.queue_bind(
        queue=RECONCILIATION_QUEUE,
        exchange=EXCHANGE_NAME,
        routing_key="o2c.carrier.delivered",
    )
