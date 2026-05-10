import pika
import json
import random
import threading
import time
import uuid
from datetime import datetime

AMQP_URL = "amqps://qsyodosp:JpLBWReBSB1Rxn6ae-TrDDRaUGxDuJn7@gorilla.lmq.cloudamqp.com/qsyodosp"

def log_event(pedido_id, action):

    now = datetime.now().strftime("%H:%M:%S")
    thread_name = threading.current_thread().name

    print(
        f"[{now}] | "
        f"{thread_name.ljust(18)} | "
        f"PedidoId: {pedido_id} | "
        f"{action}"
    )

def clear_queues():

    connection = pika.BlockingConnection(
        pika.URLParameters(AMQP_URL)
    )

    channel = connection.channel()

    channel.queue_declare(queue='order_queue', durable=True)
    channel.queue_declare(queue='email_queue', durable=True)
    channel.queue_declare(queue='dead_letter_queue', durable=True)

    channel.queue_purge(queue='order_queue')
    channel.queue_purge(queue='email_queue')
    channel.queue_purge(queue='dead_letter_queue')

    connection.close()

    print("\nColas limpiadas correctamente.\n")

def process_payment(ch, method, properties, body):

    pedido = json.loads(body)

    pedido_id = pedido['pedidoId']

    headers = properties.headers or {}

    retries = headers.get('x-retries', 0)

    log_event(
        pedido_id,
        f"Procesando cobro (Intento {retries + 1}/4)..."
    )

    time.sleep(1)

    pago_exitoso = random.choice([True, False])

    if pago_exitoso:

        pedido['paymentStatus'] = "PAID"

        log_event(
            pedido_id,
            "Cobro exitoso. Publicando en email_queue."
        )

        ch.basic_publish(
            exchange='',
            routing_key='email_queue',
            body=json.dumps(pedido),
            properties=pika.BasicProperties(
                delivery_mode=2
            )
        )

        log_event(
            pedido_id,
            "Mensaje enviado correctamente a email_queue."
        )

    else:

        if retries < 3:

            retries += 1

            log_event(
                pedido_id,
                f"Fallo en cobro tarjeta. Reintentando ({retries}/3)..."
            )

            ch.basic_publish(
                exchange='',
                routing_key='order_queue',
                body=json.dumps(pedido),
                properties=pika.BasicProperties(
                    headers={'x-retries': retries},
                    delivery_mode=2
                )
            )

            log_event(
                pedido_id,
                "Mensaje reenviado a order_queue."
            )

        else:

            pedido['paymentStatus'] = "FAILED"

            log_event(
                pedido_id,
                "Fallo definitivo tras 3 reintentos. Enviando a DLQ."
            )

            ch.basic_publish(
                exchange='',
                routing_key='dead_letter_queue',
                body=json.dumps(pedido),
                properties=pika.BasicProperties(
                    delivery_mode=2
                )
            )

            log_event(
                pedido_id,
                "Mensaje almacenado en dead_letter_queue."
            )

    ch.basic_ack(delivery_tag=method.delivery_tag)

def process_email(ch, method, properties, body):

    pedido = json.loads(body)

    pedido_id = pedido['pedidoId']

    log_event(
        pedido_id,
        "Recibido para notificacion. Verificando estado..."
    )

    time.sleep(0.5)

    if pedido.get('paymentStatus') == 'PAID':

        log_event(
            pedido_id,
            "Estado PAID verificado. Email enviado al cliente."
        )

    else:

        log_event(
            pedido_id,
            "Estado invalido. Email descartado."
        )

    ch.basic_ack(delivery_tag=method.delivery_tag)

def process_dead_letter(ch, method, properties, body):

    pedido = json.loads(body)

    pedido_id = pedido['pedidoId']

    log_event(
        pedido_id,
        "DLQ recibio mensaje fallido para analisis offline."
    )

    time.sleep(1)

    log_event(
        pedido_id,
        "Mensaje marcado para revision manual."
    )

    ch.basic_ack(delivery_tag=method.delivery_tag)

def start_payment_worker():

    connection = pika.BlockingConnection(
        pika.URLParameters(AMQP_URL)
    )

    channel = connection.channel()

    channel.queue_declare(
        queue='order_queue',
        durable=True
    )

    channel.basic_qos(prefetch_count=1)

    channel.basic_consume(
        queue='order_queue',
        on_message_callback=process_payment
    )

    channel.start_consuming()

def start_email_worker():

    connection = pika.BlockingConnection(
        pika.URLParameters(AMQP_URL)
    )

    channel = connection.channel()

    channel.queue_declare(
        queue='email_queue',
        durable=True
    )

    channel.basic_qos(prefetch_count=1)

    channel.basic_consume(
        queue='email_queue',
        on_message_callback=process_email
    )

    channel.start_consuming()

def start_dead_letter_worker():

    connection = pika.BlockingConnection(
        pika.URLParameters(AMQP_URL)
    )

    channel = connection.channel()

    channel.queue_declare(
        queue='dead_letter_queue',
        durable=True
    )

    channel.basic_qos(prefetch_count=1)

    channel.basic_consume(
        queue='dead_letter_queue',
        on_message_callback=process_dead_letter
    )

    channel.start_consuming()

def order_producer(cantidad_pedidos):

    connection = pika.BlockingConnection(
        pika.URLParameters(AMQP_URL)
    )

    channel = connection.channel()

    channel.queue_declare(
        queue='order_queue',
        durable=True
    )

    channel.queue_declare(
        queue='email_queue',
        durable=True
    )

    channel.queue_declare(
        queue='dead_letter_queue',
        durable=True
    )

    for i in range(cantidad_pedidos):

        pedido_id = str(uuid.uuid4())[:6].upper()

        pedido = {
            "pedidoId": f"ORD-{pedido_id}",
            "monto": round(random.uniform(50.0, 500.0), 2),
            "paymentStatus": "PENDING"
        }

        channel.basic_publish(
            exchange='',
            routing_key='order_queue',
            body=json.dumps(pedido),
            properties=pika.BasicProperties(
                headers={'x-retries': 0},
                delivery_mode=2
            )
        )

        log_event(
            pedido["pedidoId"],
            f"API Invocada: Nuevo pedido creado por ${pedido['monto']}."
        )

        log_event(
            pedido["pedidoId"],
            "Mensaje publicado en order_queue."
        )

        time.sleep(2)

    connection.close()

if __name__ == '__main__':

    print("Iniciando BikeStore Async v1.0...")

    clear_queues()

    payment_thread = threading.Thread(
        target=start_payment_worker,
        name="PaymentWorker",
        daemon=True
    )

    email_thread = threading.Thread(
        target=start_email_worker,
        name="EmailWorker",
        daemon=True
    )

    dlq_thread = threading.Thread(
        target=start_dead_letter_worker,
        name="DeadLetterWorker",
        daemon=True
    )

    payment_thread.start()
    email_thread.start()
    dlq_thread.start()

    time.sleep(1)

    print("\n--- Simulando trafico de usuarios en el Frontend ---")

    threading.current_thread().name = "OrderProducer"

    order_producer(5)

    print(
        "\n--- Simulacion Frontend terminada. "
        "Esperando a que los Workers terminen de procesar... ---"
    )

    print(
        "Presiona CTRL+C en cualquier momento para apagar la aplicacion.\n"
    )

    try:
        while True:
            time.sleep(1)

    except KeyboardInterrupt:
        print("\nApagando BikeStore Async v1.0...")