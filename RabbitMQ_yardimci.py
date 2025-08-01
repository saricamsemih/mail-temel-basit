import pika
import json

# Sadece lokal RabbitMQ sunucusuna bağlanacağız.
RABBITMQ_HOST = 'localhost'
QUEUE_NAME = 'mail_queue'


def send_message_to_queue(message: dict):
    """Verilen mesajı RabbitMQ kuyruğuna gönderir."""
    connection = pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST))
    channel = connection.channel()
    channel.queue_declare(queue=QUEUE_NAME, durable=True)
    message_body = json.dumps(message)

    channel.basic_publish(
        exchange='',
        routing_key=QUEUE_NAME,
        body=message_body,
        properties=pika.BasicProperties(
            delivery_mode=2,  # Mesajın kalıcı olmasını sağlar
            content_type='application/json'
        )
    )
    connection.close()
    print(f"Mesaj '{QUEUE_NAME}' kuyruğuna başarıyla gönderildi.")


def receive_messages_from_queue(receiver_id: int):
    """Belirli bir alıcıya ait tüm mesajları kuyruktan okur ve kuyruktan siler."""
    messages = []
    connection = pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST))
    channel = connection.channel()
    channel.queue_declare(queue=QUEUE_NAME, durable=True)

    while True:
        # Kuyruktan bir mesaj çekmeye çalışır (beklemeden).
        method_frame, properties, body = channel.basic_get(queue=QUEUE_NAME)

        # Eğer kuyrukta mesaj yoksa, döngüden çıkar.
        if method_frame is None:
            break

        message = json.loads(body)

        # Mesaj doğru alıcıya aitse...
        if message.get('receiver_id') == receiver_id:
            messages.append(message)
            # Mesajı işlediğimizi ve kuyruktan silebileceğini bildiririz.
            channel.basic_ack(delivery_tag=method_frame.delivery_tag)
        # Mesaj başkasına aitse...
        else:
            # Mesajı tekrar kuyruğun başına koyması için bildiririz.
            channel.basic_nack(delivery_tag=method_frame.delivery_tag, requeue=True)
            # Başka bir kullanıcıya ait mesaj bulduğumuzda döngüyü kırabiliriz,
            # çünkü mesajlar sırayla gelir. Bu, performansı artırır.
            break

    connection.close()
    return messages
