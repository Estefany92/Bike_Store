
using System;
using System.Text;
using System.Text.Json;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Threading;

namespace Bike_Store.Services
{
    public class PaymentWorker
    {
        private readonly string _inputQueue = "orders";
        private readonly string _outputQueue = "payments";
        private readonly string _deadLetterQueue = "dead_orders";

        public void Start()
        {
            var factory = new ConnectionFactory()
            {
                HostName = "localhost",
                UserName = "guest",
                Password = "guest"
            };

            using var connection = factory.CreateConnection();
            using var channel = connection.CreateModel();

            // Declarar colas
            channel.QueueDeclare(queue: _inputQueue, durable: true, exclusive: false, autoDelete: false);
            channel.QueueDeclare(queue: _outputQueue, durable: true, exclusive: false, autoDelete: false);
            channel.QueueDeclare(queue: _deadLetterQueue, durable: true, exclusive: false, autoDelete: false);

            var consumer = new EventingBasicConsumer(channel);

            consumer.Received += (model, ea) =>
            {
                var body = ea.Body.ToArray();
                var message = Encoding.UTF8.GetString(body);
                var order = JsonSerializer.Deserialize<Order>(message);

                bool paymentSuccess = TryProcessPayment(order);

                if (paymentSuccess)
                {
                    order.PaymentStatus = "PAID";
                    var json = JsonSerializer.Serialize(order);
                    var paidMessage = Encoding.UTF8.GetBytes(json);

                    channel.BasicPublish(exchange: "", routingKey: _outputQueue, basicProperties: null, body: paidMessage);

                    Console.WriteLine($" Pago aprobado  Pedido: {order.OrderId} | {DateTime.Now:HH:mm:ss}");
                }
                else
                {
                    order.Attempts++;

                    if (order.Attempts >= 3)
                    {
                        Console.WriteLine($" Pago fallido tras 3 intentos  Pedido: {order.OrderId}");
                        channel.BasicPublish(exchange: "", routingKey: _deadLetterQueue, basicProperties: null, body: body);
                    }
                    else
                    {
                        Console.WriteLine($" Intento {order.Attempts} fallido  Reintentando Pedido: {order.OrderId}");
                        channel.BasicPublish(exchange: "", routingKey: _inputQueue, basicProperties: null, body: Encoding.UTF8.GetBytes(JsonSerializer.Serialize(order)));
                    }
                }

                // Confirmar mensaje consumido
                channel.BasicAck(deliveryTag: ea.DeliveryTag, multiple: false);
            };

            channel.BasicConsume(queue: _inputQueue, autoAck: false, consumer: consumer);

            Console.WriteLine(" PaymentWorker escuchando pedidos...");
            while (true)
            {
                Thread.Sleep(1000);
            }
        }

        private bool TryProcessPayment(Order order)
        {
            // Simula 50% de fallo aleatorio
            bool success = new Random().NextDouble() >= 0.5;
            Thread.Sleep(1000); 
            return success;
        }

        private class Order
        {
            public string OrderId { get; set; }
            public string CustomerEmail { get; set; }
            public decimal TotalAmount { get; set; }
            public DateTime CreatedAt { get; set; }
            public string PaymentStatus { get; set; }
            public int Attempts { get; set; } = 0;
        }
    }
}
