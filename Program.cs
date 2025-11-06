using System;
using System.Text;
using System.Text.Json;
using System.Threading;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace BikeStoreAsync
{
    class Program
    {
        static void Main(string[] args)
        {
            Console.WriteLine(" BikeStore");
            Console.WriteLine("1️ - Enviar Pedido");
            Console.WriteLine("2️ - Ejecutar PaymentWorker");
            Console.WriteLine("3️ - Ejecutar EmailWorker");
            Console.Write("\nSelecciona una opción: ");
            var opcion = Console.ReadLine();

            switch (opcion)
            {
                case "1":
                    OrderProducer.Run();
                    break;
                case "2":
                    PaymentWorker.Run();
                    break;
                case "3":
                    EmailWorker.Run();
                    break;
                default:
                    Console.WriteLine("Opción no válida");
                    break;
            }
        }
    }

    // Envía pedidos a la cola "orders"
    public static class OrderProducer
    {
        public static void Run()
        {
            var factory = new ConnectionFactory()
            {
                HostName = "localhost",
                UserName = "guest",
                Password = "guest"
            };

            using var connection = factory.CreateConnection();
            using var channel = connection.CreateModel();

            channel.QueueDeclare(queue: "orders", durable: true, exclusive: false, autoDelete: false, arguments: null);

            Console.Write(" Ingrese el ID del pedido: ");
            var orderId = Console.ReadLine();

            Console.Write(" Ingrese el email del cliente: ");
            var email = Console.ReadLine();

            var order = new OrderMessage
            {
                OrderId = orderId,
                CustomerEmail = email,
                PaymentStatus = "PENDING"
            };

            var message = JsonSerializer.Serialize(order);
            var body = Encoding.UTF8.GetBytes(message);

            channel.BasicPublish(exchange: "", routingKey: "orders", basicProperties: null, body: body);

            Console.WriteLine($" Pedido {orderId} enviado a la cola 'orders'");
        }
    }

    //  Simula pagos con reintentos
    public static class PaymentWorker
    {
        public static void Run()
        {
            var factory = new ConnectionFactory() { HostName = "localhost", UserName = "guest", Password = "guest" };
            using var connection = factory.CreateConnection();
            using var channel = connection.CreateModel();

            channel.QueueDeclare(queue: "orders", durable: true, exclusive: false, autoDelete: false, arguments: null);
            channel.QueueDeclare(queue: "emails", durable: true, exclusive: false, autoDelete: false, arguments: null);
            channel.QueueDeclare(queue: "dead-letter", durable: true, exclusive: false, autoDelete: false, arguments: null);

            var consumer = new EventingBasicConsumer(channel);
            var random = new Random();

            consumer.Received += (model, ea) =>
            {
                var body = ea.Body.ToArray();
                var message = Encoding.UTF8.GetString(body);
                var order = JsonSerializer.Deserialize<OrderMessage>(message);

                Console.WriteLine($"\n[{DateTime.Now:HH:mm:ss}] Procesando pago para Pedido {order.OrderId} (Thread {Thread.CurrentThread.ManagedThreadId})");

                bool success = false;
                for (int i = 1; i <= 3; i++)
                {
                    Console.WriteLine($"Intento {i}: Procesando pago...");
                    Thread.Sleep(2000);

                    if (random.Next(0, 2) == 1)
                    {
                        success = true;
                        break;
                    }
                }

                if (success)
                {
                    order.PaymentStatus = "PAID";
                    Console.WriteLine($" Pago aprobado para Pedido {order.OrderId}");
                    var paidBody = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(order));
                    channel.BasicPublish(exchange: "", routingKey: "emails", basicProperties: null, body: paidBody);
                }
                else
                {
                    Console.WriteLine($" Pedido {order.OrderId} enviado a Dead-Letter Queue");
                    var deadBody = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(order));
                    channel.BasicPublish(exchange: "", routingKey: "dead-letter", basicProperties: null, body: deadBody);
                }

                channel.BasicAck(deliveryTag: ea.DeliveryTag, multiple: false);
            };

            channel.BasicConsume(queue: "orders", autoAck: false, consumer: consumer);
            Console.WriteLine(" PaymentWorker escuchando pedidos...");
            Console.ReadLine();
        }
    }

    //  Envía confirmación si el pago fue exitoso
    public static class EmailWorker
    {
        public static void Run()
        {
            var factory = new ConnectionFactory() { HostName = "localhost", UserName = "guest", Password = "guest" };
            using var connection = factory.CreateConnection();
            using var channel = connection.CreateModel();

            channel.QueueDeclare(queue: "emails", durable: true, exclusive: false, autoDelete: false, arguments: null);

            var consumer = new EventingBasicConsumer(channel);
            consumer.Received += (model, ea) =>
            {
                var body = ea.Body.ToArray();
                var message = Encoding.UTF8.GetString(body);
                var order = JsonSerializer.Deserialize<OrderMessage>(message);

                if (order.PaymentStatus == "PAID")
                {
                    Console.WriteLine($" Email enviado a {order.CustomerEmail} confirmando el pedido {order.OrderId}");
                }

                channel.BasicAck(deliveryTag: ea.DeliveryTag, multiple: false);
            };

            channel.BasicConsume(queue: "emails", autoAck: false, consumer: consumer);
            Console.WriteLine(" EmailWorker escuchando mensajes...");
            Console.ReadLine();
        }
    }

    //  MODELO DE MENSAJE
    public class OrderMessage
    {
        public string OrderId { get; set; }
        public string CustomerEmail { get; set; }
        public string PaymentStatus { get; set; }
    }
}
