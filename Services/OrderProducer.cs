using System;
using System.Text;
using System.Text.Json;
using System.Threading;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Bike_Store.Services
{
    public class OrderProducer
    {
        private readonly string _queueName = "orders";

        public void SendOrder(string orderId, string customerEmail, decimal totalAmount)
        {
            var factory = new ConnectionFactory()
            {
                HostName = "localhost",
                UserName = "guest",
                Password = "guest"
            };

            using var connection = factory.CreateConnection();
            using var channel = connection.CreateModel();

            channel.QueueDeclare(queue: _queueName, durable: true, exclusive: false, autoDelete: false, arguments: null);

            var order = new
            {
                OrderId = orderId,
                CustomerEmail = customerEmail,
                TotalAmount = totalAmount,
                CreatedAt = DateTime.Now,
                PaymentStatus = "PENDING"
            };

            string message = JsonSerializer.Serialize(order);
            var body = Encoding.UTF8.GetBytes(message);

            channel.BasicPublish(exchange: "", routingKey: _queueName, basicProperties: null, body: body);

            Console.WriteLine($" Pedido enviado -> ID: {orderId}, Total: {totalAmount}, Hora: {DateTime.Now:HH:mm:ss}");
        }
    }
}
