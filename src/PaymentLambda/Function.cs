using System.Text.Json;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using Amazon.Lambda.Core;
using Amazon.Lambda.SQSEvents;
using Amazon.SQS;
using Saga.Contracts;

[assembly: LambdaSerializer(typeof(Amazon.Lambda.Serialization.SystemTextJson.DefaultLambdaJsonSerializer))]

namespace PaymentLambda;

public class Function
{
    private readonly IAmazonDynamoDB _db = new AmazonDynamoDBClient();
    private readonly IAmazonSQS _sqs = new AmazonSQSClient();
    private readonly string _queueBase = Environment.GetEnvironmentVariable("SQS_BASE_URL")!;

    public async Task ProcessPayment(SQSEvent evnt, ILambdaContext ctx)
    {
        foreach (var record in evnt.Records)
        {
            var evt = JsonSerializer.Deserialize<OrderCreatedEvent>(record.Body)!;

            if (evt.Amount > 1000m)
            {
                await _sqs.SendMessageAsync($"{_queueBase}/payment-failed",
                    JsonSerializer.Serialize(new PaymentFailedEvent(evt.CorrelationId, evt.OrderId, "Insufficient funds (> 1000)")));
                ctx.Logger.LogWarning($"Payment FAILED for Order {evt.OrderId} (CorrelationId: {evt.CorrelationId})");
                continue;
            }

            await _db.PutItemAsync("Payments", new Dictionary<string, AttributeValue>
            {
                ["OrderId"] = new AttributeValue { S = evt.OrderId.ToString() },
                ["Amount"] = new AttributeValue { N = evt.Amount.ToString() },
                ["Status"] = new AttributeValue { S = "Completed" }
            });

            await _sqs.SendMessageAsync($"{_queueBase}/payment-processed",
                JsonSerializer.Serialize(new PaymentProcessedEvent(evt.CorrelationId, evt.OrderId, evt.ProductId, evt.Quantity)));
            ctx.Logger.LogInformation($"Payment PROCESSED for Order {evt.OrderId} (CorrelationId: {evt.CorrelationId})");
        }
    }

    public async Task RefundPayment(SQSEvent evnt, ILambdaContext ctx)
    {
        foreach (var record in evnt.Records)
        {
            var evt = JsonSerializer.Deserialize<StockFailedEvent>(record.Body)!;
            await _db.UpdateItemAsync("Payments",
                new Dictionary<string, AttributeValue> { ["OrderId"] = new AttributeValue { S = evt.OrderId.ToString() } },
                new Dictionary<string, AttributeValueUpdate> { ["Status"] = new AttributeValueUpdate { Action = AttributeAction.PUT, Value = new AttributeValue { S = "Refunded" } } });
            ctx.Logger.LogWarning($"Payment REFUNDED for Order {evt.OrderId} (CorrelationId: {evt.CorrelationId})");
        }
    }
}
