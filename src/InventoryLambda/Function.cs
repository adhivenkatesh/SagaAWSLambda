using System.Text.Json;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using Amazon.Lambda.Core;
using Amazon.Lambda.SQSEvents;
using Amazon.SQS;
using Saga.Contracts;

[assembly: LambdaSerializer(typeof(Amazon.Lambda.Serialization.SystemTextJson.DefaultLambdaJsonSerializer))]

namespace InventoryLambda;

public class Function
{
    private readonly IAmazonDynamoDB _db = new AmazonDynamoDBClient();
    private readonly IAmazonSQS _sqs = new AmazonSQSClient();
    private readonly string _queueBase = Environment.GetEnvironmentVariable("SQS_BASE_URL")!;

    public async Task ReserveInventory(SQSEvent evnt, ILambdaContext ctx)
    {
        foreach (var record in evnt.Records)
        {
            var evt = JsonSerializer.Deserialize<PaymentProcessedEvent>(record.Body)!;

            var res = await _db.GetItemAsync("Inventory", new Dictionary<string, AttributeValue> { ["ProductId"] = new AttributeValue { S = evt.ProductId } });
            var currentQty = res.IsItemSet ? int.Parse(res.Item["AvailableQuantity"].N) : 0;

            if (currentQty < evt.Quantity)
            {
                var failPayload = JsonSerializer.Serialize(new StockFailedEvent(evt.CorrelationId, evt.OrderId, $"Insufficient stock for {evt.ProductId}"));
                await _sqs.SendMessageAsync($"{_queueBase}/stock-failed-order", failPayload);
                await _sqs.SendMessageAsync($"{_queueBase}/stock-failed-payment", failPayload);
                ctx.Logger.LogWarning($"Stock FAILED for Order {evt.OrderId}. Available: {currentQty} (CorrelationId: {evt.CorrelationId})");
                continue;
            }

            var remaining = currentQty - evt.Quantity;
            await _db.UpdateItemAsync("Inventory",
                new Dictionary<string, AttributeValue> { ["ProductId"] = new AttributeValue { S = evt.ProductId } },
                new Dictionary<string, AttributeValueUpdate> { ["AvailableQuantity"] = new AttributeValueUpdate { Action = AttributeAction.PUT, Value = new AttributeValue { N = remaining.ToString() } } });

            await _sqs.SendMessageAsync($"{_queueBase}/stock-reserved",
                JsonSerializer.Serialize(new StockReservedEvent(evt.CorrelationId, evt.OrderId)));
            ctx.Logger.LogInformation($"Stock RESERVED for Order {evt.OrderId}. Remaining: {remaining} (CorrelationId: {evt.CorrelationId})");
        }
    }
}
