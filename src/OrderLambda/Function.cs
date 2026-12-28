using System.Text.Json;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using Amazon.Lambda.APIGatewayEvents;
using Amazon.Lambda.Core;
using Amazon.Lambda.SQSEvents;
using Amazon.SQS;
using Saga.Contracts;

[assembly: LambdaSerializer(typeof(Amazon.Lambda.Serialization.SystemTextJson.DefaultLambdaJsonSerializer))]

namespace OrderLambda;

public class Function
{
    private readonly IAmazonDynamoDB _db = new AmazonDynamoDBClient();
    private readonly IAmazonSQS _sqs = new AmazonSQSClient();
    private readonly string _queueBase = Environment.GetEnvironmentVariable("SQS_BASE_URL")!;

    // 1. Function URL HTTP Endpoint: POST /orders, GET /orders, GET /orders/{id}
    public async Task<APIGatewayHttpApiV2ProxyResponse> HttpHandler(APIGatewayHttpApiV2ProxyRequest req, ILambdaContext ctx)
    {
        var method = req.RequestContext.Http.Method.ToUpperInvariant();
        var path = req.RawPath ?? "/";

        if (method == "POST" && path.EndsWith("/orders"))
        {
            var body = JsonSerializer.Deserialize<CreateOrderDto>(req.Body ?? "{}", new JsonSerializerOptions { PropertyNameCaseInsensitive = true })!;
            var orderId = Guid.NewGuid();
            var correlationId = Guid.NewGuid();

            await _db.PutItemAsync("Orders", new Dictionary<string, AttributeValue>
            {
                ["Id"] = new AttributeValue { S = orderId.ToString() },
                ["ProductId"] = new AttributeValue { S = body.ProductId },
                ["Quantity"] = new AttributeValue { N = body.Quantity.ToString() },
                ["Amount"] = new AttributeValue { N = body.Amount.ToString() },
                ["Status"] = new AttributeValue { S = "Pending" }
            });

            var evt = new OrderCreatedEvent(correlationId, orderId, body.ProductId, body.Quantity, body.Amount);
            await _sqs.SendMessageAsync($"{_queueBase}/order-created", JsonSerializer.Serialize(evt));
            ctx.Logger.LogInformation($"Order {orderId} created -> Pending (CorrelationId: {correlationId})");

            return JsonResponse(202, new { id = orderId, correlationId, status = "Pending" });
        }

        if (method == "GET" && path.Contains("/orders/"))
        {
            var id = path.Split('/').Last();
            var res = await _db.GetItemAsync("Orders", new Dictionary<string, AttributeValue> { ["Id"] = new AttributeValue { S = id } });
            if (!res.IsItemSet) return JsonResponse(404, new { error = "Order not found" });

            return JsonResponse(200, new
            {
                id = res.Item["Id"].S,
                productId = res.Item["ProductId"].S,
                quantity = int.Parse(res.Item["Quantity"].N),
                amount = decimal.Parse(res.Item["Amount"].N),
                status = res.Item["Status"].S
            });
        }

        var scan = await _db.ScanAsync(new ScanRequest { TableName = "Orders" });
        var list = scan.Items.Select(i => new { id = i["Id"].S, productId = i["ProductId"].S, quantity = int.Parse(i["Quantity"].N), amount = decimal.Parse(i["Amount"].N), status = i["Status"].S });
        return JsonResponse(200, list);
    }

    // 2. SQS Trigger: stock-reserved -> Confirmed
    public async Task OnStockReserved(SQSEvent evnt, ILambdaContext ctx)
    {
        foreach (var record in evnt.Records)
        {
            var evt = JsonSerializer.Deserialize<StockReservedEvent>(record.Body)!;
            await UpdateOrderStatus(evt.OrderId, "Confirmed");
            ctx.Logger.LogInformation($"Order {evt.OrderId} CONFIRMED (CorrelationId: {evt.CorrelationId})");
        }
    }

    // 3. SQS Trigger: payment-failed -> Cancelled
    public async Task OnPaymentFailed(SQSEvent evnt, ILambdaContext ctx)
    {
        foreach (var record in evnt.Records)
        {
            var evt = JsonSerializer.Deserialize<PaymentFailedEvent>(record.Body)!;
            await UpdateOrderStatus(evt.OrderId, "Cancelled");
            ctx.Logger.LogWarning($"Order {evt.OrderId} CANCELLED ({evt.Reason}) (CorrelationId: {evt.CorrelationId})");
        }
    }

    // 4. SQS Trigger: stock-failed-order -> Cancelled
    public async Task OnStockFailed(SQSEvent evnt, ILambdaContext ctx)
    {
        foreach (var record in evnt.Records)
        {
            var evt = JsonSerializer.Deserialize<StockFailedEvent>(record.Body)!;
            await UpdateOrderStatus(evt.OrderId, "Cancelled");
            ctx.Logger.LogWarning($"Order {evt.OrderId} CANCELLED ({evt.Reason}) (CorrelationId: {evt.CorrelationId})");
        }
    }

    private Task UpdateOrderStatus(Guid orderId, string status) =>
        _db.UpdateItemAsync("Orders",
            new Dictionary<string, AttributeValue> { ["Id"] = new AttributeValue { S = orderId.ToString() } },
            new Dictionary<string, AttributeValueUpdate> { ["Status"] = new AttributeValueUpdate { Action = AttributeAction.PUT, Value = new AttributeValue { S = status } } });

    private static APIGatewayHttpApiV2ProxyResponse JsonResponse(int code, object data) => new()
    {
        StatusCode = code,
        Headers = new Dictionary<string, string> { ["Content-Type"] = "application/json" },
        Body = JsonSerializer.Serialize(data)
    };
}

public record CreateOrderDto(string ProductId, int Quantity, decimal Amount);
