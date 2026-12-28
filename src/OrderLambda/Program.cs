using Amazon.Lambda.APIGatewayEvents;
using Amazon.Lambda.Core;
using Amazon.Lambda.RuntimeSupport;
using Amazon.Lambda.Serialization.SystemTextJson;
using Amazon.Lambda.SQSEvents;
using OrderLambda;

var fn = new Function();
var serializer = new DefaultLambdaJsonSerializer();
var mode = Environment.GetEnvironmentVariable("HANDLER_MODE") ?? "HTTP";

if (mode == "EVENTS")
{
    await LambdaBootstrapBuilder.Create(async (SQSEvent e, ILambdaContext c) =>
    {
        foreach (var record in e.Records)
        {
            var single = new SQSEvent { Records = [record] };
            if (record.EventSourceArn.EndsWith(":stock-reserved"))
                await fn.OnStockReserved(single, c);
            else if (record.EventSourceArn.EndsWith(":payment-failed"))
                await fn.OnPaymentFailed(single, c);
            else if (record.EventSourceArn.EndsWith(":stock-failed-order"))
                await fn.OnStockFailed(single, c);
        }
    }, serializer).Build().RunAsync();
}
else
{
    await LambdaBootstrapBuilder.Create((APIGatewayHttpApiV2ProxyRequest r, ILambdaContext c) => fn.HttpHandler(r, c), serializer).Build().RunAsync();
}
