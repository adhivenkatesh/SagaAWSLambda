using Amazon.Lambda.Core;
using Amazon.Lambda.RuntimeSupport;
using Amazon.Lambda.Serialization.SystemTextJson;
using Amazon.Lambda.SQSEvents;
using PaymentLambda;

var fn = new Function();
var serializer = new DefaultLambdaJsonSerializer();

await LambdaBootstrapBuilder.Create(async (SQSEvent e, ILambdaContext c) =>
{
    foreach (var record in e.Records)
    {
        var single = new SQSEvent { Records = [record] };
        if (record.EventSourceArn.EndsWith(":stock-failed-payment"))
            await fn.RefundPayment(single, c);
        else
            await fn.ProcessPayment(single, c);
    }
}, serializer).Build().RunAsync();
