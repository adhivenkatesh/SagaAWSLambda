using Amazon.Lambda.Core;
using Amazon.Lambda.RuntimeSupport;
using Amazon.Lambda.Serialization.SystemTextJson;
using Amazon.Lambda.SQSEvents;
using InventoryLambda;

var fn = new Function();
var serializer = new DefaultLambdaJsonSerializer();
await LambdaBootstrapBuilder.Create((SQSEvent e, ILambdaContext c) => fn.ReserveInventory(e, c), serializer).Build().RunAsync();
