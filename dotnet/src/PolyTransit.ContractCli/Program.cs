using PolyTransit.ContractCli;

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };
return await ContractCliApp.RunAsync(args, Console.Out, Console.Error, httpClient: null, cts.Token);
