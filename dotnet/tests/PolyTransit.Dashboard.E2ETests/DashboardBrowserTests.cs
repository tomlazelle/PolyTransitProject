using Microsoft.Playwright;
using PolyTransit.Dashboard.Audit;
using static Microsoft.Playwright.Assertions;

namespace PolyTransit.Dashboard.Api.Tests;

/// <summary>
/// US-016, AC-8: what an operator does in a browser, against the real host, a real sign-in flow and a real RabbitMQ: sign in, read the Overview, look at a failed message, reveal its redacted payload,
/// replay it, and sign out. Tests in this class run one after another: they share the browser, the sign-in provider and the seeded messages.
/// </summary>
public sealed class DashboardBrowserTests(DashboardBrowserFixture fx) : IClassFixture<DashboardBrowserFixture>, IAsyncLifetime
{
    private readonly List<IBrowserContext> _contexts = [];

    public Task InitializeAsync() => Task.CompletedTask;

    public async Task DisposeAsync()
    {
        foreach (var context in _contexts) await context.CloseAsync();   // a session must not outlive its test: the provider's groups are changed by the next one
        fx.Idp.Groups = ["ops-viewers"];
    }

    private async Task<IPage> SignInAsync(params string[] groups)
    {
        fx.Idp.Groups = [.. groups];
        var context = await fx.Browser.NewContextAsync(new BrowserNewContextOptions { BaseURL = fx.BaseUrl, IgnoreHTTPSErrors = true });
        _contexts.Add(context);
        var page = await context.NewPageAsync();
        page.SetDefaultTimeout(20_000);
        await page.GotoAsync("/auth/login?returnUrl=%2F");   // the host sends the browser to the provider and back; the provider needs no login page
        await Expect(page.GetByRole(AriaRole.Heading, new() { Name = "Overview: prod" })).ToBeVisibleAsync();
        return page;
    }

    [Fact]
    public async Task An_operator_signs_in_looks_at_a_failed_message_reveals_its_redacted_payload_replays_it_and_signs_out()
    {
        var page = await SignInAsync("ops-viewers", "ops-payload", "ops-replayers");
        var pwned = false;
        page.Dialog += (_, d) => { pwned = true; _ = d.DismissAsync(); };

        // The Overview counts what is really in the failure queue, with the quality of the count beside it.
        // (One message is waiting in each of the two configured queues, or one if the other test has replayed its own: the count is 1 or 2, never 0 and never a guess.)
        var rabbit = page.GetByRole(AriaRole.Region, new() { Name = "RabbitMQ" });
        var parking = rabbit.GetByRole(AriaRole.Listitem).First;
        await Expect(parking).ToContainTextAsync(new System.Text.RegularExpressions.Regex(@"^[\s\S]*\b[12]\b[\s\S]*$"));
        await Expect(parking.GetByText("Exact", new() { Exact = true })).ToBeVisibleAsync();
        await Expect(parking).ToContainTextAsync("2 destinations");

        // Looking touches the messages on RabbitMQ, so the page says so and waits to be told to continue.
        await page.GetByRole(AriaRole.Link, new() { Name = "Failed messages" }).ClickAsync();
        await Expect(page.GetByText("RabbitMQ: looking takes messages and puts them back")).ToBeVisibleAsync();
        await page.GetByRole(AriaRole.Button, new() { Name = "I understand, continue" }).ClickAsync();   // acknowledging starts the first look by itself; a Search click now would overlap it
        await Expect(page.GetByRole(AriaRole.Link, new() { Name = DashboardBrowserFixture.JourneyMessageId })).ToBeVisibleAsync();
        Assert.DoesNotContain("4111", await page.ContentAsync());   // a list never carries a payload

        // One message: the payload stays hidden until asked for, and the configured path is replaced on the server.
        await page.GetByRole(AriaRole.Link, new() { Name = DashboardBrowserFixture.JourneyMessageId }).ClickAsync();
        await Expect(page.GetByRole(AriaRole.Heading, new() { Name = "Failed message " + DashboardBrowserFixture.JourneyMessageId })).ToBeVisibleAsync();
        await Expect(page.GetByRole(AriaRole.Heading, new() { Name = "What failed" })).ToBeVisibleAsync();   // the title shows while the message is still loading: absence checks need the loaded page
        Assert.DoesNotContain("o-42", await page.ContentAsync());
        await page.GetByRole(AriaRole.Button, new() { Name = "Reveal payload" }).ClickAsync();
        await Expect(page.Locator("pre").Filter(new() { HasText = "o-42" })).ToBeVisibleAsync();
        var shown = await page.Locator("pre").Filter(new() { HasText = "o-42" }).InnerTextAsync();
        Assert.Contains("[redacted]", shown);
        Assert.DoesNotContain(DashboardBrowserFixture.RedactedSentinel, await page.ContentAsync());
        // Markup in a payload is characters on the screen: it neither rendered as an element nor ran.
        Assert.Contains("<img src=x onerror=", shown);
        Assert.Equal(0, await page.Locator("pre img").CountAsync());
        await page.WaitForTimeoutAsync(750);   // an image's onerror would fire after its load fails, not the moment it is rendered
        Assert.False(pwned);
        Assert.Null(await page.EvaluateAsync<string?>("() => window.__pwned === undefined ? null : String(window.__pwned)"));

        // Replay: preview first (it changes nothing), then send it back to the consumer it failed in.
        await page.GetByRole(AriaRole.Link, new() { Name = "Back to the failed messages" }).ClickAsync();
        await Expect(page.GetByRole(AriaRole.Link, new() { Name = DashboardBrowserFixture.JourneyMessageId })).ToBeVisibleAsync();   // the list looks by itself when it opens
        await page.GetByRole(AriaRole.Row).Filter(new() { HasText = DashboardBrowserFixture.JourneyMessageId }).GetByRole(AriaRole.Checkbox).CheckAsync();
        await page.GetByRole(AriaRole.Button, new() { Name = "Preview replay" }).ClickAsync();
        await Expect(page.GetByRole(AriaRole.Cell, new() { Name = "Would be replayed", Exact = true })).ToBeVisibleAsync();
        Assert.Equal(1, await fx.DepthAsync(DashboardBrowserFixture.JourneyQueue, 1));
        await page.GetByRole(AriaRole.Button, new() { Name = "Replay 1 message" }).ClickAsync();
        await Expect(page.GetByRole(AriaRole.Cell, new() { Name = "Replayed", Exact = true })).ToBeVisibleAsync();

        // The broker agrees with the screen: the copy reached the consumer's queue and the failure queue is empty.
        Assert.Equal(0, await fx.DepthAsync(DashboardBrowserFixture.JourneyQueue, 0));
        Assert.Equal(1, await fx.DepthAsync("e2e.Journey", 1));

        // Every step that matters is on the audit trail, with the person's name and the message id (the viewer test's refused reveal is in the same trail, for another destination).
        var records = fx.Audit.Records;
        foreach (var action in new[] { AuditActions.PayloadReveal, AuditActions.ReplayDryRun, AuditActions.ReplayExecute })
        {
            var record = Assert.Single(records, r => r.Action == action && r.Destination == "journey");
            Assert.Equal("Ada Operator", record.Actor.Name);
            Assert.Contains(DashboardBrowserFixture.JourneyMessageId, record.MessageIds);
            Assert.False(record.Incomplete);
        }

        // Nothing is kept in the browser: no storage, and the one session cookie is HttpOnly (script cannot see it).
        Assert.Equal("0,0,", await page.EvaluateAsync<string>("() => `${localStorage.length},${sessionStorage.length},${document.cookie}`"));
        Assert.Contains(await page.Context.CookiesAsync(), c => c.Name == "__Host-dashboard-session" && c.HttpOnly && c.Secure && c.SameSite == SameSiteAttribute.Strict);

        await page.GetByRole(AriaRole.Button, new() { Name = "Sign out" }).ClickAsync();
        await Expect(page.GetByRole(AriaRole.Heading, new() { Name = "You are signed out" })).ToBeVisibleAsync();
        var afterSignOut = await page.APIRequest.GetAsync("/api/session");
        Assert.Equal(401, afterSignOut.Status);
    }

    [Fact]
    public async Task A_viewer_sees_the_failed_message_but_is_offered_neither_its_payload_nor_a_replay_and_the_host_refuses_both()
    {
        var page = await SignInAsync("ops-viewers");
        await page.GotoAsync("/e/prod/failed");
        await page.GetByRole(AriaRole.Button, new() { Name = "I understand, continue" }).ClickAsync();   // acknowledging starts the first look by itself; a Search click now would overlap it
        await Expect(page.GetByRole(AriaRole.Link, new() { Name = DashboardBrowserFixture.ViewerMessageId })).ToBeVisibleAsync();
        Assert.Equal(0, await page.GetByRole(AriaRole.Checkbox).CountAsync());   // no replay selection for a viewer

        await page.GetByRole(AriaRole.Link, new() { Name = DashboardBrowserFixture.ViewerMessageId }).ClickAsync();
        await Expect(page.GetByRole(AriaRole.Heading, new() { Name = "Failed message " + DashboardBrowserFixture.ViewerMessageId })).ToBeVisibleAsync();
        await Expect(page.GetByRole(AriaRole.Heading, new() { Name = "What failed" })).ToBeVisibleAsync();   // the title shows while the message is still loading: absence checks need the loaded page
        Assert.Equal(0, await page.GetByRole(AriaRole.Button, new() { Name = "Reveal payload" }).CountAsync());
        Assert.DoesNotContain("o-42", await page.ContentAsync());

        // Asking the host directly does not help: it decides, not the page. (No CSRF token is needed to be refused by role before that; with one, the role still refuses.)
        var csrf = (await (await page.APIRequest.GetAsync("/api/session")).JsonAsync())!.Value.GetProperty("csrfToken").GetString()!;
        var reveal = await page.APIRequest.PostAsync($"/api/environments/prod/failed/rabbitmq/viewer/reveal?messageId={DashboardBrowserFixture.ViewerMessageId}", new() { Headers = new Dictionary<string, string> { ["X-CSRF-TOKEN"] = csrf } });
        Assert.Equal(403, reveal.Status);
        Assert.Equal(1, await fx.DepthAsync(DashboardBrowserFixture.ViewerQueue, 1));
        Assert.Contains(fx.Audit.Records, r => r.Action == AuditActions.PayloadReveal && r.Result == AuditResults.Denied);
    }
}
