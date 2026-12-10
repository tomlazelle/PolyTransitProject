using System.Text.Json;
using Json.Schema;
using PolyTransit.ContractCli;
using PolyTransit.ContractCli.CodeGen;

namespace PolyTransit.ContractRegistry.Tests;

/// <summary>
/// PT-404. The golden files in conformance/codegen/golden are what every language's suite compiles and exercises, so they
/// must be exactly what the generator writes. Regenerate them with POLYTRANSIT_UPDATE_GOLDEN=1.
/// </summary>
public sealed class CodeGenTests : IDisposable
{
    public const string Namespace = "PolyTransit.Conformance.Generated";
    private static readonly string[] Languages = ["csharp", "python", "typescript"];

    private readonly string _tmp = Path.Combine(Path.GetTempPath(), $"codegen-{Guid.NewGuid():N}");

    public void Dispose() { if (Directory.Exists(_tmp)) Directory.Delete(_tmp, true); }

    private static string Root()
    {
        var dir = AppContext.BaseDirectory;
        while (dir is not null && !Directory.Exists(Path.Combine(dir, "conformance", "codegen"))) dir = Path.GetDirectoryName(dir);
        return dir ?? throw new DirectoryNotFoundException("conformance/codegen not found above the test binaries.");
    }

    private static string Fixtures => Path.Combine(Root(), "conformance", "codegen");

    private static IReadOnlyList<GenResult> Generate(string contracts, string language, string outDir, bool check = false) =>
        Generator.Run(ContractFiles.Load(contracts), Generator.CreateEmitter(language, language == "csharp" ? Namespace : null), outDir, check);

    [Theory]
    [InlineData("csharp")]
    [InlineData("python")]
    [InlineData("typescript")]
    public void The_golden_files_are_exactly_what_the_generator_writes(string language)
    {
        var golden = Path.Combine(Fixtures, "golden", language);
        if (Environment.GetEnvironmentVariable("POLYTRANSIT_UPDATE_GOLDEN") == "1")
        {
            if (Directory.Exists(golden)) Directory.Delete(golden, true);
            Assert.All(Generate(Path.Combine(Fixtures, "contracts"), language, golden), r => Assert.True(r.Ok, string.Join("; ", r.Errors)));
            return;
        }
        var results = Generate(Path.Combine(Fixtures, "contracts"), language, _tmp);
        Assert.All(results, r => Assert.True(r.Ok, string.Join("; ", r.Errors)));
        var expected = Directory.GetFiles(golden).Select(Path.GetFileName).Order().ToList();
        var actual = Directory.GetFiles(_tmp).Select(Path.GetFileName).Order().ToList();
        Assert.Equal(expected, actual);
        foreach (var f in actual)
            Assert.True(File.ReadAllText(Path.Combine(golden, f!)) == File.ReadAllText(Path.Combine(_tmp, f!)), $"{language}/{f} differs from the golden file; run with POLYTRANSIT_UPDATE_GOLDEN=1 if the change is intended.");
    }

    [Theory]
    [InlineData("csharp")]
    [InlineData("python")]
    [InlineData("typescript")]
    public void Generation_is_deterministic_and_never_writes_what_is_unchanged(string language)
    {
        var contracts = Path.Combine(Fixtures, "contracts");
        Generate(contracts, language, _tmp);
        var first = Directory.GetFiles(_tmp).Order().ToDictionary(f => f, File.ReadAllBytes);
        Assert.All(Generate(contracts, language, _tmp), r => Assert.Equal("unchanged", r.Status));
        foreach (var (file, bytes) in first) Assert.Equal(bytes, File.ReadAllBytes(file));
        Assert.All(first.Values, b => { Assert.DoesNotContain((byte)'\r', b); Assert.False(b.Length >= 3 && b[0] == 0xEF); });
    }

    [Fact]
    public void Check_mode_writes_nothing_and_reports_missing_and_stale_files()
    {
        var contracts = Path.Combine(Fixtures, "contracts");
        Assert.All(Generate(contracts, "python", _tmp, check: true), r => Assert.Equal("missing", r.Status));
        Assert.False(Directory.Exists(_tmp));

        Generate(contracts, "python", _tmp);
        Assert.All(Generate(contracts, "python", _tmp, check: true), r => Assert.Equal("up-to-date", r.Status));
        File.AppendAllText(Path.Combine(_tmp, "open_object.py"), "# edited by hand\n");
        var results = Generate(contracts, "python", _tmp, check: true);
        Assert.Equal("stale", results.Single(r => !r.Ok).Status);
    }

    public sealed record Case(string Name, JsonElement Schema, string[]? Languages, List<Expected> Errors);
    public sealed record Expected(string Code, string Pointer);

    public static IEnumerable<object[]> UnsupportedCases()
    {
        using var doc = JsonDocument.Parse(File.ReadAllText(Path.Combine(Fixtures, "unsupported.json")));
        foreach (var c in doc.RootElement.GetProperty("cases").EnumerateArray())
        {
            var langs = c.TryGetProperty("languages", out var l) ? l.EnumerateArray().Select(x => x.GetString()!).ToArray() : Languages;
            foreach (var language in langs)
                yield return [language, c.GetProperty("name").GetString()!, c.GetProperty("schema").GetRawText(),
                    string.Join('\n', c.GetProperty("errors").EnumerateArray().Select(e => $"{e.GetProperty("code").GetString()}|{e.GetProperty("pointer").GetString()}"))];
        }
    }

    [Theory]
    [MemberData(nameof(UnsupportedCases))]
    public void Unsupported_constructs_fail_clearly_and_write_nothing(string language, string name, string schema, string expected)
    {
        var contracts = Path.Combine(_tmp, "in");
        Directory.CreateDirectory(Path.Combine(contracts, "codegen", "unsupported"));
        // The same file also holds a supported contract: nothing may be written when any contract fails.
        Directory.CreateDirectory(Path.Combine(contracts, "codegen", "fine"));
        File.WriteAllText(Path.Combine(contracts, "codegen", "fine", "1.0.json"), """{"type":"object","additionalProperties":false,"required":["a"],"properties":{"a":{"type":"string"}}}""");
        File.WriteAllText(Path.Combine(contracts, "codegen", "unsupported", "1.0.json"), schema);

        var results = Generate(contracts, language, Path.Combine(_tmp, "out"));
        var bad = results.Single(r => !r.Ok);
        Assert.Equal("codegen.unsupported:1.0", bad.Contract);
        Assert.Equal("unsupported", bad.Status);
        var actual = bad.Errors.Select(e => { var i = e.IndexOf(' '); var j = e.IndexOf(':', i); return $"{e[(i + 1)..j]}|{(e[..i] == "/" ? "" : e[..i])}"; }).Order().ToList();
        Assert.True(expected.Split('\n').Order().SequenceEqual(actual), $"{name}: expected [{expected.Replace('\n', ',')}] but got [{string.Join(',', actual)}]");
        Assert.All(bad.Errors, e => Assert.Contains(": ", e));
        Assert.False(Directory.Exists(Path.Combine(_tmp, "out")), "no file may be written when a contract is unsupported");
        Assert.Equal("not-written", results.Single(r => r.Ok).Status);
    }

    [Fact]
    public void Two_nested_types_with_the_same_name_in_one_contract_are_refused()
    {
        var contracts = Path.Combine(_tmp, "in");
        Directory.CreateDirectory(Path.Combine(contracts, "codegen", "clash"));
        File.WriteAllText(Path.Combine(contracts, "codegen", "clash", "1.0.json"),
            """{"type":"object","properties":{"foo":{"type":"array","items":{"type":"object","properties":{"a":{"type":"string"}}}},"fooItem":{"type":"object","properties":{"b":{"type":"string"}}}}}""");
        foreach (var language in Languages)
            Assert.Contains("name-collision", Assert.Single(Generate(contracts, language, Path.Combine(_tmp, language))).Errors.Single());
    }

    [Fact]
    public void Check_ignores_line_ending_conversion()
    {
        var contracts = Path.Combine(Fixtures, "contracts");
        Generate(contracts, "typescript", _tmp);
        foreach (var f in Directory.GetFiles(_tmp)) File.WriteAllText(f, File.ReadAllText(f).Replace("\n", "\r\n"));
        Assert.All(Generate(contracts, "typescript", _tmp, check: true), r => Assert.Equal("up-to-date", r.Status));
    }

    [Fact]
    public void Every_canonical_contract_in_the_repository_generates_in_all_languages()
    {
        foreach (var language in Languages)
            Assert.All(Generate(Path.Combine(Root(), "contracts"), language, Path.Combine(_tmp, language)), r => Assert.True(r.Ok, $"{language} {r.Contract}: {string.Join("; ", r.Errors)}"));
    }

    [Fact]
    public void The_shared_roundtrip_payloads_are_valid_against_their_contracts()
    {
        var files = Directory.GetFiles(Path.Combine(Fixtures, "roundtrip"), "*.json");
        Assert.NotEmpty(files);
        foreach (var file in files)
        {
            using var doc = JsonDocument.Parse(File.ReadAllText(file));
            var contract = doc.RootElement.GetProperty("contract").GetString()!;
            var (name, version) = (contract.Split(':')[0], contract.Split(':')[1]);
            var path = Path.Combine(Fixtures, "contracts", name.Split('.')[0], name.Split('.')[1], version + ".json");
            var schema = JsonSchema.FromText(File.ReadAllText(path));
            foreach (var p in doc.RootElement.GetProperty("payloads").EnumerateArray().Concat(
                         doc.RootElement.TryGetProperty("ignoresExtra", out var x) ? x.EnumerateArray() : []))
                Assert.True(schema.Evaluate(p, new EvaluationOptions { RequireFormatValidation = true }).IsValid, $"{Path.GetFileName(file)}: {p.GetRawText()}");
        }
    }

    [Fact]
    public async Task The_cli_generates_checks_and_rejects_bad_usage()
    {
        var contracts = Path.Combine(Fixtures, "contracts");
        async Task<(int, string, string)> Run(params string[] args)
        {
            var o = new StringWriter(); var e = new StringWriter();
            return (await ContractCliApp.RunAsync(args, o, e, null, default), o.ToString(), e.ToString());
        }
        var outDir = Path.Combine(_tmp, "ts");
        var (code, output, _) = await Run("generate", "--language", "typescript", "--contracts", contracts, "--out", outDir);
        Assert.Equal(0, code);
        Assert.Contains("all-constructs.ts", output);
        Assert.Equal(0, (await Run("generate", "--language", "typescript", "--contracts", contracts, "--out", outDir, "--check")).Item1);
        File.Delete(Path.Combine(outDir, "open-object.ts"));
        Assert.Equal(1, (await Run("generate", "--language", "typescript", "--contracts", contracts, "--out", outDir, "--check")).Item1);

        Assert.Equal(2, (await Run("generate", "--contracts", contracts, "--out", outDir)).Item1);                        // no language
        Assert.Equal(2, (await Run("generate", "--language", "java", "--contracts", contracts, "--out", outDir)).Item1);  // unknown language
        Assert.Equal(2, (await Run("generate", "--language", "python", "--contracts", contracts)).Item1);                 // no --out
        Assert.Equal(2, (await Run("generate", "--language", "python", "--namespace", "X", "--contracts", contracts, "--out", outDir)).Item1);
        Assert.Equal(2, (await Run("generate", "--language", "csharp", "--namespace", "not a name", "--contracts", contracts, "--out", outDir)).Item1);
        Assert.Equal(2, (await Run("generate", "--language", "csharp", "--namespace", "Foo.class", "--contracts", contracts, "--out", outDir)).Item1);
        Assert.Equal(2, (await Run("lint", "--language", "python", "--contracts", contracts)).Item1);                       // generate-only option
    }
}
