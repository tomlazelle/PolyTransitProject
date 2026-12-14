using System.Text;

namespace PolyTransit.ContractCli.CodeGen;

public sealed record GenResult(string Contract, string File, string Status, bool Ok, IReadOnlyList<string> Errors);

/// <summary>
/// Turns contract files into model source. Offline and deterministic: the same schemas always give the same bytes (no
/// timestamps, fixed ordering, <c>\n</c> line endings), so the output can be checked in and verified with <c>--check</c>.
/// The schema stays canonical: generated code is never read back or published.
/// </summary>
public static class Generator
{
    public static IEmitter CreateEmitter(string language, string? ns) => language switch
    {
        "csharp" => new CSharpEmitter(ns ?? "Contracts"),
        "python" => new PythonEmitter(),
        "typescript" => new TypeScriptEmitter(),
        "go" => new GoEmitter(ns ?? "contracts"),
        _ => throw new ArgumentException($"Unknown language '{language}'."),
    };

    public static IReadOnlyList<GenResult> Run(IReadOnlyList<ContractFile> files, IEmitter emitter, string outDir, bool check)
    {
        var results = new List<GenResult>();
        var outputs = new List<(ContractFile F, string FileName, string Text)>();
        var versionsPerName = files.GroupBy(f => f.Name).ToDictionary(g => g.Key, g => g.Count());
        var declared = new Dictionary<string, string>(StringComparer.Ordinal);
        var failures = new Dictionary<ContractFile, List<string>>();

        foreach (var f in files)
        {
            if (f.Errors.Count > 0 || f.Schema is not { } schema) { failures[f] = [.. f.Errors]; continue; }
            var errors = new List<GenError>();
            var suffix = versionsPerName[f.Name] > 1 ? "V" + f.Version.Replace('.', '_') : "";
            var typeName = Naming.Safe(Naming.Pascal(f.Name[(f.Name.LastIndexOf('.') + 1)..])) + suffix;
            var root = SchemaReader.ReadRoot(schema, typeName, errors);
            string? text = null;
            if (root is not null)
            {
                text = emitter.Emit(f.Name, f.Version, f.Relative.Replace('\\', '/'), root, errors);
                var declarations = EmitHelpers.Declarations(root);
                foreach (var dup in declarations.GroupBy(EmitHelpers.Name, StringComparer.Ordinal).Where(g => g.Count() > 1))
                    errors.Add(new("name-collision", "", $"Two types in this contract would both be named '{dup.Key}'. Rename one of the properties they come from."));
                if (emitter is GoEmitter)
                    foreach (var n in GoEmitter.ConstantNames(root))
                        if (declared.TryGetValue(n, out var other) && other != f.Identity)
                            errors.Add(new("name-collision", "", $"Identifier '{n}' is also generated for {other}, and every generated Go file lands in one package. Generate them into separate folders or rename a contract."));
                        else declared[n] = f.Identity;
                foreach (var d in declarations)
                {
                    var n = EmitHelpers.Name(d);
                    if (declared.TryGetValue(n, out var other) && other != f.Identity)
                        errors.Add(new("name-collision", "", $"Type '{n}' is also generated for {other}. Generate them into separate folders or rename a contract."));
                    else declared[n] = f.Identity;
                }
            }
            if (errors.Count > 0 || text is null) failures[f] = errors.Select(e => e.ToString()).ToList();
            else outputs.Add((f, emitter.FileName(typeName) + emitter.Extension, text));
        }

        // All or nothing: a partly written folder would look like a complete, current one.
        var any = failures.Count > 0;
        foreach (var f in files)
        {
            if (failures.TryGetValue(f, out var errs))
            {
                results.Add(new(f.Identity, f.Relative, f.Errors.Count > 0 ? "invalid" : "unsupported", false, errs));
                continue;
            }
            var (_, fileName, text) = outputs.First(o => o.F == f);
            var path = Path.Combine(outDir, fileName);
            var current = File.Exists(path) ? File.ReadAllText(path) : null;
            // A checkout with core.autocrlf rewrites line endings; that is not a stale file.
            var same = current is not null && current.Replace("\r\n", "\n") == text;
            if (check) results.Add(new(f.Identity, f.Relative, same ? "up-to-date" : current is null ? "missing" : "stale", same, []));
            else if (any) results.Add(new(f.Identity, f.Relative, "not-written", true, []));
            else
            {
                if (!same) { Directory.CreateDirectory(outDir); File.WriteAllText(path, text, new UTF8Encoding(false)); }
                results.Add(new(f.Identity, f.Relative, same ? "unchanged" : "generated", true, [$"-> {fileName}"]));
            }
        }
        return results;
    }
}
