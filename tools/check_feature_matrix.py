#!/usr/bin/env python3
"""Validate the PT-950 capability inventory and its generated documentation.

Standard library only. Source/test references describe coverage, not passing runs.
"""
import argparse
from datetime import date
import json
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[1]
SDKS = ('dotnet', 'python', 'typescript', 'go')
TRANSPORTS = ('rabbitmq', 'azure-service-bus', 'aws-sns-sqs')
FEATURES = ('pubsub', 'commands', 'replies', 'validation', 'inbox', 'outbox',
            'scheduling', 'refresh', 'notifications', 'admin', 'generation')
STATUSES = ('native', 'gateway', 'unsupported', 'shared-tooling')
CLEANUPS = ('swept', 'manual', 'not-recorded')  # swept: the run's post-run sweep job passed; manual: leftovers were removed by hand


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f'duplicate JSON field {key!r}')
        result[key] = value
    return result


def validate(data, root=ROOT):
    errors = []

    def fail(where, message):
        errors.append(f'{where}: {message}')

    def keys(value, expected, where):
        if not isinstance(value, dict):
            fail(where, 'expected an object')
            return False
        if set(value) != set(expected):
            fail(where, f'expected fields {", ".join(expected)}; got {", ".join(value)}')
            return False
        return True

    def paths(value, where, required=True):
        if not isinstance(value, list) or (required and not value):
            fail(where, 'expected a nonempty list of repository file paths' if required else 'expected a list')
            return
        for path in value:
            if not isinstance(path, str) or not path or Path(path).is_absolute() or '..' in Path(path).parts:
                fail(where, f'invalid repository path {path!r}')
            elif not (root / path).resolve().is_relative_to(root.resolve()) or not (root / path).is_file():
                fail(where, f'evidence file does not exist inside repository: {path}')

    if not keys(data, ('schema_version', 'evidence', 'rows'), 'matrix'):
        return errors
    if type(data['schema_version']) is not int or data['schema_version'] != 1:
        fail('schema_version', 'must be 1')
    evidence = data['evidence']
    if not isinstance(evidence, dict):
        fail('evidence', 'expected an object')
        evidence = {}
    valid_evidence = {}
    for name, item in evidence.items():
        where = f'evidence.{name}'
        if not keys(item, ('sources', 'tests', 'note'), where):
            continue
        paths(item['sources'], where + '.sources')
        paths(item['tests'], where + '.tests', required=False)
        if not isinstance(item['note'], str) or not item['note'].strip():
            fail(where, 'note must explain scope and limitations')
        valid_evidence[name] = item
    rows = data['rows']
    if not isinstance(rows, list):
        fail('rows', 'expected a list')
        return errors
    seen = set()
    for i, row in enumerate(rows):
        where = f'rows[{i}]'
        if not keys(row, ('sdk', 'transport', 'real_cloud', 'features'), where):
            continue
        sdk, transport = row['sdk'], row['transport']
        if sdk not in SDKS or transport not in TRANSPORTS:
            fail(where, f'unknown SDK/transport {sdk!r}/{transport!r}')
            continue
        where = f'{sdk}/{transport}'
        if (sdk, transport) in seen:
            fail(where, 'duplicate SDK/transport row')
        seen.add((sdk, transport))
        cloud = row['real_cloud']
        if keys(cloud, ('status', 'runs'), where + '.real_cloud'):
            allowed = ('not-applicable',) if transport == 'rabbitmq' else ('not-recorded', 'passed')
            if cloud['status'] not in allowed:
                fail(where, f'real_cloud.status must be one of {allowed}')
            runs = cloud['runs']
            if not isinstance(runs, list):
                fail(where, 'real_cloud.runs must be a list')
            elif cloud['status'] != 'passed' and runs:
                fail(where, 'only passed real-cloud status may carry successful runs')
            elif cloud['status'] == 'passed' and not runs:
                fail(where, 'passed real-cloud status requires scoped successful run evidence')
            else:
                for run in runs:
                    if not keys(run, ('url', 'date', 'commit', 'features', 'cleanup'), where + '.real_cloud.run'):
                        continue
                    if not isinstance(run['url'], str) or not re.fullmatch(r'https://github\.com/[^/]+/[^/]+/actions/runs/[0-9]+', run['url']):
                        fail(where, 'cloud run must link a GitHub Actions run, not test source')
                    try:
                        date.fromisoformat(run['date'])
                    except (ValueError, TypeError):
                        fail(where, 'cloud run date must be an ISO date')
                    if not isinstance(run['commit'], str) or not re.fullmatch('[0-9a-f]{40}', run['commit']):
                        fail(where, 'cloud run requires full tested commit SHA')
                    if run['cleanup'] not in CLEANUPS:
                        fail(where, f'cloud run cleanup must be one of {CLEANUPS}')
                    if not isinstance(run['features'], list) or not run['features'] or any(f not in FEATURES for f in run['features']):
                        fail(where, 'cloud run must name the features actually exercised')
                    else:
                        if len(set(run['features'])) != len(run['features']):
                            fail(where, 'cloud run lists a feature twice')
                        for feature in (run['features'] if isinstance(row['features'], dict) else []):
                            cell = row['features'].get(feature)
                            if isinstance(cell, dict) and cell.get('implementation') != 'native':
                                fail(where, f'cloud run cannot verify {feature}: the cell is not native on this transport')
        features = row['features']
        if not keys(features, FEATURES, where + '.features'):
            continue
        for feature, cell in features.items():
            cell_where = f'{where}/{feature}'
            if not keys(cell, ('implementation', 'evidence'), cell_where):
                continue
            status = cell['implementation']
            if status not in STATUSES:
                fail(cell_where, f'unknown implementation status {status!r}')
            refs = cell['evidence']
            if not isinstance(refs, list) or not refs:
                fail(cell_where, 'evidence must be a nonempty list of evidence IDs')
                continue
            supported_tests = False
            for ref in refs:
                if not isinstance(ref, str) or ref not in valid_evidence:
                    fail(cell_where, f'unknown or malformed evidence ID {ref!r}')
                else:
                    supported_tests |= bool(valid_evidence[ref]['tests'])
            if status != 'unsupported' and not supported_tests:
                fail(cell_where, 'implemented capability needs linked test coverage (not a claim of execution)')
            if feature != 'generation' and status == 'shared-tooling':
                fail(cell_where, 'shared-tooling is reserved for contract generation')
            if feature != 'scheduling' and status == 'gateway':
                fail(cell_where, 'gateway is reserved for scheduling')
    for sdk in SDKS:
        for transport in TRANSPORTS:
            if (sdk, transport) not in seen:
                fail(f'{sdk}/{transport}', 'missing SDK/transport row')
    return errors


def render(data):
    lines = ['# SDK feature parity', '',
             '<!-- Generated by python3 tools/check_feature_matrix.py --write-doc; edit feature-matrix.json. -->', '',
             'The [machine-readable matrix](feature-matrix.json) is the capability inventory. '
             'Each cell describes the shipped SDK path for that transport, not protocol compatibility.', '',
             '**native** = implemented in the SDK (including its in-process providers); '
             '**gateway** = scheduling through the .NET HTTP gateway; **unsupported** = no shipped SDK path; '
             '**shared-tooling** = the .NET contract CLI generates models for that language, independently of transport.', '',
             'A cell ends with **live YYYY-MM-DD** only when a recorded real-cloud run (listed under the SDK) exercised that feature on that transport; no marker means no real-cloud run, whatever the implementation or emulator coverage. '
             'Each run records its date, commit, features exercised and cleanup result (`swept` = the run\'s post-run sweep job passed).', '',
             'Scheduling uses a provider/worker, not broker-native delayed delivery. A gateway does not supply a native cloud adapter. '
             'The shipped gateway dispatches to one transport per deployment (RabbitMQ or Azure Service Bus; AWS SNS/SQS follows); a cloud scheduling cell is **gateway** only where the gateway is tested against that transport. Native .NET providers use the neutral dispatcher, independently of the gateway.', '',
             'Source and test links show implementation and coverage, **not execution results**. '
             'The .NET cloud adapters have emulator conformance coverage; see [transport conformance](transport-conformance.md). '
             'Real-cloud runs are separate, feature-scoped records. A passed smoke test never establishes every feature. '
             'See [live-cloud evidence rules](live-cloud.md#evidence).', '']
    rows = {(r['sdk'], r['transport']): r for r in data['rows']}
    for sdk in SDKS:
        lines += [f'## {sdk}', '', '| Feature | RabbitMQ | Azure Service Bus | AWS SNS/SQS Standard |', '| --- | --- | --- | --- |']
        for feature in FEATURES:
            cells = []
            for transport in TRANSPORTS:
                cell = rows[sdk, transport]['features'][feature]
                refs = ', '.join(f'[{ref}](#evidence-{ref})' for ref in cell['evidence'])
                live = sorted(run['date'] for run in rows[sdk, transport]['real_cloud']['runs'] if feature in run['features'])
                cells.append(f'{cell["implementation"]} ({refs})' + (f' · **live {live[-1]}**' if live else ''))
            lines.append('| ' + ' | '.join([feature] + cells) + ' |')
        lines += ['', 'Real-cloud evidence: ' + '; '.join(f'{t}: **{rows[sdk, t]["real_cloud"]["status"]}**' for t in TRANSPORTS) + '.', '']
        for t in TRANSPORTS:
            for run in rows[sdk, t]['real_cloud']['runs']:
                lines += [f'- {t}: [{run["date"]}]({run["url"]}), commit `{run["commit"]}`, exercised: {", ".join(run["features"])}; cleanup: {run["cleanup"]}.', '']
    lines += ['## Evidence and limitations', '']
    for name, item in data['evidence'].items():
        lines += [f'### Evidence {name}', '', item['note'], '',
                  'Sources: ' + ', '.join(f'[{p}](../{p})' for p in item['sources']) + '.', '',
                  'Tests: ' + (', '.join(f'[{p}](../{p})' for p in item['tests']) or 'No shipped implementation to test') + '.', '']
    lines += ['## Maintenance gate', '',
              'For every adapter or feature change, review affected cells, limitations, source/test links, and the scope of any real-cloud run. '
              'Update JSON and run `python3 tools/check_feature_matrix.py --write-doc`. '
              'CI and release verification run the validator and its negative tests. '
              'Follow the [release checklist](releasing.md#feature-parity-gate) before publication.', '']
    return '\n'.join(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--matrix', type=Path, default=ROOT / 'docs/feature-matrix.json')
    parser.add_argument('--write-doc', action='store_true')
    args = parser.parse_args(argv)
    try:
        data = json.loads(args.matrix.read_text(), object_pairs_hook=unique_object)
    except (OSError, ValueError) as exc:
        print(f'{args.matrix}: {exc}', file=sys.stderr)
        return 1
    errors = validate(data)
    if errors:
        print('\n'.join(errors), file=sys.stderr)
        return 1
    doc = ROOT / 'docs/feature-matrix.md'
    expected = render(data)
    if args.write_doc:
        doc.write_text(expected)
    elif not doc.exists() or doc.read_text() != expected:
        print('docs/feature-matrix.md is stale; run python3 tools/check_feature_matrix.py --write-doc', file=sys.stderr)
        return 1
    print(f'Feature matrix valid: {len(SDKS) * len(TRANSPORTS)} SDK/transport rows, {len(SDKS) * len(TRANSPORTS) * len(FEATURES)} cells; documentation current.')
    return 0


if __name__ == '__main__':
    sys.exit(main())
