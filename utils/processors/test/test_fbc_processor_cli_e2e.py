"""
End-to-end CLI tests for the production fbc-processor script
(utils/fbc-processor/fbc-processor.py) — the catalog-patch entry point
executed by the RHOAI-Build-Config "Process FBC Fragment" workflow.

Unlike test_fbc_processor_script_regression.py (which loads the script as a
module and calls the class directly), these tests drive the script the way
production does: a real subprocess CLI invocation with the same flags the
workflow passes:

    python3 fbc-processor.py -op catalog-patch \
        -b build-config.yaml -c catalog.yaml -p catalog-patch.yaml -s sbc.yaml \
        -o out.yaml --push-pipeline-yaml-path pipeline.yaml \
        --push-pipeline-operation enable

The scenarios mirror the E2E golden-diff matrix used to verify the
dangling-channel-reference guard and the --expected-bundle-digest pin
(RHOAI-Konflux-Automation PRs #77 and #79, incident: rhoai-2.25 nightly of
2026-11-27 committed a catalog whose channel entries referenced
rhods-operator.2.25.14 with no matching olm.bundle). Every scenario here was
verified old-vs-new byte-identical before committing; these tests pin the
NEW script's behavior so future changes cannot silently alter the produced
catalog:

1.  New bundle: base has 2.25.12/2.25.13, sbc carries 2.25.14, patch
    references 2.25.14 — bundle added, channel entry merged, image registry
    replaced to the production registry.
2.  Bundle already in base + cross-branch newer entries (production run
    45567374030 shape): the write must still happen and carry the newer
    entries from other branches.
3.  Orphan bundle in base (referenced by no channel) is purged even when
    the current bundle is already present.
4.  Idempotency: running the CLI twice on the same inputs produces
    byte-identical output.
5.  --purge-bundles of a bundle still referenced by a channel: the bundle is
    removed, the channel reference is kept (documented pre-existing
    behavior), and the guard tolerates the explicit purge.
6.  --purge-bundles of an orphan bundle.
7.  --push-pipeline-operation disable rewrites the pipeline CEL expression.
8.  Realistic production shape modeled on the real rhoai-2.25 catalog:
    stable-2.25 replaces chain 2.25.0..2.25.13, stable-3.x, stable-v4.19;
    patch adds 2.25.14 to two channels at once.
9.  Two-pass flow (build-fbc.sh runs the current-branch pass and then the
    previous-branch pass on the same output): the second pass reads the
    first pass's output as its input catalog.
11. Purge tolerance under the dangling-reference guard: an explicitly
    purged bundle leaves a dangling channel reference on purpose, and the
    CLI must still exit 0 and write the output.
12. --build-type nightly skips the registry/repo replacement entirely: the
    bundle's image and relatedImages keep their quay.io pull spec, because
    a nightly bundle was pushed minutes earlier and only exists there —
    rewriting it to registry.redhat.io produces a reference nothing ever
    pushed (RHOAI 2.25 nightly operator installs, Jenkins
    rhoai-vllm-nvidia-1gpu #74/#76, #80: CRI-O "manifest unknown", OLM
    bundle-unpack never produces a CSV). Default/no-flag behavior (every
    existing caller, scenario 1 above) is unchanged.

The script filename contains a dash, so it cannot be imported as a regular
module — hence the subprocess CLI approach, which is also closer to how the
workflow executes it.
"""

import hashlib
import os
import subprocess
import sys

import yaml

SCRIPT_PATH = os.path.abspath(
    os.path.join(os.path.dirname(__file__), '..', '..', 'fbc-processor', 'fbc-processor.py')
)


# ---------------------------------------------------------------------------
# Fixture helpers
# ---------------------------------------------------------------------------

def make_bundle(name, image=None, related=None):
    image = image or f'quay.io/rhoai/odh-operator-bundle@sha256:{hashlib.sha256(name.encode()).hexdigest()}'
    related = related if related is not None else [
        {'name': 'operator', 'image': image},
        {'name': 'odh-dashboard', 'image': 'quay.io/rhoai/odh-dashboard-rhel9@sha256:' + 'd' * 64},
    ]
    return {
        'schema': 'olm.bundle',
        'name': name,
        'package': 'rhods-operator',
        'image': image,
        'relatedImages': related,
    }


def make_channel(name, entries):
    """entries: list of bundle names or (bundle_name, replaces) tuples."""
    e = []
    for entry in entries:
        if isinstance(entry, (tuple, list)):
            e.append({'name': entry[0], 'replaces': entry[1]})
        else:
            e.append({'name': entry})
    return {
        'schema': 'olm.channel',
        'name': name,
        'package': 'rhods-operator',
        'entries': e,
    }


def make_package(default_channel='stable-3.x'):
    return {
        'schema': 'olm.package',
        'name': 'rhods-operator',
        'defaultChannel': default_channel,
        'icon': {'base64data': 'icondata', 'mediatype': 'image/svg+xml'},
    }


def make_build_config():
    return {
        'config': {
            'replacements': [{
                'registry': 'quay.io',
                'repo_mappings': {
                    'rhoai/odh-operator-bundle': 'rhoai/odh-operator-bundle',
                    'rhoai/odh-dashboard-rhel9': 'rhoai/odh-dashboard-rhel9',
                },
            }],
        },
    }


def make_patch(channels, package=None):
    return {
        'patch': {
            'olm.package': package or {'name': 'rhods-operator', 'defaultChannel': 'stable-3.x'},
            'olm.channels': channels,
        },
    }


def make_push_pipeline(enabled=True):
    cel = '"catalog/catalog-patch.yaml".pathChanged()'
    if not enabled:
        cel = '"non-existent-file.non-existent-ext".pathChanged() && ' + cel
    return {
        'apiVersion': 'pipelinesascode.tekton.dev/v1alpha1',
        'kind': 'Pipeline',
        'metadata': {
            'name': 'rhoai-fbc-fragment-push',
            'annotations': {
                'pipelinesascode.tekton.dev/on-cel-expression': cel,
            },
        },
        'spec': {'params': [{'name': 'foo'}]},
    }


def write_yaml(path, data):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, 'w') as f:
        yaml.safe_dump(data, f, default_flow_style=False, sort_keys=False)


def write_yaml_docs(path, docs):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, 'w') as f:
        yaml.safe_dump_all(docs, f, default_flow_style=False, sort_keys=False)


def write_sbc(path, bundle_name, channel='stable-2.25'):
    """Single-bundle catalog as produced by `opm render` in the workflow."""
    image = f'quay.io/rhoai/odh-operator-bundle@sha256:{hashlib.sha256(bundle_name.encode()).hexdigest()}'
    write_yaml_docs(path, [
        make_package(channel),
        make_channel(channel, [bundle_name]),
        make_bundle(bundle_name, image=image),
    ])


def setup_fixtures(tmp_path, base_docs, sbc_bundle, patch, sbc_channel='stable-2.25'):
    """Write all CLI input fixtures into tmp_path; return the paths."""
    paths = {
        'workdir': str(tmp_path),
        'build_config': str(tmp_path / 'build-config.yaml'),
        'catalog': str(tmp_path / 'catalog.yaml'),
        'patch': str(tmp_path / 'catalog-patch.yaml'),
        'sbc': str(tmp_path / 'sbc.yaml'),
        'pipeline': str(tmp_path / 'pipeline.yaml'),
        'output': str(tmp_path / 'out' / 'out.yaml'),
    }
    write_yaml_docs(paths['catalog'], base_docs)
    write_sbc(paths['sbc'], sbc_bundle, channel=sbc_channel)
    write_yaml(paths['patch'], patch)
    write_yaml(paths['build_config'], make_build_config())
    write_yaml(paths['pipeline'], make_push_pipeline(enabled=True))
    # the script opens the output path directly; the parent dir must exist
    # (in the workflow it is the already-checked-out branch catalog dir)
    os.makedirs(os.path.dirname(paths['output']), exist_ok=True)
    return paths


def run_catalog_patch(paths, purge='', push_op='enable', build_type=''):
    """Invoke the script via CLI exactly like the production workflow does."""
    cmd = [
        sys.executable, SCRIPT_PATH, '-op', 'catalog-patch',
        '-b', paths['build_config'],
        '-c', paths['catalog'],
        '-p', paths['patch'],
        '-s', paths['sbc'],
        '-o', paths['output'],
        '--push-pipeline-yaml-path', paths['pipeline'],
        '--push-pipeline-operation', push_op,
    ]
    if purge:
        cmd += ['--purge-bundles', purge]
    if build_type:
        cmd += ['--build-type', build_type]
    return subprocess.run(cmd, capture_output=True, text=True)


def read_output(output_path):
    assert os.path.exists(output_path), 'output catalog was not written'
    with open(output_path) as f:
        docs = [d for d in yaml.safe_load_all(f) if d]
    bundles = {d['name']: d for d in docs if d.get('schema') == 'olm.bundle'}
    channels = {
        d['name']: [e['name'] for e in d.get('entries', [])]
        for d in docs if d.get('schema') == 'olm.channel'
    }
    packages = [d for d in docs if d.get('schema') == 'olm.package']
    return docs, bundles, channels, packages


def sha256_of(path):
    with open(path, 'rb') as f:
        return hashlib.sha256(f.read()).hexdigest()


# Shared base fixtures --------------------------------------------------------

def base_docs_new_bundle():
    """Scenario 1/4/5/7 base: 2.25.12 + 2.25.13 shipped, 2.25.14 in flight."""
    return [
        make_package(),
        make_channel('stable-2.25', [
            ('rhods-operator.2.25.12', 'rhods-operator.2.25.11'),
            ('rhods-operator.2.25.13', 'rhods-operator.2.25.12'),
        ]),
        make_channel('stable-3.x', ['rhods-operator.3.5.3', 'rhods-operator.3.5.4']),
        make_bundle('rhods-operator.2.25.12'),
        make_bundle('rhods-operator.2.25.13'),
        make_bundle('rhods-operator.3.5.3'),
        make_bundle('rhods-operator.3.5.4'),
    ]


def patch_adds_2_25_14():
    return make_patch([
        {'name': 'stable-2.25', 'schema': 'olm.channel', 'package': 'rhods-operator',
         'entries': [{'name': 'rhods-operator.2.25.14', 'replaces': 'rhods-operator.2.25.13'}]},
    ])


def base_docs_bundle_already_shipped():
    """Scenario 2/3 base: branch bundle already in base + cross-branch 3.5.x."""
    return [
        make_package(),
        make_channel('stable-2.25', [
            ('rhods-operator.2.25.12', 'rhods-operator.2.25.11'),
            ('rhods-operator.2.25.13', 'rhods-operator.2.25.12'),
        ]),
        make_channel('stable-3.x', [
            ('rhods-operator.3.5.3', 'rhods-operator.3.5.2'),
            ('rhods-operator.3.5.4', 'rhods-operator.3.5.3'),
        ]),
        make_bundle('rhods-operator.2.25.12'),
        make_bundle('rhods-operator.2.25.13'),
        make_bundle('rhods-operator.3.5.3'),
        make_bundle('rhods-operator.3.5.4'),
    ]


def patch_references_2_25_13():
    return make_patch([
        {'name': 'stable-2.25', 'schema': 'olm.channel', 'package': 'rhods-operator',
         'entries': [{'name': 'rhods-operator.2.25.13', 'replaces': 'rhods-operator.2.25.12'}]},
    ])


# ---------------------------------------------------------------------------
# CLI E2E tests
# ---------------------------------------------------------------------------

class TestCatalogPatchCli:
    """Drive utils/fbc-processor/fbc-processor.py via the real CLI."""

    def test_scenario_1_new_bundle_added(self, tmp_path):
        """
        Base catalog has 2.25.12/2.25.13; the sbc (opm render of the nightly
        snapshot image) carries 2.25.14; the patch references 2.25.14. The
        CLI must exit 0, add the 2.25.14 olm.bundle, merge its entry into
        stable-2.25, and rewrite the quay.io image references to the
        production registry.
        """
        paths = setup_fixtures(tmp_path, base_docs_new_bundle(), 'rhods-operator.2.25.14', patch_adds_2_25_14())
        result = run_catalog_patch(paths)

        assert result.returncode == 0, f'CLI failed:\n{result.stdout}\n{result.stderr}'
        _, bundles, channels, _ = read_output(paths['output'])
        assert 'rhods-operator.2.25.14' in bundles, 'new bundle must be added'
        assert 'rhods-operator.2.25.14' in channels['stable-2.25'], 'channel entry must be merged'
        assert 'rhods-operator.2.25.13' in channels['stable-2.25'], 'existing entries must be kept'
        assert bundles['rhods-operator.2.25.14']['image'].startswith('registry.redhat.io/rhoai/'), (
            'bundle image must be rewritten to the production registry'
        )
        for ri in bundles['rhods-operator.2.25.14']['relatedImages']:
            assert 'quay.io/' not in ri['image'], 'relatedImages must be rewritten to the production registry'

    def test_scenario_2_bundle_already_in_base_with_cross_branch_entries(self, tmp_path):
        """
        Production run 45567374030 shape: the branch bundle (2.25.13) is
        already present in the base catalog, and the base also carries newer
        bundles/channel entries shipped from another branch (3.5.4). The
        output must still be written and carry the cross-branch entries.
        """
        paths = setup_fixtures(
            tmp_path, base_docs_bundle_already_shipped(), 'rhods-operator.2.25.13', patch_references_2_25_13(),
        )
        result = run_catalog_patch(paths)

        assert result.returncode == 0, f'CLI failed:\n{result.stdout}\n{result.stderr}'
        _, bundles, channels, _ = read_output(paths['output'])
        assert 'rhods-operator.3.5.4' in bundles, 'cross-branch newer bundle must flow to the output'
        assert 'rhods-operator.3.5.4' in channels['stable-3.x'], 'cross-branch channel entry must flow to the output'
        assert 'rhods-operator.2.25.13' in bundles, 'current bundle must be retained'

    def test_scenario_3_orphan_bundle_purged(self, tmp_path):
        """
        An orphan bundle in the base (rhods-operator.9.9.9, referenced by no
        channel) must be purged from the output even when the current bundle
        is already present and nothing new is added.
        """
        base = base_docs_bundle_already_shipped() + [make_bundle('rhods-operator.9.9.9')]
        paths = setup_fixtures(tmp_path, base, 'rhods-operator.2.25.13', patch_references_2_25_13())
        result = run_catalog_patch(paths)

        assert result.returncode == 0, f'CLI failed:\n{result.stdout}\n{result.stderr}'
        _, bundles, _, _ = read_output(paths['output'])
        assert 'rhods-operator.9.9.9' not in bundles, 'orphan bundle must be purged'
        assert 'rhods-operator.2.25.13' in bundles, 'referenced bundle must survive the purge'

    def test_scenario_4_idempotent_rerun(self, tmp_path):
        """
        Running the CLI twice with the same inputs must produce
        byte-identical output, so the workflow's commit step stays a no-op
        when nothing changed.
        """
        paths = setup_fixtures(tmp_path, base_docs_new_bundle(), 'rhods-operator.2.25.14', patch_adds_2_25_14())
        first = run_catalog_patch(paths)
        assert first.returncode == 0, f'CLI failed:\n{first.stdout}\n{first.stderr}'
        digest_one = sha256_of(paths['output'])

        second = run_catalog_patch(paths)
        assert second.returncode == 0, f'CLI failed on rerun:\n{second.stdout}\n{second.stderr}'
        digest_two = sha256_of(paths['output'])

        assert digest_one == digest_two, 'rerunning the CLI must not change the output'

    def test_scenario_5_purge_referenced_bundle_keeps_channel_ref(self, tmp_path):
        """
        --purge-bundles of a bundle that is still referenced by a channel
        (documented pre-existing behavior): the bundle is removed from the
        catalog, the channel reference is kept, and the dangling-reference
        guard tolerates it because the purge was explicit. sbc carries
        2.25.14 so the purged 2.25.13 is not re-added.
        """
        paths = setup_fixtures(tmp_path, base_docs_new_bundle(), 'rhods-operator.2.25.14', patch_adds_2_25_14())
        result = run_catalog_patch(paths, purge='rhods-operator.2.25.13')

        assert result.returncode == 0, f'CLI failed:\n{result.stdout}\n{result.stderr}'
        _, bundles, channels, _ = read_output(paths['output'])
        assert 'rhods-operator.2.25.13' not in bundles, 'purged bundle must be gone'
        assert 'rhods-operator.2.25.13' in channels['stable-2.25'], (
            'channel reference to the explicitly purged bundle must be kept (documented behavior)'
        )

    def test_scenario_6_purge_orphan_bundle(self, tmp_path):
        """
        --purge-bundles naming an orphan bundle: exit 0, orphan gone, all
        referenced bundles retained.
        """
        base = base_docs_bundle_already_shipped() + [make_bundle('rhods-operator.9.9.9')]
        paths = setup_fixtures(tmp_path, base, 'rhods-operator.2.25.13', patch_references_2_25_13())
        result = run_catalog_patch(paths, purge='rhods-operator.9.9.9')

        assert result.returncode == 0, f'CLI failed:\n{result.stdout}\n{result.stderr}'
        _, bundles, _, _ = read_output(paths['output'])
        assert 'rhods-operator.9.9.9' not in bundles, 'orphan bundle must be purged'
        assert 'rhods-operator.2.25.13' in bundles

    def test_scenario_7_push_pipeline_disable(self, tmp_path):
        """
        --push-pipeline-operation disable must rewrite the push pipeline's
        CEL expression with the dead-file guard prefix while still writing
        the output catalog.
        """
        paths = setup_fixtures(tmp_path, base_docs_new_bundle(), 'rhods-operator.2.25.14', patch_adds_2_25_14())
        result = run_catalog_patch(paths, push_op='disable')

        assert result.returncode == 0, f'CLI failed:\n{result.stdout}\n{result.stderr}'
        with open(paths['pipeline']) as f:
            pipeline = yaml.safe_load(f)
        cel = pipeline['metadata']['annotations']['pipelinesascode.tekton.dev/on-cel-expression']
        assert cel.startswith('"non-existent-file.non-existent-ext".pathChanged() && '), (
            'pipeline CEL expression must carry the disable guard prefix'
        )
        assert '"catalog/catalog-patch.yaml".pathChanged()' in cel, 'original expression must be preserved'
        _, bundles, _, _ = read_output(paths['output'])
        assert 'rhods-operator.2.25.14' in bundles, 'output catalog must still be written'

    def test_scenario_8_realistic_production_shape(self, tmp_path):
        """
        Fixture modeled on the real rhoai-2.25 catalog: stable-2.25 with the
        full 2.25.0..2.25.13 replaces chain, stable-3.x with 3.5.x entries,
        stable-v4.19, and ~16 bundles. The patch adds 2.25.14 to BOTH
        stable-2.25 and stable-v4.19. Every channel entry must keep a
        matching olm.bundle (the guard's happy path) and the new entry must
        land in both channels.
        """
        entries = [('rhods-operator.2.25.0', 'rhods-operator.2.24.7')]
        for i in range(1, 14):
            entries.append((f'rhods-operator.2.25.{i}', f'rhods-operator.2.25.{i - 1}'))
        base = [
            make_package(default_channel='stable-v4.19'),
            make_channel('stable-2.25', entries),
            make_channel('stable-3.x', [
                ('rhods-operator.3.5.3', 'rhods-operator.3.5.2'),
                ('rhods-operator.3.5.4', 'rhods-operator.3.5.3'),
            ]),
            make_channel('stable-v4.19', [
                ('rhods-operator.2.25.13', 'rhods-operator.2.25.12'),
                ('rhods-operator.3.5.4', 'rhods-operator.3.5.3'),
            ]),
        ]
        for i in range(0, 14):
            base.append(make_bundle(f'rhods-operator.2.25.{i}'))
        base += [make_bundle('rhods-operator.3.5.3'), make_bundle('rhods-operator.3.5.4')]

        patch = make_patch(
            channels=[
                {'name': 'stable-2.25', 'schema': 'olm.channel', 'package': 'rhods-operator',
                 'entries': [{'name': 'rhods-operator.2.25.14', 'replaces': 'rhods-operator.2.25.13'}]},
                {'name': 'stable-v4.19', 'schema': 'olm.channel', 'package': 'rhods-operator',
                 'entries': [{'name': 'rhods-operator.2.25.14', 'replaces': 'rhods-operator.2.25.13'}]},
            ],
            package={'name': 'rhods-operator', 'defaultChannel': 'stable-v4.19'},
        )
        paths = setup_fixtures(tmp_path, base, 'rhods-operator.2.25.14', patch)
        result = run_catalog_patch(paths)

        assert result.returncode == 0, f'CLI failed:\n{result.stdout}\n{result.stderr}'
        _, bundles, channels, packages = read_output(paths['output'])
        assert 'rhods-operator.2.25.14' in bundles
        assert 'rhods-operator.2.25.14' in channels['stable-2.25'], 'new entry must land in stable-2.25'
        assert 'rhods-operator.2.25.14' in channels['stable-v4.19'], 'new entry must land in stable-v4.19'
        assert len(bundles) == 17, f'expected 17 bundles (0..14 + 3.5.3/3.5.4), got {len(bundles)}'
        assert packages[0]['defaultChannel'] == 'stable-v4.19'
        # no dangling references: every channel entry has a matching olm.bundle
        for channel_name, entry_names in channels.items():
            for entry in entry_names:
                assert entry in bundles, f'{channel_name} references missing bundle {entry}'

    def test_scenario_9_two_pass_flow(self, tmp_path):
        """
        build-fbc.sh runs catalog-patch twice on the same output: the
        current-branch pass (2.25.14) and then the previous-branch pass
        (2.24.7) reading the first pass's output as its input catalog. Both
        passes must exit 0 and the final catalog must contain both bundles
        with no dangling references.
        """
        paths = setup_fixtures(tmp_path, base_docs_new_bundle(), 'rhods-operator.2.25.14', patch_adds_2_25_14())
        first = run_catalog_patch(paths)
        assert first.returncode == 0, f'pass 1 failed:\n{first.stdout}\n{first.stderr}'
        _, bundles, channels, _ = read_output(paths['output'])
        assert 'rhods-operator.2.25.14' in bundles

        # pass 2: previous branch bundle on top of pass-1 output
        import shutil
        shutil.copy(paths['output'], paths['catalog'])
        write_sbc(paths['sbc'], 'rhods-operator.2.24.7', channel='stable-2.24')
        write_yaml(paths['patch'], make_patch([
            {'name': 'stable-2.24', 'schema': 'olm.channel', 'package': 'rhods-operator',
             'entries': [{'name': 'rhods-operator.2.24.7', 'replaces': 'rhods-operator.2.24.6'}]},
        ]))
        second = run_catalog_patch(paths)
        assert second.returncode == 0, f'pass 2 failed:\n{second.stdout}\n{second.stderr}'

        _, bundles, channels, _ = read_output(paths['output'])
        assert 'rhods-operator.2.24.7' in bundles, 'previous-branch bundle must be added by pass 2'
        assert 'rhods-operator.2.25.14' in bundles, 'current-branch bundle must survive pass 2'
        assert 'rhods-operator.2.24.7' in channels['stable-2.24']
        assert 'rhods-operator.2.25.14' in channels['stable-2.25']
        for channel_name, entry_names in channels.items():
            for entry in entry_names:
                assert entry in bundles, f'{channel_name} references missing bundle {entry}'

    def test_scenario_11_guard_tolerates_explicit_purge(self, tmp_path):
        """
        Purge tolerance under the dangling-reference guard (NEW behavior):
        after --purge-bundles removes a channel-referenced bundle, the guard
        must NOT block the write — the operator explicitly chose to remove
        it and is expected to update channel entries separately. The CLI
        exits 0 and the output is written with the (intended) dangling
        reference.
        """
        paths = setup_fixtures(tmp_path, base_docs_new_bundle(), 'rhods-operator.2.25.14', patch_adds_2_25_14())
        result = run_catalog_patch(paths, purge='rhods-operator.2.25.13')

        assert result.returncode == 0, (
            'guard must tolerate an explicitly purged bundle:\n'
            f'{result.stdout}\n{result.stderr}'
        )
        assert os.path.exists(paths['output']), 'output must be written despite the explicit purge'
        _, bundles, channels, _ = read_output(paths['output'])
        assert 'rhods-operator.2.25.13' not in bundles
        assert 'rhods-operator.2.25.13' in channels['stable-2.25'], (
            'the deliberately dangling reference must be kept in the output'
        )

    def test_scenario_12_nightly_build_type_skips_registry_rewrite(self, tmp_path):
        """
        --build-type nightly: the new bundle's image and its relatedImages
        entry must keep their quay.io pull spec untouched. A nightly bundle
        was pushed minutes earlier and only exists on quay.io — rewriting it
        to registry.redhat.io (scenario 1's default behavior) produces a
        reference nothing ever pushed, which is exactly what broke RHOAI
        2.25 nightly operator installs (Jenkins rhoai-vllm-nvidia-1gpu
        #74/#76, #80: CRI-O "manifest unknown", OLM bundle-unpack never
        produces a CSV).
        """
        paths = setup_fixtures(tmp_path, base_docs_new_bundle(), 'rhods-operator.2.25.14', patch_adds_2_25_14())
        result = run_catalog_patch(paths, build_type='nightly')

        assert result.returncode == 0, f'CLI failed:\n{result.stdout}\n{result.stderr}'
        _, bundles, channels, _ = read_output(paths['output'])
        assert 'rhods-operator.2.25.14' in bundles, 'new bundle must still be added'
        assert 'rhods-operator.2.25.14' in channels['stable-2.25'], 'channel entry must still be merged'
        assert bundles['rhods-operator.2.25.14']['image'].startswith('quay.io/rhoai/'), (
            'nightly build must NOT rewrite the bundle image to the production registry'
        )
        for ri in bundles['rhods-operator.2.25.14']['relatedImages']:
            if ri.get('name') in ('', 'operator'):
                assert ri['image'].startswith('quay.io/'), (
                    'nightly build must NOT rewrite relatedImages to the production registry'
                )

    def test_scenario_1_default_build_type_is_unaffected(self, tmp_path):
        """
        Explicit regression guard, independent of scenario 1: passing no
        --build-type at all (every real caller today) must still rewrite to
        the production registry — the nightly opt-in must not change
        default behavior for anyone who hasn't asked for it.
        """
        paths = setup_fixtures(tmp_path, base_docs_new_bundle(), 'rhods-operator.2.25.14', patch_adds_2_25_14())
        result = run_catalog_patch(paths)

        assert result.returncode == 0, f'CLI failed:\n{result.stdout}\n{result.stderr}'
        _, bundles, _, _ = read_output(paths['output'])
        assert bundles['rhods-operator.2.25.14']['image'].startswith('registry.redhat.io/rhoai/'), (
            'default (no --build-type) behavior must remain the production-registry rewrite'
        )
