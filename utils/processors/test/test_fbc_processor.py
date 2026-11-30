"""
Tests for fbc-processor.py — patch_catalog orchestration.

Tests the end-to-end patch_catalog flow including bundle extraction,
image replacement, package/channel patching, orphan cleanup, and
explicit purge. Helper functions (patch_olm_package, patch_olm_channels,
purge_orphan_bundles) are rigorously tested in test_catalog_util.py —
these tests focus on the orchestration logic unique to fbc_processor.
"""

import os
import sys
import pytest
import yaml
from collections import defaultdict
from unittest.mock import patch, MagicMock

processors_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
if processors_root not in sys.path:
    sys.path.insert(0, processors_root)

import constants.constants as CONSTANTS


# ---------------------------------------------------------------------------
# Helpers — build minimal YAML fixture files
# ---------------------------------------------------------------------------

def write_multi_doc_yaml(path, docs):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, 'w') as f:
        yaml.dump_all(docs, f)


def write_yaml(path, data):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, 'w') as f:
        yaml.dump(data, f)


def make_bundle(name, image='quay.io/rhoai/odh-operator-bundle@sha256:abc123'):
    return {
        'schema': CONSTANTS.OLM_BUNDLE_SCHEMA,
        'name': name,
        'image': image,
        'relatedImages': [
            {'name': '', 'image': image},
            {'name': 'operator_image', 'image': 'registry.redhat.io/rhoai/odh-rhel9-operator@sha256:def456'},
        ]
    }


def make_channel(name, entry_names):
    return {
        'schema': CONSTANTS.OLM_CHANNEL_SCHEMA,
        'name': name,
        'package': 'rhods-operator',
        'entries': [{'name': n} for n in entry_names]
    }


def make_package(default_channel='stable'):
    return {
        'schema': CONSTANTS.OLM_PACKAGE_SCHEMA,
        'name': 'rhods-operator',
        'defaultChannel': default_channel,
        'icon': {'base64data': 'icondata', 'mediatype': 'image/svg+xml'}
    }


def make_push_pipeline(enabled=True):
    cel = '"catalog/**".pathChanged()'
    if not enabled:
        cel = '"non-existent-file.non-existent-ext".pathChanged() && ' + cel
    return {
        'metadata': {
            'annotations': {
                'pipelinesascode.tekton.dev/on-cel-expression': cel
            }
        }
    }


def make_build_config():
    return {
        'config': {
            'replacements': [{
                'registry': 'quay.io',
                'repo_mappings': {
                    'rhoai/odh-operator-bundle': 'rhoai/odh-operator-bundle',
                    'rhoai/odh-rhel9-operator': 'rhoai/odh-rhel9-operator',
                }
            }]
        }
    }


def make_patch_dict(default_channel='stable-3.x', channel_name='beta', entry_name='rhods-operator.3.5.0-ea.1'):
    return {
        'patch': {
            'olm.package': {'name': 'rhods-operator', 'defaultChannel': default_channel},
            'olm.channels': [{
                'name': channel_name,
                'schema': 'olm.channel',
                'package': 'rhods-operator',
                'entries': [{'name': entry_name, 'skipRange': '>=3.4.0 <3.5.0'}]
            }]
        }
    }


def make_sbc_docs(bundle_name='rhods-operator.3.5.0-ea.1',
                  image='quay.io/rhoai/odh-operator-bundle@sha256:abc123'):
    return [
        {'schema': CONSTANTS.OLM_PACKAGE_SCHEMA, 'name': 'rhods-operator', 'defaultChannel': 'stable-v3'},
        {'schema': CONSTANTS.OLM_CHANNEL_SCHEMA, 'name': 'stable-v3',
         'entries': [{'name': bundle_name}]},
        make_bundle(bundle_name, image)
    ]


def setup_processor_files(tmp_path, catalog_docs=None, sbc_docs=None,
                          patch_dict=None, build_config=None, push_pipeline=None):
    """Write all fixture files and return paths dict."""
    catalog_path = str(tmp_path / 'input-catalog.yaml')
    sbc_path = str(tmp_path / 'sbc.yaml')
    patch_path = str(tmp_path / 'catalog-patch.yaml')
    build_config_path = str(tmp_path / 'build-config.yaml')
    push_pipeline_path = str(tmp_path / 'push-pipeline.yaml')
    output_path = str(tmp_path / 'output' / 'catalog.yaml')
    build_args_path = str(tmp_path / 'catalog_build_args.map')

    write_multi_doc_yaml(catalog_path, catalog_docs or [
        make_package(),
        make_channel('fast', ['rhods-operator.2.25.6']),
        make_channel('beta', ['rhods-operator.3.4.0-ea.2']),
        make_bundle('rhods-operator.2.25.6', 'registry.redhat.io/rhoai/odh-operator-bundle@sha256:existing'),
        make_bundle('rhods-operator.3.4.0-ea.2', 'registry.redhat.io/rhoai/odh-operator-bundle@sha256:oldea'),
    ])
    write_multi_doc_yaml(sbc_path, sbc_docs or make_sbc_docs())
    write_yaml(patch_path, patch_dict or make_patch_dict())
    write_yaml(build_config_path, build_config or make_build_config())
    write_yaml(push_pipeline_path, push_pipeline or make_push_pipeline())

    return {
        'input_catalog_path': catalog_path,
        'single_bundle_catalog_path': sbc_path,
        'patch_yaml_path': patch_path,
        'build_config_path': build_config_path,
        'push_pipeline_yaml_path': push_pipeline_path,
        'output_catalog_path': output_path,
        'catalog_build_args_file_path': build_args_path,
    }


@pytest.fixture
def processor_factory(tmp_path):
    """Factory that creates an fbc_processor with controlled fixtures."""
    from importlib import import_module
    # Import as module since filename has hyphens
    spec = __import__('importlib').util.spec_from_file_location(
        'fbc_processor_mod',
        os.path.join(processors_root, 'fbc-processor.py')
    )
    mod = __import__('importlib').util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    def _factory(paths=None, purge_bundles='', bundle_git_url='https://github.com/org/repo', **overrides):
        if paths is None:
            paths = setup_processor_files(tmp_path, **overrides)

        with patch.object(mod.util, 'fetch_file_data_from_github', return_value='COMP_GIT_URL=http://x\nCOMP_GIT_COMMIT=abc\n'), \
             patch.object(mod.util, 'fetch_files_from_git_repo', return_value={CONSTANTS.BUNDLE_BUILD_ARGS_PATH: 'COMP_GIT_URL=http://x\nCOMP_GIT_COMMIT=abc\n'}):
            processor = mod.fbc_processor(
                rhoai_version='rhoai-3.5-ea.1',
                build_type='ci',
                build_config_path=paths['build_config_path'],
                patch_yaml_path=paths['patch_yaml_path'],
                single_bundle_catalog_path=paths['single_bundle_catalog_path'],
                input_catalog_path=paths['input_catalog_path'],
                output_catalog_path=paths['output_catalog_path'],
                bundle_git_url=bundle_git_url,
                bundle_git_commit='abc123',
                catalog_build_args_file_path=paths['catalog_build_args_file_path'],
                push_pipeline_yaml_path=paths['push_pipeline_yaml_path'],
                push_pipeline_operation='enable',
                purge_bundles=purge_bundles,
            )
        return processor, mod

    return _factory


# ===========================================================================
# patch_catalog — orchestration tests
# ===========================================================================

class TestPatchCatalog:

    def test_happy_path_new_bundle_added(self, processor_factory):
        """New bundle from SBC is added to catalog with image replacement."""
        processor, _ = processor_factory()
        processor.patch_catalog()

        bundle = processor.catalog_dict[CONSTANTS.OLM_BUNDLE_SCHEMA].get('rhods-operator.3.5.0-ea.1')
        assert bundle is not None
        # Top-level image replaced
        assert 'registry.redhat.io' in bundle['image']
        assert 'quay.io' not in bundle['image']

    def test_bundle_image_replacement_relatedimages_entry(self, processor_factory):
        """The relatedImages entry matching the bundle image is also replaced."""
        processor, _ = processor_factory()
        processor.patch_catalog()

        bundle = processor.catalog_dict[CONSTANTS.OLM_BUNDLE_SCHEMA]['rhods-operator.3.5.0-ea.1']
        bundle_related = [e for e in bundle['relatedImages'] if e.get('image', '') == bundle['image']]
        assert len(bundle_related) >= 1

    def test_other_relatedimages_untouched(self, processor_factory):
        """relatedImages already on registry.redhat.io are not modified."""
        processor, _ = processor_factory()
        processor.patch_catalog()

        bundle = processor.catalog_dict[CONSTANTS.OLM_BUNDLE_SCHEMA]['rhods-operator.3.5.0-ea.1']
        operator_entry = [e for e in bundle['relatedImages'] if e['name'] == 'operator_image']
        assert len(operator_entry) == 1
        assert operator_entry[0]['image'] == 'registry.redhat.io/rhoai/odh-rhel9-operator@sha256:def456'

    def test_idempotent_bundle_already_exists(self, processor_factory, tmp_path):
        """If the bundle already exists, catalog patching remains a no-op."""
        catalog_docs = [
            make_package(),
            make_channel('fast', ['rhods-operator.3.5.0-ea.1']),
            make_bundle('rhods-operator.3.5.0-ea.1', 'registry.redhat.io/rhoai/odh-operator-bundle@sha256:existing'),
        ]
        paths = setup_processor_files(tmp_path, catalog_docs=catalog_docs)
        processor, _ = processor_factory(paths=paths)

        original_dict = dict(processor.catalog_dict[CONSTANTS.OLM_BUNDLE_SCHEMA])
        processor.patch_catalog()

        assert processor.catalog_dict[CONSTANTS.OLM_BUNDLE_SCHEMA] == original_dict
        assert processor.catalog_dict[CONSTANTS.OLM_PACKAGE_SCHEMA]['rhods-operator']['defaultChannel'] == 'stable'
        assert 'beta' not in processor.catalog_dict[CONSTANTS.OLM_CHANNEL_SCHEMA]

    def test_missing_sbc_exits(self, processor_factory, tmp_path):
        """If SBC has no olm.bundle, sys.exit(1) is called."""
        sbc_docs = [
            {'schema': CONSTANTS.OLM_PACKAGE_SCHEMA, 'name': 'rhods-operator'},
            {'schema': CONSTANTS.OLM_CHANNEL_SCHEMA, 'name': 'stable-v3', 'entries': []},
        ]
        paths = setup_processor_files(tmp_path, sbc_docs=sbc_docs)
        processor, _ = processor_factory(paths=paths)

        with pytest.raises(SystemExit):
            processor.patch_catalog()

    def test_default_channel_updated(self, processor_factory):
        """After patching, defaultChannel reflects the patch definition."""
        processor, _ = processor_factory()
        processor.patch_catalog()

        pkg = processor.catalog_dict[CONSTANTS.OLM_PACKAGE_SCHEMA]['rhods-operator']
        assert pkg['defaultChannel'] == 'stable-3.x'

    def test_beta_channel_reset(self, processor_factory):
        """Beta channel (RESET_CHANNEL) is fully replaced — old EA entry gone."""
        processor, _ = processor_factory()
        processor.patch_catalog()

        beta = processor.catalog_dict[CONSTANTS.OLM_CHANNEL_SCHEMA]['beta']
        entry_names = [e['name'] for e in beta['entries']]
        assert 'rhods-operator.3.5.0-ea.1' in entry_names
        assert 'rhods-operator.3.4.0-ea.2' not in entry_names

    def test_orphan_purged_after_reset(self, processor_factory):
        """Old EA bundle becomes orphan after beta reset and is purged."""
        processor, _ = processor_factory()
        processor.patch_catalog()

        assert 'rhods-operator.3.4.0-ea.2' not in processor.catalog_dict[CONSTANTS.OLM_BUNDLE_SCHEMA]

    def test_explicit_purge(self, processor_factory):
        """--purge-bundles removes the named bundle."""
        processor, _ = processor_factory(purge_bundles='rhods-operator.2.25.6')
        processor.patch_catalog()

        assert 'rhods-operator.2.25.6' not in processor.catalog_dict[CONSTANTS.OLM_BUNDLE_SCHEMA]

    def test_explicit_purge_multiple_names_and_whitespace(self, processor_factory, caplog):
        """Purge multiple bundles, including one already removed as an orphan."""
        processor, _ = processor_factory(
            purge_bundles='rhods-operator.2.25.6, rhods-operator.3.4.0-ea.2, missing, '
        )
        processor.patch_catalog()

        bundles = processor.catalog_dict[CONSTANTS.OLM_BUNDLE_SCHEMA]
        assert 'rhods-operator.2.25.6' not in bundles
        assert 'rhods-operator.3.4.0-ea.2' not in bundles
        assert 'Requested purge bundle not found in catalog: missing' in caplog.text
        assert 'Requested purge bundle not found in catalog: rhods-operator.3.4.0-ea.2' not in caplog.text

    def test_existing_bundle_still_runs_explicit_purge(self, processor_factory, tmp_path):
        """Explicit purges still apply when the incoming bundle is already present."""
        bundle_name = 'rhods-operator.3.5.0-ea.1'
        old_bundle = 'rhods-operator.2.25.6'
        catalog_docs = [
            make_package(),
            make_channel('fast', [bundle_name, old_bundle]),
            make_bundle(bundle_name, 'registry.redhat.io/rhoai/odh-operator-bundle@sha256:abc123'),
            make_bundle(old_bundle, 'registry.redhat.io/rhoai/odh-operator-bundle@sha256:old'),
        ]
        paths = setup_processor_files(tmp_path, catalog_docs=catalog_docs)
        processor, _ = processor_factory(paths=paths, purge_bundles=old_bundle)
        processor.patch_catalog()

        bundles = processor.catalog_dict[CONSTANTS.OLM_BUNDLE_SCHEMA]
        assert bundle_name in bundles
        assert old_bundle not in bundles

    def test_no_explicit_purge(self, processor_factory):
        """Without --purge-bundles, referenced bundles are not removed."""
        processor, _ = processor_factory()
        processor.patch_catalog()

        # 2.25.6 is still referenced by fast channel — should remain
        assert 'rhods-operator.2.25.6' in processor.catalog_dict[CONSTANTS.OLM_BUNDLE_SCHEMA]

    def test_two_pass_flow(self, processor_factory, tmp_path):
        """Simulates the Taskfile two-pass: current release then previous release."""
        # Pass 1: add current release bundle
        paths = setup_processor_files(tmp_path)
        processor, _ = processor_factory(paths=paths)

        processor.catalog_build_args = 'KEY=VALUE\n'
        processor.patch_catalog()

        # Pass 2: add previous release bundle to the same catalog
        prev_sbc_docs = make_sbc_docs(
            bundle_name='rhods-operator.2.25.7',
            image='quay.io/rhoai/odh-operator-bundle@sha256:prev123'
        )
        prev_sbc_path = str(tmp_path / 'prev-sbc.yaml')
        write_multi_doc_yaml(prev_sbc_path, prev_sbc_docs)

        prev_patch = make_patch_dict(
            default_channel='stable',
            channel_name='fast',
            entry_name='rhods-operator.2.25.7'
        )
        prev_patch_path = str(tmp_path / 'prev-patch.yaml')
        write_yaml(prev_patch_path, prev_patch)

        # Update paths for pass 2
        processor.single_bundle_catalog_path = prev_sbc_path
        processor.patch_yaml_path = prev_patch_path
        processor.patch_dict = prev_patch
        processor.patch_catalog()

        # Both bundles should be in the catalog
        assert 'rhods-operator.3.5.0-ea.1' in processor.catalog_dict[CONSTANTS.OLM_BUNDLE_SCHEMA]
        assert 'rhods-operator.2.25.7' in processor.catalog_dict[CONSTANTS.OLM_BUNDLE_SCHEMA]

    def test_no_matching_replacement(self, processor_factory, tmp_path):
        """Bundle image not in repo_mappings — no replacement applied."""
        sbc_docs = make_sbc_docs(
            bundle_name='rhods-operator.3.5.0-ea.1',
            image='some-other-registry.io/other-repo@sha256:xyz'
        )
        paths = setup_processor_files(tmp_path, sbc_docs=sbc_docs)
        processor, _ = processor_factory(paths=paths)
        processor.patch_catalog()

        bundle = processor.catalog_dict[CONSTANTS.OLM_BUNDLE_SCHEMA]['rhods-operator.3.5.0-ea.1']
        assert bundle['image'] == 'some-other-registry.io/other-repo@sha256:xyz'

    def test_non_github_repo_uses_git_clone(self, processor_factory):
        """Non-GitHub bundle_git_url uses fetch_files_from_git_repo instead of raw.githubusercontent."""
        processor, mod = processor_factory(bundle_git_url='https://gitlab.com/redhat/rhel-ai/repo')

        with patch.object(mod.util, 'fetch_files_from_git_repo',
                          return_value={CONSTANTS.BUNDLE_BUILD_ARGS_PATH: 'COMP_GIT_URL=http://x\nCOMP_GIT_COMMIT=abc\n'}) as clone, \
             patch.object(mod.util, 'fetch_file_data_from_github') as github_fetch:
            processor.catalog_build_args = processor.generate_catalog_build_args()

        clone.assert_called_once_with(
            git_url='https://gitlab.com/redhat/rhel-ai/repo',
            git_commit='abc123',
            file_paths=[CONSTANTS.BUNDLE_BUILD_ARGS_PATH],
        )
        github_fetch.assert_not_called()
        assert 'COMP_GIT_URL' in processor.catalog_build_args

    def test_github_repo_uses_raw_file_fetch(self, processor_factory):
        """GitHub bundle_git_url uses the raw file fetch rather than a clone."""
        processor, mod = processor_factory()

        with patch.object(mod.util, 'fetch_file_data_from_github',
                          return_value='COMP_GIT_URL=http://x\nCOMP_GIT_COMMIT=abc\n') as github_fetch, \
             patch.object(mod.util, 'fetch_files_from_git_repo') as clone:
            processor.catalog_build_args = processor.generate_catalog_build_args()

        github_fetch.assert_called_once_with(
            git_url='https://github.com/org/repo',
            git_commit='abc123',
            file_path=CONSTANTS.BUNDLE_BUILD_ARGS_PATH,
        )
        clone.assert_not_called()
        assert 'COMP_GIT_URL' in processor.catalog_build_args

    def test_stale_snapshot_mismatch_exits(self, processor_factory, tmp_path):
        """Stale SBC adds bundle .3.5.0-ea.0 but patch references .3.5.0-ea.1 → SystemExit."""
        # SBC produces a stale bundle name
        sbc_docs = make_sbc_docs(
            bundle_name='rhods-operator.3.5.0-ea.0',
            image='quay.io/rhoai/odh-operator-bundle@sha256:stale',
        )
        # Patch references the latest
        patch_dict = make_patch_dict(
            default_channel='stable-3.x',
            channel_name='beta',
            entry_name='rhods-operator.3.5.0-ea.1',
        )
        paths = setup_processor_files(tmp_path, sbc_docs=sbc_docs, patch_dict=patch_dict)
        processor, _ = processor_factory(paths=paths)

        with pytest.raises(SystemExit):
            processor.patch_catalog()

    def test_explicit_purge_does_not_trigger_validation(self, processor_factory, tmp_path):
        """--purge-bundles on a still-referenced bundle must NOT trigger validation error."""
        bundle_name = 'rhods-operator.3.5.0-ea.1'
        old_bundle = 'rhods-operator.2.25.6'
        catalog_docs = [
            make_package(),
            make_channel('fast', [bundle_name, old_bundle]),
            make_bundle(bundle_name, 'registry.redhat.io/rhoai/odh-operator-bundle@sha256:abc123'),
            make_bundle(old_bundle, 'registry.redhat.io/rhoai/odh-operator-bundle@sha256:old'),
        ]
        paths = setup_processor_files(tmp_path, catalog_docs=catalog_docs)
        processor, _ = processor_factory(paths=paths, purge_bundles=old_bundle)

        # Must NOT raise — purge is explicit and happens after validation
        processor.patch_catalog()


    def test_rerun_with_same_purge_on_dangling_output_does_not_exit(self, processor_factory, tmp_path):
        """
        Re-run against the output of a previous explicit purge: the input
        catalog already lacks the purged bundle but still carries its channel
        reference (dangling by design), and the operator supplies the same
        --purge-bundles request. Validation must exempt the requested purge
        name and let the run complete — previously it exited before the
        purge was applied.
        """
        new_bundle = 'rhods-operator.3.5.0-ea.2'
        purged_bundle = 'rhods-operator.2.25.6'
        catalog_docs = [
            make_package(),
            # dangling reference to the previously purged bundle, by design
            make_channel('fast', [new_bundle, purged_bundle]),
            make_bundle(new_bundle, 'registry.redhat.io/rhoai/odh-operator-bundle@sha256:new'),
        ]
        sbc_docs = make_sbc_docs(bundle_name=new_bundle)
        patch_dict = make_patch_dict(entry_name=new_bundle)
        paths = setup_processor_files(tmp_path, catalog_docs=catalog_docs,
                                      sbc_docs=sbc_docs, patch_dict=patch_dict)
        processor, _ = processor_factory(paths=paths, purge_bundles=purged_bundle)

        # Must NOT raise — the purge request exempts the dangling reference
        processor.patch_catalog()

    def test_existing_bundle_path_validates_dangling_references(self, processor_factory, tmp_path):
        """
        The SBC bundle already exists in the input catalog (patching skipped),
        but a channel references a bundle that is missing and was NOT
        requested for purge. The early-return path must still validate and
        exit instead of writing the dangling reference to the output.
        """
        existing_bundle = 'rhods-operator.3.5.0-ea.1'
        catalog_docs = [
            make_package(),
            make_channel('fast', [existing_bundle, 'rhods-operator.2.25.6']),
            make_bundle(existing_bundle, 'registry.redhat.io/rhoai/odh-operator-bundle@sha256:abc123'),
            # rhods-operator.2.25.6 bundle absent -> dangling reference
        ]
        paths = setup_processor_files(tmp_path, catalog_docs=catalog_docs)
        processor, _ = processor_factory(paths=paths, purge_bundles='')

        with pytest.raises(SystemExit):
            processor.patch_catalog()
