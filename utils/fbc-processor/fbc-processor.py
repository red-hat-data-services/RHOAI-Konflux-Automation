import os, re, requests
from jsonupdate_ng import jsonupdate_ng
import argparse
import subprocess
import yaml
import ruamel.yaml as ruyaml
import json
from collections import defaultdict
from ruamel.yaml.scalarstring import DoubleQuotedScalarString
import base64
import sys
import time
from datetime import timezone
from email.utils import parsedate_to_datetime


def tag_sort_key(tag: dict) -> float:
    """Numeric recency key for a quay tag entry (higher == newer).

    quay returns start_ts (epoch seconds) on tag entries; last_modified is an
    RFC 1123 string ("Fri, 04 Dec 2026 09:25:49 -0000") whose weekday prefix
    makes lexicographic comparison wrong across weekdays ("Thu" > "Fri").

    RFC 2822 reads the "-0000" quay emits as "offset unknown", so
    parsedate_to_datetime() hands back a *naive* datetime. .timestamp() would
    then resolve it against the process's local timezone and shift the key by
    the local UTC offset, which can order a fallback key against a start_ts key
    incorrectly. Naive results are therefore pinned to UTC; a real offset
    ("+0200") is already tz-aware and is left untouched.
    """
    ts = tag.get('start_ts')
    if ts is not None:
        return float(ts)
    lm = tag.get('last_modified', '')
    if lm:
        try:
            parsed = parsedate_to_datetime(lm)
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            return parsed.timestamp()
        except (KeyError, TypeError, ValueError):
            pass
    return 0.0


class fbc_processor:
    PRODUCTION_REGISTRY = 'registry.redhat.io'
    # Channel names that are reset from patch (no merge with base catalog).
    RESET_CHANNELS = {'beta'}

    def __init__(self, build_config_path:str, catalog_yaml_path:str, patch_yaml_path:str, single_bundle_path:str, output_file_path:str, push_pipeline_operation:str, push_pipeline_yaml_path:str, purge_bundles:str):
        self.build_config_path = build_config_path
        self.catalog_yaml_path = catalog_yaml_path
        self.patch_yaml_path = patch_yaml_path
        self.single_bundle_path = single_bundle_path
        self.output_file_path = output_file_path
        self.catalog_dict:defaultdict = self.parse_catalog_yaml()
        self.explicitly_purged_bundles = set(name for name in purge_bundles.split(",") if name.strip())
        self.purge_olm_bundles(purge_bundles.split(","))
        self.patch_dict = self.parse_patch_yaml()
        self.build_config = yaml.safe_load(open(self.build_config_path))
        self.current_olm_bundle = self.parse_single_bundle_catalog()
        self.push_pipeline_operation = push_pipeline_operation
        self.push_pipeline_yaml_path = push_pipeline_yaml_path
        self.push_pipeline_dict = ruyaml.load(open(self.push_pipeline_yaml_path), Loader=ruyaml.RoundTripLoader, preserve_quotes=True)

    def parse_catalog_yaml(self):
        # objs = yaml.safe_load_all(open(self.catalog_yaml_path))
        objs = ruyaml.load_all(open(self.catalog_yaml_path), Loader=ruyaml.RoundTripLoader, preserve_quotes=True)
        # print(type(objs))
        catalog_dict = defaultdict(dict)
        for obj in objs:
            catalog_dict[obj['schema']][obj['name']] = obj
        return catalog_dict

    def parse_single_bundle_catalog(self):
        # objs = yaml.safe_load_all(open(self.single_bundle_path))
        objs = ruyaml.load_all(open(self.single_bundle_path), Loader=ruyaml.RoundTripLoader, preserve_quotes=True)
        single_olm_bundle = None
        for obj in objs:
            if obj['schema'] == 'olm.bundle':
                single_olm_bundle = obj
                break
        return single_olm_bundle

    def parse_patch_yaml(self):
        return yaml.safe_load(open(self.patch_yaml_path))
    def patch_catalog_yaml(self):
        self.patch_olm_bundles()

        if 'olm.package' in self.patch_dict['patch']:
            self.patch_olm_package()
        if 'olm.channels' in self.patch_dict['patch']:
            self.patch_olm_channels()

        self.process_push_pipeline()
        self.purge_unused_olm_bundles()
        self.validate_channel_bundle_references()
        self.write_output_catalog()

    def write_output_catalog(self):
        docs = [doc for schema, schema_val in self.catalog_dict.items() for name, doc in schema_val.items()]
        # yaml.add_representer(str, str_presenter)
        # yaml.representer.SafeRepresenter.add_representer(str, str_presenter)
        # yaml.safe_dump_all(docs, open(self.output_file_path, 'w'), sort_keys=False)

        ruyaml.dump_all(docs, open(self.output_file_path, 'w'), Dumper=ruyaml.RoundTripDumper,
                        default_flow_style=False)

    def process_push_pipeline(self):
        current_on_cel_expr = self.push_pipeline_dict['metadata']['annotations']['pipelinesascode.tekton.dev/on-cel-expression']
        disable_ext = 'non-existent-file.non-existent-ext'
        disable_expr = f'"{disable_ext}".pathChanged() && '
        updated=False
        if self.push_pipeline_operation.lower() == 'enable' and disable_ext in current_on_cel_expr:
            self.push_pipeline_dict['metadata']['annotations']['pipelinesascode.tekton.dev/on-cel-expression'] = current_on_cel_expr.replace(disable_expr, '')
            updated = True
        elif self.push_pipeline_operation.lower() == 'disable' and disable_ext not in current_on_cel_expr:
            self.push_pipeline_dict['metadata']['annotations']['pipelinesascode.tekton.dev/on-cel-expression'] = f'{disable_expr}{current_on_cel_expr}'
            updated = True

        if updated:
            ruyaml.dump(self.push_pipeline_dict, open(self.push_pipeline_yaml_path, 'w'), Dumper=ruyaml.RoundTripDumper,
                    default_flow_style=False)

    def patch_olm_package(self):
        SCHEMA = 'olm.package'
        patch = self.patch_dict['patch'][SCHEMA]
        self.catalog_dict[SCHEMA][patch['name']] = jsonupdate_ng.updateJson(self.catalog_dict[SCHEMA][patch['name']], patch)


    def patch_olm_channels(self):
        SCHEMA = 'olm.channel'
        PATCH_SCHEMA = 'olm.channels'
        for channel in self.patch_dict['patch'][PATCH_SCHEMA]:
            if channel['name'] in self.catalog_dict[SCHEMA] and channel['name'] not in self.RESET_CHANNELS:
                self.catalog_dict[SCHEMA][channel['name']] = jsonupdate_ng.updateJson(self.catalog_dict[SCHEMA][channel['name']], channel, meta={'listPatchScheme': {'$.entries': {'key': 'name'}}})
            else:
                # If reset channel or new channel, take full definition from patch.
                self.catalog_dict[SCHEMA][channel['name']] = channel


    def apply_replacements_to_catalog(self, olm_bundle):
        olm_bundle['image'] = self.apply_replacement(olm_bundle['image'])

        for relatedImage in olm_bundle['relatedImages']:
            relatedImage['image'] = self.apply_replacement(relatedImage['image'])

        # Commenting this out since bundle is now referncing to the RH registry images
        # for property in olm_bundle['properties']:
        #     if property['type'] == 'olm.bundle.object':
        #         property['value']['data'] = self.apply_replacemenmt_to_olm_bundle_object(property['value']['data'])
        return olm_bundle


    def apply_replacemenmt_to_olm_bundle_object(self, encoded_object:str):
        bundle_str:str = base64.b64decode(encoded_object).decode('utf-8')
        bundle_object = json.loads(bundle_str)
        encoded_output = encoded_object
        if bundle_object['kind'] == 'ClusterServiceVersion':
            envs = \
            bundle_object['spec']['install']['spec']['deployments'][0]['spec']['template']['spec']['containers'][0][
                'env']
            for env in envs:
                if 'value' in env:
                    env['value'] = self.apply_replacement(env['value'])
            encoded_output = base64.b64encode(json.dumps(bundle_object).encode()).decode('utf-8')
            encoded_output = encoded_output.replace('\n', '')

        return encoded_output



    def apply_replacement(self, value:str):
        if value:
            for replacement in self.build_config['config']['replacements']:
                intermediate_registry = replacement['registry']
                for old, new in replacement['repo_mappings'].items():
                    value = value.replace(f'{intermediate_registry}/{old}@', f'{self.PRODUCTION_REGISTRY}/{new}@')
        return value


    def purge_olm_bundles(self, purge_bundles):
        to_delete = [name for name in self.catalog_dict['olm.bundle'] if name in purge_bundles]
        for name in to_delete:
            del self.catalog_dict['olm.bundle'][name]

    def purge_unused_olm_bundles(self):
        channel_objs = self.catalog_dict['olm.channel']
        referenced_bundles = set()
        for channel_name, channel_obj in channel_objs.items():
            for entry in channel_obj['entries']:
                bundle_name = entry['name']
                referenced_bundles.add(bundle_name)
        to_delete = [name for name in self.catalog_dict['olm.bundle'] if name not in referenced_bundles]
        print(f'to_delete: {to_delete}')
        self.purge_olm_bundles(to_delete)

    def validate_channel_bundle_references(self):
        """Verify every bundle referenced by a channel entry has a corresponding olm.bundle definition.

        Raises SystemExit if any channel entry references a bundle that does not
        exist in the catalog. This catches the scenario where the patch file's
        channel entries reference a bundle version that differs from the bundle
        actually added by opm render (e.g. stale snapshot image).

        Bundles removed via --purge-bundles are excluded from this check because
        the operator explicitly chose to remove them and is expected to update
        channel entries separately.
        """
        channel_objs = self.catalog_dict['olm.channel']
        bundle_names = set(self.catalog_dict['olm.bundle'].keys())
        missing = {}
        for channel_name, channel_obj in channel_objs.items():
            for entry in channel_obj['entries']:
                if entry['name'] not in bundle_names and entry['name'] not in self.explicitly_purged_bundles:
                    missing.setdefault(entry['name'], []).append(channel_name)

        if missing:
            print('ERROR: channel entries reference bundles that do not exist in the catalog:')
            for bundle, channels in sorted(missing.items()):
                print(f'  missing bundle: {bundle}  (referenced by channels: {", ".join(sorted(channels))})')
            print('This usually means the snapshot image is stale and opm rendered a '
                  'different bundle version than the patch file expects.')
            sys.exit(1)

    def patch_olm_bundles(self):
        SCHEMA = 'olm.bundle'
        current_bundle_name = self.current_olm_bundle['name']
        print(f'current_bundle_name: {current_bundle_name}')
        patched = False
        print(f'patching {SCHEMA}')
        if current_bundle_name not in self.catalog_dict[SCHEMA]:
            print(f'adding {current_bundle_name} to catalog')
            self.catalog_dict[SCHEMA][current_bundle_name] = self.apply_replacements_to_catalog(self.current_olm_bundle)
            patched = True
        return patched

        # apply replacements for bundle image Uri in catalog
        # apply replacements for related images in the catalog
        # replacement of the encoded bundle
        # 1. decode the last "olm.bundle" object
        # 2. apply the replacements for all the related images
        # 3. encode the "olm.bundle" again
        # 4. patch it with the catalog.yaml
def str_presenter(dumper, data):
    if data.count('\n') > 0:
        return dumper.represent_scalar('tag:yaml.org,2002:str', data, style='|')
    return dumper.represent_scalar('tag:yaml.org,2002:str', data)
class snapshot_processor:
    GIT_URL_LABEL_KEY = 'git.url'
    GIT_COMMIT_LABEL_KEY = 'git.commit'
    # The repo --expected-bundle-digest applies to, and how long to wait for the
    # nightly tag to move to that digest and for its signature to appear (cosign
    # lags the push).
    BUNDLE_REPO_SUFFIX = 'odh-operator-bundle'
    EXPECTED_DIGEST_MAX_ATTEMPTS = 10
    EXPECTED_DIGEST_RETRY_INTERVAL = 30
    def __init__(self, snapshot_json_path:str, output_file_path:str, rhoai_version:str, build_config_path:str, catalog_build_args_file_path, build_type:str, image_filter:str='', patch_yaml_path:str='', expected_bundle_digest:str=''):
        self.snapshot_json_path = snapshot_json_path
        self.output_file_path = output_file_path
        self.image_filter = image_filter
        self.rhoai_version = rhoai_version
        self.build_config_path = build_config_path
        self.build_config = yaml.safe_load(open(self.build_config_path))
        self.catalog_build_args_file_path = catalog_build_args_file_path
        self.git_meta = ''
        self.build_type = build_type
        self.patch_yaml_path = patch_yaml_path
        self.expected_bundle_digest = expected_bundle_digest.strip()

    def extract_images_from_snapshot(self):
        snapshot = json.load(open(self.snapshot_json_path))
        output_images = []
        for component in snapshot['spec']['components']:
            output_images.append({'name': component['name'], 'imageUri': component['containerImage']})

        json.dump(output_images, indent=4, fp=open(self.output_file_path, 'w'))

    def get_expected_digest_tag(self, qc, repo, version_tag, expected_digest):
        """Return the tag entry for expected_digest once it is on the tag AND signed.

        Polls for both events — Quay API lag on the tag move, cosign lag on the
        signature — so a nightly that races its own signing step waits instead
        of silently falling back to an older image. Returns the matching tag
        entry, or None if neither happens within EXPECTED_DIGEST_MAX_ATTEMPTS.
        """
        for attempt in range(1, self.EXPECTED_DIGEST_MAX_ATTEMPTS + 1):
            tags = qc.get_all_tags(repo, version_tag) or []
            tag = next((t for t in tags if t.get('manifest_digest') == expected_digest), None)
            if tag:
                sig_tag = f'{expected_digest.replace(":", "-")}.sig'
                if qc.get_tag_details(repo, sig_tag):
                    return tag
                print(f'expected digest {expected_digest} is on {repo}:{version_tag} but not signed yet '
                      f'(attempt {attempt}/{self.EXPECTED_DIGEST_MAX_ATTEMPTS})')
            else:
                print(f'expected digest {expected_digest} not on {repo}:{version_tag} yet '
                      f'(attempt {attempt}/{self.EXPECTED_DIGEST_MAX_ATTEMPTS})')
            if attempt < self.EXPECTED_DIGEST_MAX_ATTEMPTS:
                time.sleep(self.EXPECTED_DIGEST_RETRY_INTERVAL)
        return None

    def get_all_latest_images(self):
        latest_images = []
        git_labels_meta = {'map': {}}

        qc = quay_controller('rhoai')
        for registry_entry in self.build_config['config']['replacements']:
            registry = registry_entry['registry']
            for repo_path in [repo_path for repo_path in registry_entry['repo_mappings'] if self.image_filter in repo_path]:
                repo = '/'.join(repo_path.split('/')[1:])
                version_tag = f'{self.rhoai_version}-nightly' if self.build_type.lower() == 'nightly' else self.rhoai_version

                if self.expected_bundle_digest and repo_path.endswith(self.BUNDLE_REPO_SUFFIX):
                    # The nightly bundle build proved it pushed this digest; pin to it
                    # instead of taking the newest signed tag. When the tag still
                    # carries the previous build (signature lag or a concurrent tag
                    # move), the newest signed tag is a stale image and the rendered
                    # single-bundle catalog gets the wrong CSV version (rhoai-2.25
                    # nightly, 2026-11-27). Fail here rather than building the catalog
                    # from the stale image.
                    tag = self.get_expected_digest_tag(qc, repo, version_tag, self.expected_bundle_digest)
                    if not tag:
                        print(f'error: expected bundle digest {self.expected_bundle_digest} was not found (signed) on '
                              f'{registry}/{repo_path}:{version_tag} after {self.EXPECTED_DIGEST_MAX_ATTEMPTS} attempts')
                        print('error: refusing to fall back to the newest signed tag — it may carry a stale image; '
                              're-run the stage once the tag and signature have settled')
                        sys.exit(1)
                    print(f'using expected bundle digest {self.expected_bundle_digest} for {repo_path}')
                    latest_images.append({'name': f'RELATED_IMAGE_{repo.replace("-rhel8", "").replace("-rhel9", "").replace("-", "_").upper()}_IMAGE', 'value': DoubleQuotedScalarString(f'{registry}/{repo_path}@{tag["manifest_digest"]}')})
                    labels = qc.get_git_labels(repo, tag["manifest_digest"])
                    self.generate_catalog_build_args(labels)
                    continue

                tags = qc.get_all_tags(repo, version_tag)
                if not tags:
                    print(f'no tags found for {repo}')

                # Sort tags by actual modification time (newest first) so we always
                # pick the most recent signed image, not whichever appears first in
                # quay's response. This prevents picking up a stale on-push build
                # when the on-schedule nightly build is the intended one.
                #
                # Sort on the epoch value, never on the last_modified string: quay
                # returns RFC 1123 ("Fri, 04 Dec 2026 09:25:49 -0000"), which starts
                # with the weekday name, so a lexicographic sort orders by weekday
                # spelling instead of by date ('Thu' > 'Fri' > 'Wed'). On a Friday
                # that ranks every Thursday tag above the fresh Friday ones and the
                # processor pins a stale image (rhoai-3.5.6 / rhoai-2.25.15
                # z-stream onboarding, 2026-12-04).
                tags = sorted(tags, key=tag_sort_key, reverse=True)

                for tag in tags:
                    sig_tag = f'{tag["manifest_digest"].replace(":", "-")}.sig'
                    signature = qc.get_tag_details(repo, sig_tag)
                    if signature:
                        latest_images.append({'name': f'RELATED_IMAGE_{repo.replace("-rhel8", "").replace("-rhel9", "").replace("-", "_").upper()}_IMAGE', 'value': DoubleQuotedScalarString(f'{registry}/{repo_path}@{tag["manifest_digest"]}')})

                        labels = qc.get_git_labels(repo, tag["manifest_digest"])
                        self.generate_catalog_build_args(labels)

                        break
        print('latest_images', json.dumps(latest_images, indent=4))

        json.dump(latest_images, indent=4, fp=open(self.output_file_path, 'w'))
        self.write_catalog_build_args()

    def generate_catalog_build_args(self, labels:dict):
        labels = {label['key']: label['value'] for label in labels if label['value']}
        for key, value in labels.items():
            if key in [self.GIT_COMMIT_LABEL_KEY, self.GIT_URL_LABEL_KEY]:
                component:str = "odh-operator-bundle"
                self.git_meta += f'{component.replace("-", "_").upper()}_{key.replace(".", "_").upper()}={value}\n'
            elif key.endswith(self.GIT_URL_LABEL_KEY) or key.endswith(self.GIT_COMMIT_LABEL_KEY):
                self.git_meta += f'{key.replace("-", "_").replace(".", "_").upper()}={value}\n'

    def write_catalog_build_args(self):
        """Fail-closed write of the catalog build args map.

        The map feeds the FBC Dockerfile ARGs (the odh-*.git.* image
        labels). Never let a run with failed git-label lookups destroy
        the existing file: under registry API failures (403s, DNS
        flakiness) nothing is collected and an unconditional write
        truncates the map to zero bytes, which the update-catalog bot
        then commits (rhoai-3.5 z-stream, 2026-12-18). Refuse to write
        when nothing — or less than the existing file — was collected;
        delete the file first if a deliberate shrink is intended.
        """
        new = self.git_meta.strip()
        existing = ''
        if os.path.exists(self.catalog_build_args_file_path):
            with open(self.catalog_build_args_file_path) as f:
                existing = f.read().strip()
        if not new:
            print('error: no git labels collected; refusing to truncate the catalog build args map')
            sys.exit(1)
        if existing and len(new) < len(existing):
            print(f'error: refusing to shrink the catalog build args map '
                  f'({len(new)} bytes collected < {len(existing)} existing); '
                  'delete the file first if this is intentional')
            sys.exit(1)
        with open(self.catalog_build_args_file_path, 'w') as f:
            f.write(self.git_meta)

    def _build_reverse_repo_map(self):
        """Build a reverse map from production repo name to quay source paths.

        Returns a dict like:
            {"odh-rhel9-operator": ["rhoai-private/odh-rhel9-operator", "rhoai/odh-rhel9-operator"]}

        rhoai-private entries come first so callers can prefer them.
        """
        reverse_map = defaultdict(list)
        for registry_entry in self.build_config['config']['replacements']:
            for source_path, target_path in registry_entry['repo_mappings'].items():
                target_repo = target_path.split('/')[-1]
                reverse_map[target_repo].append(source_path)
        # Sort so rhoai-private entries come first
        for repo in reverse_map:
            reverse_map[repo].sort(key=lambda p: (0 if 'rhoai-private' in p else 1, p))
        return reverse_map

    def get_images_from_existing_bundle(self):
        """Extract images from the bundle referenced in catalog-patch.yaml instead of querying Quay for latest."""
        patch_doc = yaml.safe_load(open(self.patch_yaml_path))
        bundle_entries = patch_doc.get('patch', {}).get('olm.bundle', [])
        if not bundle_entries:
            print('error: no olm.bundle entries in catalog-patch.yaml')
            sys.exit(1)

        bundle_image = str(bundle_entries[0])
        print(f'Bundle image from catalog-patch.yaml: {bundle_image}')

        print(f'Rendering bundle image to extract relatedImages...')
        result = subprocess.run(
            ['opm', 'render', bundle_image],
            capture_output=True, text=True
        )
        if result.returncode != 0:
            print(f'error: opm render failed: {result.stderr}')
            sys.exit(1)

        bundle_obj = json.loads(result.stdout)
        related_images = bundle_obj.get('relatedImages', [])
        if not related_images:
            print('warning: no relatedImages found in bundle')

        reverse_map = self._build_reverse_repo_map()
        latest_images = []

        for related_image in related_images:
            image_ref = related_image['image']
            if '@' not in image_ref:
                continue

            digest = image_ref.split('@')[1]
            # e.g. registry.redhat.io/rhoai/odh-rhel9-operator -> odh-rhel9-operator
            prod_repo = image_ref.split('@')[0].split('/')[-1]

            latest_images.append({
                'name': f'RELATED_IMAGE_{prod_repo.replace("-rhel8", "").replace("-rhel9", "").replace("-", "_").upper()}_IMAGE',
                'value': DoubleQuotedScalarString(image_ref)
            })

            # Try each mapped quay source to get git labels (rhoai-private first)
            sources = reverse_map.get(prod_repo, [])
            if not sources:
                print(f'  {prod_repo}: no repo_mapping found, skipping git labels')
                continue

            labels_found = False
            for source_path in sources:
                org = source_path.split('/')[0]
                repo_name = source_path.split('/')[-1]
                try:
                    qc = quay_controller(org)
                    labels = qc.get_git_labels(repo_name, digest)
                    self.generate_catalog_build_args(labels)
                    print(f'  {prod_repo}: got git labels from {org}/{repo_name}')
                    labels_found = True
                    break
                except (Exception, SystemExit) as e:
                    print(f'  {prod_repo}: {org}/{repo_name} failed ({e}), trying next source')

            if not labels_found:
                print(f'  {prod_repo}: could not get git labels from any source')

        print('latest_images', json.dumps(latest_images, indent=4))
        json.dump(latest_images, indent=4, fp=open(self.output_file_path, 'w'))
        self.write_catalog_build_args()


BASE_URL = 'https://quay.io/api/v1'
class quay_controller:
    def __init__(self, org:str):
        self.org = org

    def _token_env_var(self):
        normalized = re.sub(r'[^A-Za-z0-9]', '_', self.org).upper()
        return normalized + '_QUAY_API_TOKEN'

    def get_tag_details(self, repo, tag):
        result_tag = {}
        url = f'{BASE_URL}/repository/{self.org}/{repo}/tag/?specificTag={tag}&onlyActiveTags=true'
        headers = {'Authorization': f'Bearer {os.environ[self._token_env_var()]}',
                   'Accept': 'application/json'}
        response = requests.get(url, headers=headers)
        tags = response.json()['tags']
        if tags:
            result_tag = tags[0]
        return result_tag
    def get_all_tags(self, repo, tag):
        url = f'{BASE_URL}/repository/{self.org}/{repo}/tag/?specificTag={tag}&onlyActiveTags=false'
        headers = {'Authorization': f'Bearer {os.environ[self._token_env_var()]}',
                   'Accept': 'application/json'}
        response = requests.get(url, headers=headers)
        tag = response.json()['tags']
        return tag

    def get_git_labels(self, repo, tag):
        url = f'{BASE_URL}/repository/{self.org}/{repo}/manifest/{tag}/labels'
        # ?filter=git, throwing 403 forbidden, due to this need to check, seems quay issue, disabling the fitler for now
        headers = {'Authorization': f'Bearer {os.environ[self._token_env_var()]}',
                   'Accept': 'application/json'}
        response = requests.get(url, headers=headers)
        if 'labels' in response.json():
            labels = response.json()['labels']
            return labels
        else:
            print(response.json())
            sys.exit(1)

if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('-op', '--operation', required=False,
                        help='Operation code, supported values are "catalog-patch", "extract-snapshot-images" and "push-pipeline-update"', dest='operation')
    parser.add_argument('-b', '--build-config-path', required=False,
                        help='Path of the build-config.yaml', dest='build_config_path')
    parser.add_argument('-c', '--catalog-yaml-path', required=False,
                        help='Path of the catalog.yaml from the main branch.', dest='catalog_yaml_path')
    parser.add_argument('-p', '--patch-yaml-path', required=False,
                        help='Path of the catalog-patch.yaml from the release branch.', dest='patch_yaml_path')
    parser.add_argument('-s', '--single-bundle-path', required=False,
                        help='Path of the single-bundle generated using the opm.', dest='single_bundle_path')
    parser.add_argument('-o', '--output-file-path', required=False,
                        help='Path of the output catalog yaml', dest='output_file_path')
    parser.add_argument('--purge-bundles', required=False, default='',
                        help='olm.bundles to purge from the catalog yaml', dest='purge_bundles')
    parser.add_argument('-sn', '--snapshot-json-path', required=False,
                        help='Path of the single-bundle generated using the opm.', dest='snapshot_json_path')
    parser.add_argument('-f', '--image-filter', required=False,
                        help='Path of the single-bundle generated using the opm.', dest='image_filter')
    parser.add_argument('-cba', '--catalog-build-args-file-path', required=False,
                        help='Path of the catalog build args file', dest='catalog_build_args_file_path')
    parser.add_argument('-t', '--build-type', required=False,
                        help='Path of the build-config.yaml', dest='build_type', default='ci')
    parser.add_argument('-v', '--rhoai-version', required=False,
                        help='The version of Openshift-AI being processed', dest='rhoai_version')
    parser.add_argument('-y', '--push-pipeline-yaml-path', required=False,
                        help='Path of the tekton pipeline for push builds', dest='push_pipeline_yaml_path')
    parser.add_argument('-x', '--push-pipeline-operation', required=False, default="enable",
                        help='Operation code, supported values are "enable" and "disable"', dest='push_pipeline_operation')
    parser.add_argument('--expected-bundle-digest', required=False, default='',
                        help='For extract-snapshot-images: pin the odh-operator-bundle image selection to this digest '
                             '(the digest the nightly bundle build proved it pushed) instead of the newest signed tag. '
                             'Waits for the tag to move to the digest and for its signature to appear; fails rather '
                             'than falling back to a possibly stale image. Empty (default) keeps newest-signed behavior.',
                        dest='expected_bundle_digest')
    parser.add_argument('--use-existing-digests', action='store_true', default=False,
                        help='For extract-snapshot-images: read bundle image from catalog-patch.yaml (-p) '
                             'instead of querying Quay for latest signed image. Uses repo_mappings from '
                             'build-config.yaml (-b) to reverse-map production image names back to their '
                             'quay source repos for git label lookups (prefers rhoai-private entries).',
                        dest='use_existing_digests')

    args = parser.parse_args()

    if args.use_existing_digests and args.expected_bundle_digest:
        parser.error('--expected-bundle-digest cannot be combined with --use-existing-digests: '
                     'the existing-digests path reads the bundle image from catalog-patch.yaml '
                     'and would silently ignore the pin')

    if args.operation.lower() == 'catalog-patch':
        processor = fbc_processor(build_config_path=args.build_config_path, catalog_yaml_path=args.catalog_yaml_path, patch_yaml_path=args.patch_yaml_path, single_bundle_path=args.single_bundle_path, output_file_path=args.output_file_path, push_pipeline_operation=args.push_pipeline_operation, push_pipeline_yaml_path=args.push_pipeline_yaml_path, purge_bundles=args.purge_bundles)
        processor.patch_catalog_yaml()
    elif args.operation.lower() == 'extract-snapshot-images':
        processor = snapshot_processor(snapshot_json_path=args.snapshot_json_path, output_file_path=args.output_file_path, image_filter=args.image_filter, rhoai_version=args.rhoai_version, build_config_path=args.build_config_path, catalog_build_args_file_path=args.catalog_build_args_file_path, build_type=args.build_type, patch_yaml_path=args.patch_yaml_path, expected_bundle_digest=args.expected_bundle_digest or '')
        if args.use_existing_digests:
            processor.get_images_from_existing_bundle()
        else:
            processor.get_all_latest_images()

        # c = '/Users/dchouras/RHODS/DevOps/RBC_MAIN/pcc/catalog-v4.18.yaml'
        # p = '/Users/dchouras/RHODS/DevOps/RBC-RHDS/catalog/catalog-patch.yaml'
        # s = '/Users/dchouras/RHODS/DevOps/FBC/fbc-utils/utils/single_bundle_catalog_semver.yaml'
        # o = 'output.yaml'
        # b = '/Users/dchouras/RHODS/DevOps/RBC-RHDS/config/build-config.yaml'
        # push_pipeline_operation = 'disable'
        # push_pipeline_yaml_path = '/Users/dchouras/RHODS/DevOps/RBC-RHDS/.tekton/rhoai-fbc-fragment-v2-25-push.yaml'
        # processor = fbc_processor(build_config_path=b, catalog_yaml_path=c, patch_yaml_path=p, single_bundle_path=s, output_file_path=o,
        #                               push_pipeline_yaml_path=push_pipeline_yaml_path, push_pipeline_operation=push_pipeline_operation, purge_bundles='')
        # processor.patch_catalog_yaml()
