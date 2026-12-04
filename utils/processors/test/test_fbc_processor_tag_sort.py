"""
Regression tests for tag ordering in the production fbc-processor script
(utils/fbc-processor/fbc-processor.py) — the extract-snapshot-images entry
point executed by the release-nightly build-fbc stage.

These tests guard against the weekday-sort bug (rhoai-3.5.6 and rhoai-2.25.15
z-stream onboarding, 2026-12-04, a Friday). get_all_latest_images() ordered
Quay tags newest-first so it would pick the most recent signed image, but it
sorted on the raw last_modified string:

    tags = sorted(tags, key=lambda t: t.get('last_modified', ''), reverse=True)

Quay returns last_modified in RFC 1123 form — "Fri, 04 Dec 2026 09:25:49 -0000"
— which *starts with the weekday name*. Sorting those strings lexicographically
orders by weekday spelling, not by date: 'Thu' > 'Fri' > 'Wed' > 'Tue'. On any
Friday every Thursday tag therefore ranked above the fresh Friday builds, and
the processor pinned the previous day's image. The rendered single-bundle
catalog came from the stale CSV while catalog-patch.yaml referenced the new
version, and onboarding failed.

The fix: sort on an epoch value via the module-level tag_sort_key(), which
prefers Quay's start_ts (epoch seconds) and falls back to parsing
last_modified with email.utils.parsedate_to_datetime.

That fallback carries a second timezone hazard, covered by
TestNaiveFallbackIsNormalisedToUtc: RFC 2822 reads the "-0000" Quay emits as
"offset unknown", so parsedate_to_datetime() returns a *naive* datetime whose
.timestamp() is resolved against the runner's local timezone. tag_sort_key()
pins such values to UTC so the key does not drift off a non-UTC runner.

The script filename contains a dash, so it cannot be imported as a regular
module; it is loaded by path via importlib (same pattern as
test_fbc_processor_script_regression.py).
"""

import importlib.util
import json
import os
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from unittest.mock import patch

import pytest
import yaml

SCRIPT_PATH = os.path.abspath(
    os.path.join(os.path.dirname(__file__), '..', '..', 'fbc-processor', 'fbc-processor.py')
)

# The two images from the 2026-12-04 incident: Thursday's build (stale) and
# Friday's build (fresh, the one that should have been picked).
THU_DIGEST = 'sha256:' + 'a' * 64
FRI_DIGEST = 'sha256:' + 'b' * 64

# 'Thu, ...' sorts ABOVE 'Fri, ...' as a plain string even though it is a day older.
THU_LAST_MODIFIED = 'Thu, 03 Dec 2026 23:59:00 -0000'
FRI_LAST_MODIFIED = 'Fri, 04 Dec 2026 09:25:49 -0000'

# FRI_LAST_MODIFIED as a UTC epoch. Spelled out with an explicit tzinfo rather
# than derived from parsedate_to_datetime(), so the expected value stays fixed
# no matter which timezone the test runner is in.
FRI_EPOCH_UTC = datetime(2026, 12, 4, 9, 25, 49, tzinfo=timezone.utc).timestamp()

GIT_LABELS = [
    {'key': 'git.url', 'value': 'https://github.com/red-hat-data-services/RHOAI-Build-Config'},
    {'key': 'git.commit', 'value': 'fridaycommitsha'},
]


def load_script_module():
    """Load utils/fbc-processor/fbc-processor.py as a module (dash in name)."""
    spec = importlib.util.spec_from_file_location('fbc_processor_script', SCRIPT_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def old_lexicographic_key(tag):
    """The pre-fix sort key, kept so tests can prove it got the order wrong."""
    return tag.get('last_modified', '')


def make_tag(digest, last_modified=None, start_ts=None):
    """Build a Quay tag entry; omit fields that are not supplied."""
    tag = {'name': 'rhoai-2.25-nightly', 'manifest_digest': digest}
    if last_modified is not None:
        tag['last_modified'] = last_modified
    if start_ts is not None:
        tag['start_ts'] = start_ts
    return tag


@pytest.fixture
def local_tz_skew():
    """Run the test with the process timezone set to America/New_York.

    Yields the signed number of seconds by which reading a naive datetime as
    local time shifts it relative to reading it as UTC — i.e. exactly the error
    the unfixed fallback made. America/New_York is UTC-5/-4, so the skew is
    +14400 or +18000 and a naive value looks *newer* than it is.

    A zero skew means the tz database lacks the zone and it resolved to UTC,
    leaving nothing for these tests to detect; that is skipped rather than
    allowed to pass vacuously.
    """
    if not hasattr(time, 'tzset'):
        pytest.skip('time.tzset() is unavailable on this platform')
    try:
        with patch.dict(os.environ, {'TZ': 'America/New_York'}):
            time.tzset()
            skew = datetime(2026, 12, 4, 9, 25, 49).timestamp() - FRI_EPOCH_UTC
            if skew == 0:
                pytest.skip('tz database has no America/New_York; local time is still UTC')
            yield skew
    finally:
        # os.environ is already restored here; re-read it into libc's tz state.
        time.tzset()


# ---------------------------------------------------------------------------
# tag_sort_key() unit behaviour
# ---------------------------------------------------------------------------
class TestTagSortKey:
    """tag_sort_key() turns a Quay tag into a comparable epoch float."""

    def test_start_ts_epoch_is_used_when_present(self):
        module = load_script_module()
        assert module.tag_sort_key({'start_ts': 1796376349}) == 1796376349.0

    def test_start_ts_is_returned_as_float(self):
        module = load_script_module()
        assert isinstance(module.tag_sort_key({'start_ts': 1796376349}), float)

    def test_start_ts_wins_over_contradictory_last_modified(self):
        """start_ts is authoritative: last_modified is not consulted when it is set."""
        module = load_script_module()
        newer = make_tag(FRI_DIGEST, last_modified=THU_LAST_MODIFIED, start_ts=2000)
        older = make_tag(THU_DIGEST, last_modified=FRI_LAST_MODIFIED, start_ts=1000)
        assert module.tag_sort_key(newer) == 2000.0
        assert module.tag_sort_key(older) == 1000.0
        assert module.tag_sort_key(newer) > module.tag_sort_key(older)

    def test_start_ts_zero_is_honoured_not_treated_as_missing(self):
        """A falsy-but-present start_ts must not silently fall through to last_modified."""
        module = load_script_module()
        tag = make_tag(THU_DIGEST, last_modified=FRI_LAST_MODIFIED, start_ts=0)
        assert module.tag_sort_key(tag) == 0.0

    def test_numeric_string_start_ts_is_coerced(self):
        """Quay has returned start_ts as a JSON string in some API versions."""
        module = load_script_module()
        assert module.tag_sort_key({'start_ts': '1796376349'}) == 1796376349.0

    def test_last_modified_is_parsed_when_start_ts_missing(self):
        """Falls back to RFC 1123 parsing, not to the raw string."""
        module = load_script_module()
        tag = make_tag(FRI_DIGEST, last_modified=FRI_LAST_MODIFIED)
        key = module.tag_sort_key(tag)
        assert isinstance(key, float)
        assert key == FRI_EPOCH_UTC

    def test_parsed_last_modified_reflects_real_elapsed_time(self):
        """
        Thu 23:59:00 -> Fri 09:25:49 is 9h26m49s. Asserting the delta (rather
        than an absolute epoch) keeps this independent of the runner timezone
        while still proving the date — not just the clock time — was parsed.
        """
        module = load_script_module()
        thu = module.tag_sort_key(make_tag(THU_DIGEST, last_modified=THU_LAST_MODIFIED))
        fri = module.tag_sort_key(make_tag(FRI_DIGEST, last_modified=FRI_LAST_MODIFIED))
        assert fri - thu == pytest.approx(9 * 3600 + 26 * 60 + 49)

    def test_tag_without_timestamps_sorts_last(self):
        module = load_script_module()
        assert module.tag_sort_key({'manifest_digest': THU_DIGEST}) == 0.0

    def test_empty_last_modified_sorts_last(self):
        module = load_script_module()
        assert module.tag_sort_key({'last_modified': ''}) == 0.0

    @pytest.mark.parametrize('bogus', ['not a date', 'Fri, 99 Zzz 2026 09:25:49 -0000', '2026-12-04'])
    def test_unparseable_last_modified_sorts_last_without_raising(self, bogus):
        """A malformed timestamp must not abort the whole extraction."""
        module = load_script_module()
        assert module.tag_sort_key({'last_modified': bogus}) == 0.0

    def test_timestamped_tag_outranks_untimestamped_tag(self):
        module = load_script_module()
        known = make_tag(FRI_DIGEST, last_modified=FRI_LAST_MODIFIED)
        unknown = make_tag(THU_DIGEST)
        assert module.tag_sort_key(known) > module.tag_sort_key(unknown)


# ---------------------------------------------------------------------------
# The weekday-name ordering bug itself
# ---------------------------------------------------------------------------
class TestWeekdaySortRegression:
    """Ordering follows the calendar, not the alphabet."""

    def test_old_lexicographic_key_ranked_thursday_above_friday(self):
        """
        Pins the defect being fixed. With the pre-fix key the day-old Thursday
        tag sorted first; with tag_sort_key the Friday tag does.
        """
        module = load_script_module()
        tags = [make_tag(THU_DIGEST, last_modified=THU_LAST_MODIFIED),
                make_tag(FRI_DIGEST, last_modified=FRI_LAST_MODIFIED)]

        broken = sorted(tags, key=old_lexicographic_key, reverse=True)
        assert broken[0]['manifest_digest'] == THU_DIGEST, \
            'precondition: the old key must put the stale Thursday tag first'

        fixed = sorted(tags, key=module.tag_sort_key, reverse=True)
        assert fixed[0]['manifest_digest'] == FRI_DIGEST
        assert fixed[-1]['manifest_digest'] == THU_DIGEST

    def test_friday_outranks_thursday_by_start_ts(self):
        module = load_script_module()
        tags = [make_tag(THU_DIGEST, last_modified=THU_LAST_MODIFIED, start_ts=1796342340),
                make_tag(FRI_DIGEST, last_modified=FRI_LAST_MODIFIED, start_ts=1796376349)]
        ordered = sorted(tags, key=module.tag_sort_key, reverse=True)
        assert [t['manifest_digest'] for t in ordered] == [FRI_DIGEST, THU_DIGEST]

    def test_full_week_sorts_by_date_not_weekday_name(self):
        """
        Seven consecutive days, supplied out of order. Every weekday name
        appears exactly once, so a lexicographic sort produces a demonstrably
        different (alphabetical) order.
        """
        module = load_script_module()
        week = [
            ('Mon, 30 Nov 2026 12:00:00 -0000', 1),
            ('Tue, 01 Dec 2026 12:00:00 -0000', 2),
            ('Wed, 02 Dec 2026 12:00:00 -0000', 3),
            ('Thu, 03 Dec 2026 12:00:00 -0000', 4),
            ('Fri, 04 Dec 2026 12:00:00 -0000', 5),
            ('Sat, 05 Dec 2026 12:00:00 -0000', 6),
            ('Sun, 06 Dec 2026 12:00:00 -0000', 7),
        ]
        tags = [make_tag(f'sha256:{day:064d}', last_modified=lm) for lm, day in week]
        shuffled = [tags[3], tags[0], tags[6], tags[2], tags[5], tags[1], tags[4]]

        ordered = sorted(shuffled, key=module.tag_sort_key, reverse=True)
        assert [t['last_modified'] for t in ordered] == [lm for lm, _ in reversed(week)]

        broken = sorted(shuffled, key=old_lexicographic_key, reverse=True)
        assert [t['last_modified'] for t in broken] != [t['last_modified'] for t in ordered], \
            'precondition: the old key must disagree, otherwise this proves nothing'

    def test_sorts_across_month_and_year_boundary(self):
        """New Year's Day must outrank New Year's Eve."""
        module = load_script_module()
        nye = make_tag('sha256:' + 'c' * 64, last_modified='Thu, 31 Dec 2026 23:00:00 -0000')
        nyd = make_tag('sha256:' + 'd' * 64, last_modified='Fri, 01 Jan 2027 01:00:00 -0000')
        ordered = sorted([nye, nyd], key=module.tag_sort_key, reverse=True)
        assert ordered[0] is nyd

    def test_sort_is_stable_for_identical_timestamps(self):
        """Equal timestamps keep Quay's response order rather than reshuffling."""
        module = load_script_module()
        first = make_tag(THU_DIGEST, last_modified=FRI_LAST_MODIFIED)
        second = make_tag(FRI_DIGEST, last_modified=FRI_LAST_MODIFIED)
        ordered = sorted([first, second], key=module.tag_sort_key, reverse=True)
        assert [t['manifest_digest'] for t in ordered] == [THU_DIGEST, FRI_DIGEST]


# ---------------------------------------------------------------------------
# Timezone independence of the last_modified fallback
# ---------------------------------------------------------------------------
class TestNaiveFallbackIsNormalisedToUtc:
    """The fallback key must not move with the runner's timezone.

    Quay stamps last_modified with "-0000", which RFC 2822 defines as "local
    offset unknown" — so email.utils.parsedate_to_datetime() returns a *naive*
    datetime, unlike the "+0000"/"GMT" spellings which come back tz-aware.
    datetime.timestamp() resolves a naive value against the process's local
    timezone, so the fallback key silently gained the local UTC offset on any
    non-UTC runner. tag_sort_key() now pins naive results to UTC.
    """

    def test_fallback_matches_equivalent_start_ts_under_non_utc_tz(self, local_tz_skew):
        """The headline guarantee: one instant, two spellings, one key."""
        module = load_script_module()
        fallback = make_tag(FRI_DIGEST, last_modified=FRI_LAST_MODIFIED)
        epoch = make_tag(FRI_DIGEST, start_ts=FRI_EPOCH_UTC)

        assert module.tag_sort_key(fallback) == module.tag_sort_key(epoch) == FRI_EPOCH_UTC

    def test_pre_fix_key_drifted_by_the_local_offset(self, local_tz_skew):
        """
        Pins the defect. The old expression still shows the drift the fixture
        measured; the fixed key does not.
        """
        module = load_script_module()
        pre_fix_key = parsedate_to_datetime(FRI_LAST_MODIFIED).timestamp()
        assert pre_fix_key == FRI_EPOCH_UTC + local_tz_skew, \
            'precondition: the old naive key must drift under a non-UTC zone'

        assert module.tag_sort_key(make_tag(FRI_DIGEST, last_modified=FRI_LAST_MODIFIED)) \
            == FRI_EPOCH_UTC

    def test_fallback_key_is_identical_under_utc_and_new_york(self, local_tz_skew):
        """The same tag on two differently configured runners yields one key."""
        module = load_script_module()
        tag = make_tag(FRI_DIGEST, last_modified=FRI_LAST_MODIFIED)

        new_york_key = module.tag_sort_key(tag)
        with patch.dict(os.environ, {'TZ': 'UTC'}):
            time.tzset()
            utc_key = module.tag_sort_key(tag)
        time.tzset()

        assert new_york_key == utc_key

    @pytest.mark.parametrize('spelling', [
        'Fri, 04 Dec 2026 09:25:49 -0000',  # naive: what Quay actually sends
        'Fri, 04 Dec 2026 09:25:49 +0000',  # tz-aware UTC
        'Fri, 04 Dec 2026 09:25:49 GMT',    # tz-aware UTC
    ])
    def test_every_utc_spelling_gives_the_same_key(self, spelling, local_tz_skew):
        """Quay's naive "-0000" must agree with the tz-aware spellings of UTC."""
        module = load_script_module()
        assert module.tag_sort_key(make_tag(FRI_DIGEST, last_modified=spelling)) == FRI_EPOCH_UTC

    def test_real_offset_is_not_overwritten_by_the_utc_default(self, local_tz_skew):
        """
        Only *naive* results are pinned to UTC. "+0200" already carries an
        offset and must keep it: two hours ahead on the clock is two hours
        earlier on the epoch scale.
        """
        module = load_script_module()
        plus_two = make_tag(FRI_DIGEST, last_modified='Fri, 04 Dec 2026 09:25:49 +0200')
        assert module.tag_sort_key(plus_two) == FRI_EPOCH_UTC - 2 * 3600

    def test_newer_start_ts_tag_outranks_older_fallback_tag(self, local_tz_skew):
        """
        The ordering consequence. The start_ts tag is genuinely one hour newer,
        but the drifted fallback key used to be ~5 hours too large and sorted
        the older tag first.
        """
        assert local_tz_skew > 3600, \
            'precondition: the local offset must exceed the 1h gap to prove anything'
        module = load_script_module()
        older_fallback = make_tag(THU_DIGEST, last_modified=FRI_LAST_MODIFIED)
        newer_epoch = make_tag(FRI_DIGEST, start_ts=FRI_EPOCH_UTC + 3600)

        ordered = sorted([older_fallback, newer_epoch], key=module.tag_sort_key, reverse=True)
        assert [t['manifest_digest'] for t in ordered] == [FRI_DIGEST, THU_DIGEST]


# ---------------------------------------------------------------------------
# End-to-end through the production extraction path
# ---------------------------------------------------------------------------
def setup_snapshot_processor(tmp_path, repo_path='rhoai/odh-operator-bundle',
                             image_filter='odh-operator-bundle', build_type='nightly'):
    """Write fixture files and build a snapshot_processor (script version)."""
    module = load_script_module()

    build_config = str(tmp_path / 'build-config.yaml')
    output = str(tmp_path / 'snapshot_images.json')
    build_args = str(tmp_path / 'catalog_build_args.map')
    with open(build_config, 'w') as f:
        yaml.dump({'config': {'replacements': [{
            'registry': 'quay.io',
            'repo_mappings': {repo_path: repo_path},
        }]}}, f)

    processor = module.snapshot_processor(
        snapshot_json_path=str(tmp_path / 'snapshot.json'),
        output_file_path=output,
        rhoai_version='rhoai-2.25',
        build_config_path=build_config,
        catalog_build_args_file_path=build_args,
        build_type=build_type,
        image_filter=image_filter,
        expected_bundle_digest='',
    )
    return processor, module, output, build_args


def install_fake_quay(module, tags, signed_digests):
    """Replace the script's quay_controller with an in-memory fake."""
    calls = {'get_git_labels': []}

    class FakeQuayController:
        def __init__(self, org):
            self.org = org

        def get_all_tags(self, repo, tag):
            return list(tags)

        def get_tag_details(self, repo, sig_tag):
            if not sig_tag.endswith('.sig'):
                return {}
            digest = sig_tag[:-len('.sig')].replace('-', ':', 1)
            return {'name': sig_tag} if digest in signed_digests else {}

        def get_git_labels(self, repo, digest):
            calls['get_git_labels'].append(digest)
            return GIT_LABELS

    module.quay_controller = FakeQuayController
    # no restore needed: every test loads a fresh module instance via
    # importlib, so the patch cannot leak into other tests
    return calls


def read_output_images(output_path):
    with open(output_path) as f:
        return {entry['name']: entry['value'] for entry in json.load(f)}


class TestExtractionPicksNewestSignedTag:
    """get_all_latest_images() selects by date, reproducing the 2026-12-04 incident."""

    def test_friday_image_is_selected_over_thursday_image(self, tmp_path):
        """
        The production shape of 2026-12-04: Quay lists Thursday's signed build
        and Friday's signed build, neither carrying start_ts. The pre-fix sort
        ranked 'Thu, ...' first and pinned the day-old image; the processor
        must now emit Friday's digest and take its git labels.
        """
        processor, module, output, build_args = setup_snapshot_processor(tmp_path)
        tags = [make_tag(THU_DIGEST, last_modified=THU_LAST_MODIFIED),
                make_tag(FRI_DIGEST, last_modified=FRI_LAST_MODIFIED)]
        calls = install_fake_quay(module, tags, signed_digests={THU_DIGEST, FRI_DIGEST})

        processor.get_all_latest_images()

        images = read_output_images(output)
        assert images['RELATED_IMAGE_ODH_OPERATOR_BUNDLE_IMAGE'] == \
            f'quay.io/rhoai/odh-operator-bundle@{FRI_DIGEST}'
        assert calls['get_git_labels'] == [FRI_DIGEST], \
            'git labels must come from the newest image, not the stale one'
        with open(build_args) as f:
            assert 'ODH_OPERATOR_BUNDLE_GIT_COMMIT=fridaycommitsha' in f.read()

    def test_newest_by_start_ts_is_selected(self, tmp_path):
        """When Quay supplies start_ts it drives the selection."""
        processor, module, output, _ = setup_snapshot_processor(tmp_path)
        tags = [make_tag(THU_DIGEST, last_modified=THU_LAST_MODIFIED, start_ts=1796342340),
                make_tag(FRI_DIGEST, last_modified=FRI_LAST_MODIFIED, start_ts=1796376349)]
        install_fake_quay(module, tags, signed_digests={THU_DIGEST, FRI_DIGEST})

        processor.get_all_latest_images()

        images = read_output_images(output)
        assert images['RELATED_IMAGE_ODH_OPERATOR_BUNDLE_IMAGE'] == \
            f'quay.io/rhoai/odh-operator-bundle@{FRI_DIGEST}'

    def test_falls_back_to_thursday_when_friday_is_unsigned(self, tmp_path):
        """
        Ordering changes which tag is tried first, not the signature
        requirement: an unsigned newest tag is still skipped.
        """
        processor, module, output, _ = setup_snapshot_processor(tmp_path)
        tags = [make_tag(THU_DIGEST, last_modified=THU_LAST_MODIFIED),
                make_tag(FRI_DIGEST, last_modified=FRI_LAST_MODIFIED)]
        install_fake_quay(module, tags, signed_digests={THU_DIGEST})

        processor.get_all_latest_images()

        images = read_output_images(output)
        assert images['RELATED_IMAGE_ODH_OPERATOR_BUNDLE_IMAGE'] == \
            f'quay.io/rhoai/odh-operator-bundle@{THU_DIGEST}'

    def test_newest_image_is_picked_on_a_non_utc_runner(self, tmp_path, local_tz_skew):
        """
        The same selection, end to end, on a runner that is not in UTC. Quay
        lists an older fallback-only tag alongside a start_ts tag an hour
        newer; the drifted fallback key used to win and pin the older image.
        """
        assert local_tz_skew > 3600, \
            'precondition: the local offset must exceed the 1h gap to prove anything'
        processor, module, output, _ = setup_snapshot_processor(tmp_path)
        tags = [make_tag(THU_DIGEST, last_modified=FRI_LAST_MODIFIED),
                make_tag(FRI_DIGEST, start_ts=FRI_EPOCH_UTC + 3600)]
        install_fake_quay(module, tags, signed_digests={THU_DIGEST, FRI_DIGEST})

        processor.get_all_latest_images()

        images = read_output_images(output)
        assert images['RELATED_IMAGE_ODH_OPERATOR_BUNDLE_IMAGE'] == \
            f'quay.io/rhoai/odh-operator-bundle@{FRI_DIGEST}'
