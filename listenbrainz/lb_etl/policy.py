"""Immutable collection contracts; plans without a policy keep legacy behavior."""

MODES = ('demographic', 'interactions')
POLICY_VERSION = 1


def make_policy(mode='demographic', metadata_policy=None, release_validation=None,
                min_listens=500, min_span_days=60, min_loves=2, activity_metric='span'):
    if mode not in MODES:
        raise ValueError('Unknown collection mode')
    result = {'version': POLICY_VERSION, 'mode': mode,
              'metadata_policy': metadata_policy or ('complete' if mode == 'demographic' else 'available'),
              'release_validation': release_validation or ('tracklist' if mode == 'demographic' else 'recording'),
              'min_listens_exclusive': min_listens, 'min_activity_days_exclusive': min_span_days,
              'min_distinct_loves_inclusive': min_loves, 'activity_metric': activity_metric}
    if result['metadata_policy'] not in ('available', 'complete') or result['release_validation'] not in ('recording', 'tracklist'):
        raise ValueError('Unknown metadata or release policy')
    if type(min_listens) is not int or min_listens < 0 or type(min_loves) is not int or min_loves < 1:
        raise ValueError('Invalid count threshold')
    if type(min_span_days) not in (int, float) or not 0 <= min_span_days < float('inf'):
        raise ValueError('Activity threshold must be finite and nonnegative')
    if activity_metric not in ('span', 'active-days'):
        raise ValueError('Unknown activity metric')
    if mode == 'demographic' and result != {
        'version': 1, 'mode': 'demographic', 'metadata_policy': 'complete', 'release_validation': 'tracklist',
        'min_listens_exclusive': 500, 'min_activity_days_exclusive': 60,
        'min_distinct_loves_inclusive': 2, 'activity_metric': 'span'}:
        raise ValueError('Demographic mode preserves the original complete-case rules; use interactions for configurable rules')
    return result


def current(state):
    plan = state.get('plan') or {}
    policy = plan.get('policy')
    if policy is None:
        return make_policy()
    if policy.get('version') != POLICY_VERSION:
        raise ValueError('Unsupported policy version; no checkpoint was reset')
    expected = make_policy(policy['mode'], policy['metadata_policy'], policy['release_validation'],
                           policy['min_listens_exclusive'], policy['min_activity_days_exclusive'],
                           policy['min_distinct_loves_inclusive'], policy['activity_metric'])
    if expected != policy:
        raise ValueError('Invalid frozen collection policy')
    return expected


def requested(args, existing=None):
    """Explicit changes are rejected; omitted options resume the pinned contract."""
    old = existing or make_policy()
    values = {key: getattr(args, key, None) for key in
              ('mode', 'metadata_policy', 'release_validation', 'min_listens', 'min_span_days', 'min_loves', 'activity_metric')}
    result = make_policy(values['mode'] or old['mode'],
                         values['metadata_policy'] if values['metadata_policy'] is not None else (old['metadata_policy'] if existing else None),
                         values['release_validation'] if values['release_validation'] is not None else (old['release_validation'] if existing else None),
                         values['min_listens'] if values['min_listens'] is not None else old['min_listens_exclusive'],
                         values['min_span_days'] if values['min_span_days'] is not None else old['min_activity_days_exclusive'],
                         values['min_loves'] if values['min_loves'] is not None else old['min_distinct_loves_inclusive'],
                         values['activity_metric'] or old['activity_metric'])
    if existing and result != existing:
        raise ValueError('Collection policy differs from this checkpoint. Use a separate new --state; never reuse the old scan cursor for a wider population')
    return result


def interactions(state):
    return current(state)['mode'] == 'interactions'
