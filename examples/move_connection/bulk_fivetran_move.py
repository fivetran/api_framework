#!/usr/bin/env python3
"""Bulk Fivetran move. Dry run by default; see --help. Python 3.9+."""
import argparse
import csv
import fcntl
import json
import logging
import os
from pathlib import Path
import time
from collections import Counter
import requests

BASE = 'https://api.fivetran.com/v1'
DB = set('postgres postgres_rds postgres_aurora aurora_postgres rds_postgres mysql mysql_aurora aurora_mysql mysql_rds rds_mysql azure_mysql mysql_azure google_cloud_mysql mysql_cloudsql cloudsql_mysql mariadb mariadb_rds rds_mariadb magento sql_server sql_server_rds rds_sql_server azure_sql azure_sql_database azure_sql_managed_instance sql_server_azure sql_server_azure_managed_instance sql_server_cloudsql cloudsql_sql_server oracle oracle_rds rds_oracle oracle_rac oracle_ebs oracle_ebusiness_suite'.split())
TERMINAL = {'SKIPPED', 'FAILED', 'MOVED'}
LOG = logging.getLogger('migration')

class APIError(Exception):
    def __init__(self, status, message):
        self.status = status
        super().__init__(f'HTTP {status}: {message}')

class Uncertain(Exception):
    pass

class API:
    def __init__(self):
        self.session = requests.Session()
        self.session.auth = (os.environ['FIVETRAN_API_KEY'], os.environ['FIVETRAN_API_SECRET'])
        self.session.headers.update({'Accept': 'application/json;version=2'})

    def call(self, method, path, **kwargs):
        # Never automatically replay a move POST after an ambiguous response.
        for attempt in range(5):
            try:
                r = self.session.request(method, BASE + path, timeout=(10, 60), **kwargs)
            except requests.RequestException as e:
                if method == 'POST':
                    raise Uncertain(f'Move request outcome unknown: {type(e).__name__}') from e
                if attempt == 4:
                    raise
                time.sleep(2 ** attempt)
                continue
            if r.status_code == 429 or (method != 'POST' and r.status_code >= 500):
                if attempt < 4:
                    try:
                        delay = max(1, float(r.headers.get('Retry-After', 2 ** attempt)))
                    except ValueError:
                        delay = 2 ** attempt
                    time.sleep(delay)
                    continue
            if method == 'POST' and (r.status_code >= 500 or r.status_code in (408, 409)):
                raise Uncertain(f'Move request outcome unknown: HTTP {r.status_code}')
            try:
                payload = r.json()
            except ValueError:
                if method == 'POST' and r.ok:
                    raise Uncertain('Move response was not valid JSON')
                payload = {}
            if not r.ok:
                raise APIError(r.status_code, str(payload.get('message', 'No API message')))
            if 'data' not in payload:
                if method == 'POST':
                    raise Uncertain('Move response did not include data')
                raise RuntimeError(f'Missing data in {path}')
            return payload['data']

    def get(self, path):
        return self.call('GET', path)

    def pages(self, path, **params):
        cursor = None
        seen = set()
        while True:
            query = dict(params, limit=100)
            if cursor:
                query['cursor'] = cursor
            data = self.call('GET', path, params=query)
            yield from data['items']
            cursor = data.get('next_cursor')
            if not cursor:
                return
            if cursor in seen:
                raise RuntimeError('Repeated pagination cursor')
            seen.add(cursor)

    def connection(self, cid):
        return self.get(f'/connections/{cid}')

    def pause(self, cid, paused):
        self.call('PATCH', f'/connections/{cid}', json={'paused': paused})


def atomic_json(path, obj):
    tmp = path.with_suffix('.tmp')
    with tmp.open('w') as f:
        json.dump(obj, f, indent=2)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def confirm(prompt, phrase):
    try:
        return input(f'{prompt}\nType {phrase} to confirm: ').strip() == phrase
    except EOFError:
        return False



def confirm_force(connection_id):
    print(f'Connection: {connection_id}')
    print('Complete required credential remediation and acknowledge any loss of unstructured replication before retrying.')
    while True:
        try:
            answer = input('Retry with force_move=true? (YES/NO): ').strip().upper()
        except EOFError:
            return False
        if answer == 'YES':
            return True
        if answer == 'NO':
            return False
        print('Please enter YES or NO.')


def hybrid(obj):
    return bool(obj.get('hybrid_deployment_agent_id') or obj.get('local_processing_agent_id') or 'HYBRID' in str(obj.get('deployment_model', '')).upper())


def restricted_db(service):
    # Broad matching intentionally catches provider-specific aliases.
    return service in DB or any(s in service for s in ('postgres', 'mysql', 'mariadb', 'sql_server', 'oracle', 'azure_sql'))


def transformation_connections(t):
    config = t.get('transformation_config') or {}
    if t.get('type') == 'QUICKSTART':
        return set(config.get('connection_ids') or [])
    if t.get('type') == 'DBT_CORE':
        # Scheduling dependencies are useful evidence, not complete dbt lineage.
        schedule = t.get('schedule') or {}
        return set(schedule.get('connection_ids') or []) | set(config.get('connection_ids') or [])
    return set()


def discover_transformations(api, group_id):
    transformations = []
    try:
        for item in api.pages('/transformations', group_id=group_id):
            tid = item['id']
            try:
                details = api.get(f'/transformations/{tid}')
                t = dict(item, **details)
            except (APIError, requests.RequestException, RuntimeError, KeyError, TypeError) as e:
                LOG.warning('Transformation %s details unavailable (%s); eligibility remains provisional', tid, e)
                t = item
            transformations.append(t)
            ids = transformation_connections(t)
            LOG.info('Transformation %s (%s, paused=%s): connections=%s', tid, t.get('type'), t.get('paused'), sorted(ids))
            if not ids:
                LOG.warning('Transformation %s has no exposed connection dependencies; move API will enforce eligibility', tid)
            elif t.get('type') == 'DBT_CORE':
                LOG.warning('DBT_CORE %s: known dependencies may not cover full model lineage', tid)
    except (APIError, requests.RequestException, RuntimeError, KeyError, TypeError) as e:
        LOG.warning('Transformation discovery incomplete (%s); move API will enforce eligibility', e)
    LOG.info('Retrieved %d transformations from group %s', len(transformations), group_id)
    return transformations


def reasons(c, target_schemas, source, target, behavior, transformations):
    out = []
    cid = c['id']
    service = c.get('service', '').lower()
    if service in ('webhook', 'webhooks'):
        out.append('Webhooks cannot be moved')
    if hybrid(source) or hybrid(c):
        out.append('Source uses Hybrid Deployment')
    if c.get('schema', '').casefold() in target_schemas:
        out.append('Schema already exists in target group')
    if behavior != 'BACKFILL' and restricted_db(service):
        if not source.get('region') or not target.get('region') or source['region'] != target['region']:
            out.append('Database connector requires BACKFILL across regions/clouds (or region is unknown)')
    if behavior == 'CONTINUE_WITH_DATA' and c.get('destination_schema_names') == 'SOURCE_NAMING':
        out.append('Source naming convention is unsupported for CONTINUE_WITH_DATA')
    for t in transformations:
        typ = t.get('type')
        ids = transformation_connections(t)
        if cid not in ids:
            continue
        if typ == 'QUICKSTART':
            if behavior != 'CONTINUE_WITH_DATA' or len(ids) != 1:
                out.append(f"QUICKSTART transformation {t['id']} ({len(ids)} connection(s)) is incompatible with {behavior}")
        elif typ == 'DBT_CORE':
            out.append(f"DBT_CORE transformation {t['id']} has a known dependency; incompatible with {behavior}")

    return out


def resolve_expected_group(source, target, dst, explicit=None):
    """Resolve the actual owning group; never infer it from a moved connection."""
    if source.get('service') != 'snowflake' or target.get('service') != 'snowflake':
        raise ValueError('CONTINUE_WITH_DATA requires Snowflake Native source and linked Snowflake Iceberg target (not MDLS)')
    sc, tc = source.get('config') or {}, target.get('config') or {}
    st, tt = str(sc.get('table_type') or '').upper(), str(tc.get('table_type') or '').upper()
    if st and st != 'NATIVE':
        raise ValueError('Source Snowflake table_type must be NATIVE')
    if tt and tt not in ('LAKEHOUSE', 'ICEBERG'):
        raise ValueError('Target Snowflake table_type must be LAKEHOUSE (Iceberg)')
    for field in ('host', 'database'):
        x, y = sc.get(field), tc.get(field)
        if x and y and str(x).casefold() != str(y).casefold():
            raise ValueError(f'Snowflake {field} differs')
        if not x or not y:
            LOG.warning('Snowflake %s not fully exposed; manual verification required', field)
    discovered = tc.get('mdls_group_id')
    if discovered and explicit and discovered != explicit:
        raise ValueError('Explicit expected group conflicts with target config.mdls_group_id')
    expected = discovered or explicit
    if not expected or expected == dst:
        raise ValueError('Supply the associated MDLS group using --expected-group-id when config.mdls_group_id is unavailable')
    if not discovered or not st or not tt:
        LOG.warning('Destination configuration incomplete; manually verify Native/Iceberg types and MDLS linkage')
    return expected


def destination_wide_error(e):
    message = str(e).lower()
    return e.status == 400 and any(text in message for text in (
        'destination group is not a snowflake destination that uses iceberg tables',
        'continue_with_data requires migration to a snowflake destination that uses iceberg tables',
    ))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--source-group-id', required=True)
    p.add_argument('--target-group-id', required=True)
    p.add_argument('--expected-group-id', help='Associated MDLS group for CONTINUE_WITH_DATA; defaults to target config.mdls_group_id')
    p.add_argument('--verification-timeout', type=int, default=120)
    p.add_argument('--sync-behavior', required=True, choices=['CONTINUE','BACKFILL','CONTINUE_WITH_DATA'])
    p.add_argument('--force-move', action='store_true', help='Allow interactive approval of a force retry; never forces first attempt')
    p.add_argument('--unpause-after-migration', action='store_true')
    p.add_argument('--execute', action='store_true', help='Actually pause/move; default is dry run')
    p.add_argument('--resume', action='store_true', help='Resume an existing execution state')
    p.add_argument('--output-dir', default='migration_output')
    p.add_argument('--poll-seconds', type=int, default=10)
    p.add_argument('--pause-timeout', type=int, default=300)
    p.add_argument('--job-timeout', type=int, default=86400)
    a = p.parse_args()
    if a.source_group_id == a.target_group_id or min(a.poll_seconds,a.pause_timeout,a.job_timeout,a.verification_timeout) <= 0:
        p.error('Groups must differ and timeouts must be positive')
    if a.resume and not a.execute:
        p.error('--resume requires --execute')
    os.umask(0o077)
    folder = Path(a.output_dir)
    folder.mkdir(parents=True, exist_ok=True)
    lock = (folder / '.lock').open('a')
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        p.error('Another process is using this output directory')
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s', handlers=[logging.StreamHandler(), logging.FileHandler(folder / ('migration.log' if a.execute else 'dry_run.log'))])
    api = API()
    src, dst = a.source_group_id, a.target_group_id
    behavior = a.sync_behavior
    state_path = folder / 'state.json'
    settings = dict(source=src,target=dst,behavior=behavior,force=a.force_move,unpause=a.unpause_after_migration)
    if a.execute and state_path.exists() != a.resume:
        p.error('Use --resume for existing state, or choose a fresh output directory')
    source_group = api.get(f'/groups/{src}')
    target_group = api.get(f'/groups/{dst}')
    if source_group.get('account_id') and target_group.get('account_id') and source_group['account_id'] != target_group['account_id']:
        p.error('Groups belong to different accounts')
    source = api.get(f'/destinations/{src}')
    target = api.get(f'/destinations/{dst}')
    if a.expected_group_id and behavior != 'CONTINUE_WITH_DATA':
        p.error('--expected-group-id applies only to CONTINUE_WITH_DATA')
    expected = dst
    if behavior == 'CONTINUE_WITH_DATA':
        try:
            expected = resolve_expected_group(source, target, dst, a.expected_group_id)
        except ValueError as e:
            p.error(str(e))
        if expected == src:
            p.error('Expected MDLS group must differ from source')
        expected_group = api.get(f'/groups/{expected}')
        expected_destination = api.get(f'/destinations/{expected}')
        if expected_destination.get('service') == 'snowflake':
            p.error('Expected group must be the associated MDLS destination, not Snowflake')
        for group in (source_group, target_group):
            if group.get('account_id') and expected_group.get('account_id') and group['account_id'] != expected_group['account_id']:
                p.error('Expected group belongs to a different account')
        LOG.info('Expected MDLS group %s (%s); region checks use Snowflake API target', expected, expected_destination.get('region'))
    settings['expected_group'] = expected
    LOG.info('Source %s (%s) -> target %s (%s); %s; expected group %s',src,source.get('region'),dst,target.get('region'),behavior,expected)
    if a.resume:
        state = json.loads(state_path.read_text())
        old_settings = dict(state['settings'])
        # Legacy state has no expected_group. Preserve all original request settings.
        old_settings.setdefault('expected_group', expected)
        if old_settings != settings:
            p.error('Resume must use identical migration settings')
        state['settings'] = settings
    else:
        target_schemas = {c['schema'].casefold() for c in api.pages('/connections',group_id=expected)}
        transformations = discover_transformations(api, src)
        state = {'settings':settings,'rows':{}}
        for item in api.pages('/connections',group_id=src):
            cid = item['id']
            r = dict(id=cid,schema=item.get('schema',''),service=item.get('service',''),original_paused=item.get('paused'),status='PLANNED',reason='',job_id='',restore_pending=False,forced=False,final_paused='',transformation_ids='',transformation_types='')
            state['rows'][cid] = r
            try:
                c = api.connection(cid)
                r.update(schema=c['schema'],service=c['service'],original_paused=c['paused'])
                dependencies = [t for t in transformations if cid in transformation_connections(t)]
                r['transformation_ids'] = ';'.join(t['id'] for t in dependencies)
                r['transformation_types'] = ';'.join(sorted({t['type'] for t in dependencies}))
                why = reasons(c,target_schemas,source,target,behavior,transformations)
                if c.get('group_id') != src:
                    why.append('Connection no longer in source group')
                if behavior == 'CONTINUE_WITH_DATA':
                    if source.get('service') != 'snowflake':
                        why.append('CONTINUE_WITH_DATA requires Snowflake Native source; verify linked target manually')
                    for field in ('host','database') if target.get('service') == 'snowflake' else ():
                        x,y = source.get('config',{}).get(field),target.get('config',{}).get(field)
                        if x and y and str(x).casefold() != str(y).casefold():
                            why.append(f'Snowflake {field} differs')
                if why:
                    r.update(status='SKIPPED',reason='; '.join(why))
            except (APIError, requests.RequestException, RuntimeError, KeyError) as e:
                r.update(status='SKIPPED',reason=f'Precheck failed: {e}')
    rows = state['rows']
    for r in rows.values():
        r.update(target_group_id=dst, expected_group_id=expected)
        r.setdefault('actual_group_id', '')
    def report():
        path = folder / ('report.csv' if a.execute else 'dry_run.csv')
        fields = ['id','schema','service','original_paused','status','reason','job_id','forced','final_paused','restore_pending','transformation_ids','transformation_types','target_group_id','expected_group_id','actual_group_id']
        with path.open('w',newline='') as f:
            w = csv.DictWriter(f,fieldnames=fields,extrasaction='ignore')
            w.writeheader()
            w.writerows(rows.values())
    def save():
        if a.execute:
            atomic_json(state_path,state)
        report()
    def mark(r,status,reason=''):
        r.update(status=status,reason=reason)
        save()
        LOG.info('%s %s: %s %s',r['id'],r['schema'],status,reason)
    for r in rows.values():
        LOG.info('%s %s: %s %s',r['id'],r['schema'],r['status'],r['reason'])
    report()
    LOG.info('Plan: %s',dict(Counter(r['status'] for r in rows.values())))
    if not a.execute:
        LOG.info('Dry run only. No changes made. Eligibility is provisional until move API validation.')
        return 0
    if behavior == 'CONTINUE_WITH_DATA':
        if not confirm('Verify linked Native-to-Iceberg Snowflake destinations, same host/database, no applicable masking policies, no incomplete schema migrations, eligible Quickstart projects only, confirm the expected MDLS group ' + expected + ' is linked to ' + dst + ', and accept loss of partitioning and Time Travel.', 'VERIFIED'):
            return 1
    if not confirm('Proceed with pausing and moving eligible connections? Ensure no other migration or automation is modifying these connections.', 'MOVE'):
        return 1
    save()

    def restore(r):
        if not r['restore_pending']:
            return
        c = api.connection(r['id'])
        if c.get('group_id') != src:
            raise Uncertain('Cannot restore state: connection not in source group')
        api.pause(r['id'],r['original_paused'])
        if api.connection(r['id']).get('paused') != r['original_paused']:
            raise RuntimeError('Original pause state not verified')
        r.update(restore_pending=False,final_paused=r['original_paused'])
        save()

    def fail(r,reason):
        mark(r,'FAILED',reason)
        try:
            restore(r)
        except Exception as e:
            mark(r,'FAILED',reason + f'; pause restoration pending: {e}')

    def finish(r):
        deadline = time.monotonic() + a.verification_timeout
        while True:
            c = api.connection(r['id'])
            r['actual_group_id'] = c.get('group_id') or ''
            if c.get('group_id') == expected:
                break
            save()
            LOG.warning('%s: expected group %s, observed %s', r['id'], expected, c.get('group_id'))
            if time.monotonic() >= deadline:
                raise Uncertain(f'Move not verified: expected {expected}, observed {c.get("group_id")}; no move replay')
            time.sleep(min(a.poll_seconds, max(0, deadline - time.monotonic())))
        r['restore_pending'] = False
        mark(r,'MOVED_PENDING_STATE','Move verified; final pause state pending')
        desired = not a.unpause_after_migration
        if c.get('paused') != desired:
            api.pause(r['id'],desired)
        final = api.connection(r['id'])
        if final.get('paused') != desired or final.get('group_id') != expected:
            raise RuntimeError('Final pause state or group not verified')
        r['final_paused'] = desired
        mark(r,'MOVED')

    def wait_job(r):
        deadline = time.monotonic() + a.job_timeout
        while True:
            d = api.get(f"/connections/{r['id']}/move/{r['job_id']}")
            status = d.get('status')
            LOG.info('%s job %s: %s',r['id'],r['job_id'],status)
            if status == 'SUCCESS':
                mark(r,'MOVE_CONFIRMED','Job succeeded')
                finish(r)
                return
            if status == 'FAILED':
                fail(r,d.get('error_message') or 'Move job failed')
                return
            if status not in ('PENDING','IN_PROGRESS') or time.monotonic() >= deadline:
                raise Uncertain('Job not terminal; resume later using saved job ID')
            time.sleep(a.poll_seconds)

    try:
        # Reconcile previous requests before starting any new moves.
        for r in rows.values():
            if r['status'] == 'JOB_PENDING':
                wait_job(r)
            elif r['status'] in ('MOVE_CONFIRMED','MOVED_PENDING_STATE'):
                finish(r)
            elif r['status'] == 'SUBMITTING':
                c = api.connection(r['id'])
                if behavior != 'CONTINUE_WITH_DATA' and c.get('group_id') == dst:
                    finish(r)
                else:
                    raise Uncertain(f"{r['id']}: previous move outcome unknown; investigate with Fivetran before proceeding. No duplicate POST sent.")
            elif r['status'] in ('FAILED','SKIPPED') and r['restore_pending']:
                restore(r)
        # Phase 1: pause every eligible connection before any new move.
        for r in rows.values():
            if r['status'] not in ('PLANNED','PAUSING','PAUSED'):
                continue
            cid = r['id']
            try:
                c = api.connection(cid)
                if c.get('group_id') != src:
                    mark(r,'SKIPPED','Connection no longer in source group; check pause state manually')
                    continue
                if r['status'] == 'PLANNED':
                    r['original_paused'] = c['paused']
                r['restore_pending'] = True
                mark(r,'PAUSING')
                if not c['paused']:
                    api.pause(cid,True)
                deadline = time.monotonic() + a.pause_timeout
                while True:
                    c = api.connection(cid)
                    if c.get('paused') is True and c.get('status',{}).get('sync_state') == 'paused':
                        break
                    if time.monotonic() >= deadline:
                        raise RuntimeError('Pause/sync termination not confirmed before timeout')
                    time.sleep(a.poll_seconds)
                mark(r,'PAUSED')
            except Exception as e:
                fail(r,f'Pause failed: {e}')
        # Phase 2: submit sequentially; always first attempt without force.
        for r in rows.values():
            if r['status'] != 'PAUSED':
                continue
            cid = r['id']
            try:
                c = api.connection(cid)
                if c.get('group_id') != src or not c.get('paused') or c.get('status',{}).get('sync_state') != 'paused':
                    fail(r,'Connection no longer confirmed paused in source group')
                    continue
                conflicts = list(api.pages('/connections',group_id=expected,schema=r['schema']))
                if conflicts:
                    fail(r,'Schema already exists in target group')
                    mark(r,'SKIPPED',r['reason'])
                    continue
            except Exception as e:
                fail(r,f'Final precheck failed: {e}')
                continue
            payload = dict(destination_group_id=dst,sync_behavior=behavior,force_move=False)
            mark(r,'SUBMITTING','Move request about to be sent')
            try:
                d = api.call('POST',f'/connections/{cid}/move',json=payload)
            except APIError as e:
                message = str(e)
                if destination_wide_error(e):
                    fail(r,message)
                    raise Uncertain('Destination-wide rejection; remaining moves stopped: ' + message)
                force_warning = e.status == 400 and any(x in message.lower() for x in ('force_move', 'force move', 'forcemove'))
                if not (force_warning and a.force_move):
                    fail(r,message)
                    continue
                LOG.warning('%s: %s',cid,message)
                # Persist a known rejected first attempt before asking for approval.
                mark(r,'PAUSED',message)
                if not confirm_force(cid):
                    fail(r,'Force retry declined: ' + message)
                    continue
                payload['force_move'] = True
                r['forced'] = True
                mark(r,'SUBMITTING','Approved force retry about to be sent')
                try:
                    d = api.call('POST',f'/connections/{cid}/move',json=payload)
                except APIError as err:
                    fail(r,str(err))
                    if destination_wide_error(err):
                        raise Uncertain('Destination-wide rejection; remaining moves stopped: ' + str(err))
                    continue
            if behavior == 'CONTINUE_WITH_DATA':
                if not d.get('job_id'):
                    raise Uncertain(f'{cid}: asynchronous response missing job ID')
                r['job_id'] = d['job_id']
                mark(r,'JOB_PENDING')
                wait_job(r)
            else:
                mark(r,'MOVE_CONFIRMED','API accepted move')
                finish(r)
    except (Exception, KeyboardInterrupt) as e:
        LOG.error('Execution halted safely: %s. Use --resume after checking the issue. Pending connections may remain paused.',e)
        for pending in rows.values():
            if pending['status'] not in TERMINAL:
                pending['reason'] = f'Execution halted; resume required: {e}'
        save()
        return 2
    finally:
        report()
        LOG.info('Results: %s',dict(Counter(r['status'] for r in rows.values())))
    return 0 if all(r['status'] == 'MOVED' for r in rows.values()) else 1

if __name__ == '__main__':
    raise SystemExit(main())
